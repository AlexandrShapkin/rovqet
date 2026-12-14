#!/usr/bin/env python3
"""Exact per-message stage decomposition for archived D-01/D-02 generator events.

This tool is deliberately read-only. It joins offer/sent/ack/delivery/consumer-ack
events by (lane, id), computes every duration from two timestamps of the *same*
generator process, and reports nearest-rank percentiles of the per-message samples.
It never subtracts percentiles and never uses a broker/WAL timestamp as latency.

Run directories are the existing `benchmarks/results/<run>/` layout:
  generator/events.jsonl          required oracle events
  generator/summary.json          optional, for semantic cross-checks
  generator/diagnostics.jsonl     optional opt-in stage journal
"""

from __future__ import annotations

import argparse
import collections
import json
import math
import sys
from pathlib import Path
from typing import Any

STAGES = (
    "offer_sent",
    "sent_ack",
    "offer_ack",
    "offer_delivery",
    "sent_delivery",
    "delivery_cack",
    "offer_cack",
)


class EvidenceError(Exception):
    pass


def nearest_rank(values: list[int], numerator: int, denominator: int) -> int | None:
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, math.ceil(len(ordered) * numerator / denominator))
    return ordered[min(rank - 1, len(ordered) - 1)]


def stats(values: list[int]) -> dict[str, int | None]:
    if not values:
        return {"n": 0, "p50": None, "p95": None, "p99": None, "p999": None, "max": None}
    ordered = sorted(values)
    return {
        "n": len(ordered),
        "p50": nearest_rank(ordered, 50, 100),
        "p95": nearest_rank(ordered, 95, 100),
        "p99": nearest_rank(ordered, 99, 100),
        "p999": nearest_rank(ordered, 999, 1000),
        "max": ordered[-1],
    }


def load_events(path: Path) -> list[dict[str, Any]]:
    events = []
    with path.open(encoding="utf-8") as source:
        for number, line in enumerate(source, 1):
            if not line.strip():
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError as error:
                raise EvidenceError(f"{path}:{number}: {error}") from error
            if not isinstance(event, dict):
                raise EvidenceError(f"{path}:{number}: event is not an object")
            events.append(event)
    return events


def join_events(events: list[dict[str, Any]]) -> dict[str, Any]:
    lanes: dict[str, dict[str, Any]] = {}
    run_start = None
    run_end = None
    errors = []
    for event in events:
        kind = event.get("event")
        if kind == "run_start":
            if run_start is not None:
                raise EvidenceError("duplicate run_start")
            run_start = event
        elif kind == "run_end":
            if run_end is not None:
                raise EvidenceError("duplicate run_end")
            run_end = event
        elif kind == "error":
            errors.append(event)
        elif kind in ("offer", "sent", "ack", "delivery", "consumer_ack"):
            lane = event.get("lane")
            if not isinstance(lane, str):
                raise EvidenceError(f"{kind} event without lane")
            state = lanes.setdefault(
                lane,
                {
                    "offer": {},
                    "sent": {},
                    "ack": {},
                    "delivery": collections.defaultdict(list),
                    "consumer_ack": collections.defaultdict(list),
                },
            )
            if kind in ("offer", "sent", "ack"):
                identity = event.get("id")
                if not isinstance(identity, int):
                    raise EvidenceError(f"{lane} {kind} without integer id")
                if identity in state[kind]:
                    raise EvidenceError(f"{lane} duplicate {kind} id {identity}")
                state[kind][identity] = event
            elif kind == "delivery":
                state["delivery"][event["id"]].append(event)
            else:
                state["consumer_ack"][event["id"]].append(event)
    if run_start is None:
        raise EvidenceError("missing run_start")
    return {
        "run_start": run_start,
        "run_end": run_end,
        "errors": errors,
        "lanes": lanes,
    }


def analyse_lane(lane: str, state: dict[str, Any], start_ns: int, window_ns: int) -> dict[str, Any]:
    offers = state["offer"]
    measured_ids = {identity for identity, offer in offers.items() if offer.get("measured")}
    durations = collections.defaultdict(list)
    warmup_durations = collections.defaultdict(list)
    signs = collections.Counter()
    violations = collections.Counter()
    sequence_conflicts = 0
    slow = []
    bins = collections.defaultdict(lambda: collections.defaultdict(list))
    blocked = []
    per_publisher = collections.defaultdict(lambda: {"n": 0, "blocked": 0, "max_send_delay": 0, "gap_max": None})
    predecessor_map = {
        (offer.get("publisher"), offer.get("sequence")): identity
        for identity, offer in offers.items()
        if isinstance(offer.get("publisher"), int) and isinstance(offer.get("sequence"), int)
    }
    for identity in sorted(offers):
        offer = offers[identity]
        sent = state["sent"].get(identity)
        ack = state["ack"].get(identity)
        if sent is None or ack is None:
            violations["missing_sent_or_ack"] += 1
            continue
        if not (
            offer["scheduled_ns"]
            <= offer["at_ns"]
            <= sent["at_ns"]
            <= ack["at_ns"]
        ):
            violations["stage_order"] += 1
        target = durations if identity in measured_ids else warmup_durations
        target["offer_sent"].append(sent["at_ns"] - offer["at_ns"])
        target["sent_ack"].append(ack["at_ns"] - sent["at_ns"])
        target["offer_ack"].append(ack["at_ns"] - offer["at_ns"])
        deliveries = state["delivery"].get(identity, [])
        for delivery in deliveries:
            if delivery["at_ns"] < sent["at_ns"]:
                violations["delivery_lt_sent"] += 1
            offer_delivery = delivery["at_ns"] - offer["at_ns"]
            sent_delivery = delivery["at_ns"] - sent["at_ns"]
            target["offer_delivery"].append(offer_delivery)
            target["sent_delivery"].append(sent_delivery)
            if ack["at_ns"] <= delivery["at_ns"]:
                signs["ack_before_delivery"] += 1
            else:
                signs["delivery_before_ack"] += 1
            if (
                ack.get("offset") is not None
                and delivery.get("offset") is not None
                and ack["offset"] != delivery["offset"]
            ):
                sequence_conflicts += 1
        for consumer_ack in state["consumer_ack"].get(identity, []):
            for delivery in deliveries:
                if consumer_ack["at_ns"] < delivery["at_ns"]:
                    violations["consumer_ack_lt_delivery"] += 1
                target["delivery_cack"].append(consumer_ack["at_ns"] - delivery["at_ns"])
                target["offer_cack"].append(consumer_ack["at_ns"] - offer["at_ns"])
            if ack["at_ns"] <= consumer_ack["at_ns"]:
                signs["ack_before_cack"] += 1
            else:
                signs["cack_before_ack"] += 1
        publisher = offer.get("publisher")
        sequence = offer.get("sequence")
        send_delay = sent["at_ns"] - offer["at_ns"]
        bucket = per_publisher[publisher]
        bucket["n"] += 1
        bucket["max_send_delay"] = max(bucket["max_send_delay"], send_delay)
        # Exact predecessor: same lane + publisher + sequence-1. This avoids the
        # `id - publisher` mistake (which is not the prior item for P > 1 and is the
        # item itself for publisher 0). No blocker is counted unless the predecessor
        # is a distinct, earlier offer and its ACK is ordered before this send.
        predecessor = predecessor_map.get((publisher, sequence - 1)) if isinstance(sequence, int) else None
        if predecessor is not None and predecessor != identity:
            prior_offer = offers[predecessor]
            prior_ack = state["ack"].get(predecessor)
            if (
                prior_offer.get("publisher") == publisher
                and prior_offer.get("sequence") == sequence - 1
                and prior_offer["at_ns"] <= offer["at_ns"]
                and prior_ack is not None
                and prior_ack["at_ns"] > offer["at_ns"]
                and prior_ack["at_ns"] <= sent["at_ns"]
            ):
                blocked.append(
                    {
                        "id": identity,
                        "publisher": publisher,
                        "sequence": sequence,
                        "prior_id": predecessor,
                        "prior_sequence": sequence - 1,
                        "send_delay": send_delay,
                        "prior_ack_behind": prior_ack["at_ns"] - offer["at_ns"],
                        "prior_ack_to_send": sent["at_ns"] - prior_ack["at_ns"],
                    }
                )
                bucket["blocked"] += 1
        if identity in measured_ids:
            slow_stage = {
                "offer_sent": sent["at_ns"] - offer["at_ns"],
                "sent_ack": ack["at_ns"] - sent["at_ns"],
                "offer_ack": ack["at_ns"] - offer["at_ns"],
            }
            if deliveries:
                slow_stage["offer_delivery"] = max(
                    delivery["at_ns"] - offer["at_ns"] for delivery in deliveries
                )
                slow_stage["sent_delivery"] = max(
                    delivery["at_ns"] - sent["at_ns"] for delivery in deliveries
                )
            if state["consumer_ack"].get(identity):
                slow_stage["delivery_cack"] = max(
                    cack["at_ns"] - delivery["at_ns"]
                    for cack in state["consumer_ack"][identity]
                    for delivery in deliveries
                )
                slow_stage["offer_cack"] = max(
                    cack["at_ns"] - offer["at_ns"]
                    for cack in state["consumer_ack"][identity]
                )
            slow.append(
                {
                    "id": identity,
                    "publisher": publisher,
                    "offer_at_ns": offer["at_ns"],
                    "stages": slow_stage,
                }
            )
            bin_index = (offer["at_ns"] - start_ns) // window_ns
            for stage_name, values in (
                ("offer_sent", [sent["at_ns"] - offer["at_ns"]]),
                ("sent_ack", [ack["at_ns"] - sent["at_ns"]]),
                ("offer_ack", [ack["at_ns"] - offer["at_ns"]]),
            ):
                bins[bin_index][stage_name].extend(values)
            for delivery in deliveries:
                bins[bin_index]["offer_delivery"].append(delivery["at_ns"] - offer["at_ns"])
                bins[bin_index]["sent_delivery"].append(delivery["at_ns"] - sent["at_ns"])
            for cack in state["consumer_ack"].get(identity, []):
                for delivery in deliveries:
                    bins[bin_index]["delivery_cack"].append(cack["at_ns"] - delivery["at_ns"])
    for entry in blocked:
        gap = entry["prior_ack_to_send"]
        publisher = per_publisher[entry["publisher"]]
        publisher["gap_max"] = gap if publisher["gap_max"] is None else max(publisher["gap_max"], gap)
    timeline = []
    for index in sorted(bins):
        row = {"t": index}
        for stage_name, values in bins[index].items():
            row[stage_name] = stats(values)
        timeline.append(row)
    measured = {stage: stats(values) for stage, values in durations.items()}
    warmup = {stage: stats(values) for stage, values in warmup_durations.items()}
    return {
        "offers": len(offers),
        "measured_offers": len(measured_ids),
        "sent": len(state["sent"]),
        "acks": len(state["ack"]),
        "deliveries": sum(len(values) for values in state["delivery"].values()),
        "consumer_acks": sum(len(values) for values in state["consumer_ack"].values()),
        "violations": dict(violations),
        "sequence_conflicts": sequence_conflicts,
        "signs": dict(signs),
        "measured": measured,
        "warmup": warmup,
        "blocked_by_prior_ack": {
            "count_gt_1ms": sum(1 for entry in blocked if entry["send_delay"] > 1_000_000),
            "p99_send_delay": nearest_rank([entry["send_delay"] for entry in blocked], 99, 100),
            "max_send_delay": max((entry["send_delay"] for entry in blocked), default=None),
        },
        "per_publisher": {str(key): value for key, value in sorted(per_publisher.items())},
        "top_slow": sorted(
            slow, key=lambda entry: entry["stages"].get("offer_ack", 0), reverse=True
        )[:10],
        "timeline": timeline,
    }


def summary_semantics(run: Path, lanes: dict[str, Any]) -> dict[str, Any]:
    path = run / "generator" / "summary.json"
    if not path.is_file():
        return {"status": "UNAVAILABLE"}
    summary = json.loads(path.read_text(encoding="utf-8"))
    result: dict[str, Any] = {"status": "PRESENT", "lanes": {}}
    for lane, values in summary.get("lanes", {}).items():
        if lane not in lanes or values.get("e2e_latency", {}).get("count", 0) == 0:
            continue
        legacy = lanes[lane]["measured"].get("sent_delivery", {})
        current = lanes[lane]["measured"].get("offer_delivery", {})
        observed = values["e2e_latency"].get("p99_ns")
        result["lanes"][lane] = {
            "summary_e2e_p99_ns": observed,
            "raw_offer_delivery_p99_ns": current.get("p99"),
            "raw_sent_delivery_p99_ns": legacy.get("p99"),
            "matches_offer_delivery": observed == current.get("p99"),
            "matches_sent_delivery": observed == legacy.get("p99"),
        }
    return result


def load_diagnostics(run: Path) -> dict[str, Any]:
    path = run / "generator" / "diagnostics.jsonl"
    if not path.is_file():
        return {"status": "DISABLED_OR_ABSENT", "path": str(path)}
    events = load_events(path)
    problems = []
    starts = [event for event in events if event.get("event") == "run_start"]
    ends = [event for event in events if event.get("event") == "run_end"]
    if len(starts) != 1:
        problems.append(f"expected one run_start, found {len(starts)}")
    if len(ends) != 1:
        problems.append(f"expected one run_end, found {len(ends)}")
    if starts and starts[0].get("timebase") != "same_process_generator_monotonic_ns":
        problems.append("unexpected timebase")
    publish = collections.Counter()
    batch = collections.Counter()
    members = collections.defaultdict(set)
    for event in events:
        kind = event.get("event")
        if kind == "publish_attempt":
            key = (event["lane"], event["id"], event["attempt"], event["phase"])
            if publish[key]:
                problems.append(f"duplicate publish attempt {key}")
            publish[key] += 1
        elif kind == "fetch_batch":
            key = (event["lane"], event["batch"], event["phase"])
            if batch[key]:
                problems.append(f"duplicate fetch batch {key}")
            batch[key] += 1
        elif kind == "batch_member":
            key = (event["lane"], event["batch"])
            if event["index"] in {entry[0] for entry in members[key]}:
                problems.append(f"duplicate member index {event['index']} in {key}")
            members[key].add((event["index"], event["id"]))
        elif kind == "truncated":
            problems.append("journal truncated before run_end")
    if start_ns := starts[0].get("at_ns") if starts else None:
        for event in events:
            at_ns = event.get("at_ns")
            if isinstance(at_ns, int) and at_ns < start_ns:
                problems.append(f"event before run_start: {event.get('event')}")
                break
    return {
        "status": "PRESENT",
        "path": str(path),
        "events": len(events),
        "truncated": any(event.get("event") == "truncated" for event in events),
        "problems": problems,
    }


def diagnose(run: Path, window_secs: float = 1.0) -> dict[str, Any]:
    events_path = run / "generator" / "events.jsonl"
    if not events_path.is_file():
        raise EvidenceError(f"missing {events_path}")
    joined = join_events(load_events(events_path))
    start_ns = joined["run_start"]["at_ns"]
    window_ns = max(1, int(window_secs * 1_000_000_000))
    lanes = {
        lane: analyse_lane(lane, state, start_ns, window_ns)
        for lane, state in sorted(joined["lanes"].items())
    }
    return {
        "schema": "rovqet-stage-diagnosis-v1",
        "run": str(run),
        "run_start_at_ns": start_ns,
        "run_end": joined["run_end"],
        "error_events": len(joined["errors"]),
        "lanes": lanes,
        "summary_semantics": summary_semantics(run, lanes),
        "diagnostics": load_diagnostics(run),
    }



def validate_server_diagnostics(events: list[dict[str, Any]]) -> dict[str, Any]:
    """Validate the opt-in server stage journal without using request_id as identity.

    Q1 stages are grouped by the exact durable message identity. The route submit
    record can race with the durable worker, so the validator checks containment and
    the append/sync order rather than a single global event order. Q2 is grouped by
    message identity and requires receive -> propose begin -> propose end.
    """
    problems = []
    starts = [event for event in events if event.get("event") == "run_start"]
    ends = [event for event in events if event.get("event") == "run_end"]
    if len(starts) != 1:
        problems.append(f"expected one run_start, found {len(starts)}")
    if len(ends) != 1:
        problems.append(f"expected one run_end, found {len(ends)}")
    if starts:
        if starts[0].get("schema") != "rovqet-stage-diagnostic-v1":
            problems.append("unexpected server schema")
        if starts[0].get("timebase") != "same_process_server_monotonic_ns":
            problems.append("unexpected server timebase")
    if ends and (ends[0].get("failed") or ends[0].get("truncated")):
        problems.append("server journal failed or truncated")
    q1 = collections.defaultdict(list)
    q2 = collections.defaultdict(list)
    for event in events:
        kind = event.get("event")
        if kind == "q1_route_receive":
            q1[event["message_id"]].append(event)
        elif kind in ("q1_partition_submit", "q1_partition_outcome", "q1_durable_stage"):
            q1[event["message_id"]].append(event)
        elif kind in ("q2_route_receive", "q2_propose_begin", "q2_propose_end"):
            q2[event["message_id"]].append(event)
    for message_id, rows in q1.items():
        kinds = [row["event"] for row in rows]
        for required in ("q1_route_receive", "q1_partition_submit", "q1_partition_outcome"):
            if kinds.count(required) != 1:
                problems.append(f"q1 {message_id}: expected one {required}, found {kinds.count(required)}")
        durable = sorted(
            (row for row in rows if row.get("event") == "q1_durable_stage"),
            key=lambda row: row["at_ns"],
        )
        if [row["stage"] for row in durable] != [
            "q1_append_begin",
            "q1_append_end",
            "q1_sync_begin",
            "q1_sync_end",
        ]:
            problems.append(f"q1 {message_id}: durable stages incomplete or unordered")
        if durable:
            receive = next(row for row in rows if row["event"] == "q1_route_receive")
            submit = next(row for row in rows if row["event"] == "q1_partition_submit")
            outcome = next(row for row in rows if row["event"] == "q1_partition_outcome")
            if not receive["at_ns"] <= min(row["at_ns"] for row in rows):
                problems.append(f"q1 {message_id}: receive is not first")
            if not outcome["at_ns"] >= max(row["at_ns"] for row in rows):
                problems.append(f"q1 {message_id}: outcome is not last")
            if not receive["at_ns"] <= submit["at_ns"] <= outcome["at_ns"]:
                problems.append(f"q1 {message_id}: submit outside receive/outcome")
            if len(durable) == 4 and not durable[0]["at_ns"] <= durable[1]["at_ns"] <= durable[2]["at_ns"] <= durable[3]["at_ns"]:
                problems.append(f"q1 {message_id}: append/sync stages unordered")
    for message_id, rows in q2.items():
        kinds = [row["event"] for row in rows]
        if kinds.count("q2_route_receive") != 1 or kinds.count("q2_propose_begin") != 1 or kinds.count("q2_propose_end") != 1:
            problems.append(f"q2 {message_id}: incomplete proposal lifecycle")
        else:
            receive = next(row for row in rows if row["event"] == "q2_route_receive")
            begin = next(row for row in rows if row["event"] == "q2_propose_begin")
            end = next(row for row in rows if row["event"] == "q2_propose_end")
            if not receive["at_ns"] <= begin["at_ns"] <= end["at_ns"]:
                problems.append(f"q2 {message_id}: proposal stages unordered")
    return {"events": len(events), "q1_messages": len(q1), "q2_messages": len(q2), "problems": problems}

def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", type=Path, required=True)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--window-secs", type=float, default=1.0)
    args = parser.parse_args()
    try:
        result = diagnose(args.run, args.window_secs)
    except EvidenceError as error:
        print(f"INVALID: {error}", file=sys.stderr)
        return 2
    text = json.dumps(result, indent=2)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(text + "\n", encoding="utf-8")
    else:
        print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
