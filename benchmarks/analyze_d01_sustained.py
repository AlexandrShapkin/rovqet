#!/usr/bin/env python3
"""Time-binned and resource analysis for the focused D-01 longer confirmation.

Reads real generator JSONL and the external resource sampler. It never averages
percentiles across runs. A 'sustained' verdict is limited to the measured interval and
workload, and requires complete delivery, no class violations and no unbounded backlog
or resource growth.
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path

TERMINAL = {"q0": "admitted", "q1": "committed_local", "q2": "committed_quorum"}


def p99(values):
    if not values:
        return None
    values = sorted(values)
    rank = max(1, math.ceil(len(values) * 99 / 100))
    return values[rank - 1]


def load_run(run_dir: Path) -> dict:
    run = json.loads((run_dir / "run.json").read_text())
    summary = json.loads((run_dir / "generator/summary.json").read_text())
    config = summary.get("config", {})
    events_path = run_dir / "generator/events.jsonl"
    offers, sent, acks, deliveries, consumer_acks = {}, {}, {}, {}, {}
    deliveries_by_id = {}
    with events_path.open() as events:
        for line in events:
            record = json.loads(line)
            kind = record.get("event")
            if kind == "offer":
                offers[(record["lane"], record["id"])] = record
            elif kind == "sent":
                sent[(record["lane"], record["id"])] = record
            elif kind == "ack":
                acks[(record["lane"], record["id"])] = record
            elif kind == "delivery":
                key = (record["lane"], record["id"], record["subscriber"])
                deliveries[key] = record
                deliveries_by_id.setdefault((record["lane"], record["id"]), []).append(record)
            elif kind == "consumer_ack":
                consumer_acks[(record["lane"], record["id"])] = record
    measured = [offer for offer in offers.values() if offer.get("measured")]
    first = min((offer["scheduled_ns"] for offer in measured), default=0)
    steady = float(config.get("steady_secs", 0))
    bins = max(1, math.ceil(steady))
    lanes = {}
    for lane in ("q0", "q1", "q2"):
        lane_cfg = config.get(lane, {})
        rate = int(lane_cfg.get("rate", 0))
        subscribers = int(lane_cfg.get("subscribers", 1)) if lane == "q0" else 1
        if rate <= 0:
            continue
        lane_offers = [offer for (offer_lane, _), offer in offers.items()
                       if offer_lane == lane and offer.get("measured")]
        bin_of = {}
        for offer in lane_offers:
            index = int((offer["scheduled_ns"] - first) / 1_000_000_000)
            bin_of[offer["id"]] = min(max(index, 0), bins - 1)
        rows = [{
            "bin": index,
            "offered": 0, "sent": 0, "admitted": 0, "committed": 0,
            "rejected": 0, "unknown": 0, "shed": 0,
            "delivered_copies": 0, "consumer_acked": 0,
            "ack_latencies_ns": [], "consumer_ack_latencies_ns": [],
        } for index in range(bins)]
        for offer in lane_offers:
            row = rows[bin_of[offer["id"]]]
            row["offered"] += 1
            message_id = offer["id"]
            key = (lane, message_id)
            if key in sent:
                row["sent"] += 1
            ack = acks.get(key)
            if ack:
                outcome = ack.get("outcome")
                if outcome == TERMINAL[lane]:
                    row["admitted" if lane == "q0" else "committed"] += 1
                    if key in sent:
                        row["ack_latencies_ns"].append(ack["at_ns"] - sent[key]["at_ns"])
                elif outcome == "rejected":
                    row["rejected"] += 1
                elif outcome == "unknown":
                    row["unknown"] += 1
            copies = [delivery for delivery in deliveries_by_id.get(key, [])
                      if delivery.get("measured")]
            row["delivered_copies"] += len(copies)
            if key in consumer_acks:
                row["consumer_acked"] += 1
                delivery = next(iter(deliveries_by_id.get(key, [])), None)
                if delivery:
                    row["consumer_ack_latencies_ns"].append(
                        consumer_acks[key]["at_ns"] - delivery["at_ns"])
        # Shed events are terminal for an offer; they never have a send/ACK.
        for (offer_lane, message_id), offer in offers.items():
            if offer_lane != lane or not offer.get("measured"):
                continue
            key = (lane, message_id)
            if key not in sent and key not in acks:
                rows[bin_of[message_id]]["shed"] += 1
        cumulative = {"offered": 0, "sent": 0, "admitted": 0, "committed": 0,
                      "rejected": 0, "unknown": 0, "shed": 0,
                      "delivered_copies": 0, "consumer_acked": 0}
        for row in rows:
            for key in cumulative:
                cumulative[key] += row[key]
                row["cum_" + key] = cumulative[key]
            if lane == "q0":
                row["outstanding"] = row["cum_admitted"] * subscribers - row["cum_delivered_copies"]
            else:
                row["outstanding"] = row["cum_committed"] - row["cum_consumer_acked"]
            row["ack_p99_ms"] = (p99(row["ack_latencies_ns"]) or 0) / 1e6 if row["ack_latencies_ns"] else None
            row["consumer_ack_p99_ms"] = (
                (p99(row["consumer_ack_latencies_ns"]) or 0) / 1e6
                if row["consumer_ack_latencies_ns"] else None)
            del row["ack_latencies_ns"]
            del row["consumer_ack_latencies_ns"]
        total_offered = rows[-1]["cum_offered"]
        total_committed = rows[-1]["cum_admitted"] if lane == "q0" else rows[-1]["cum_committed"]
        total_delivered = rows[-1]["cum_delivered_copies"]
        total_acked = rows[-1]["cum_consumer_acked"]
        final_outstanding = (total_committed * subscribers - total_delivered
                             if lane == "q0" else total_committed - total_acked)
        half = max(1, bins // 2)
        first_max = max((row["outstanding"] for row in rows[:half]), default=0)
        second_max = max((row["outstanding"] for row in rows[half:]), default=0)
        tolerance = max(1, round(rate * 0.1))
        summary_lane = (summary.get("lanes") or {}).get(lane, {})
        summary_ack = summary_lane.get("ack_latency") or {}
        summary_cack = summary_lane.get("consumer_ack_latency") or {}
        ack_p99_ms = ((summary_ack.get("p99_ns") or 0) / 1e6
                      if summary_ack.get("p99_ns") else None)
        cack_p99_ms = ((summary_cack.get("p99_ns") or 0) / 1e6
                       if summary_cack.get("p99_ns") else None)
        lane_result = {
            "rate": rate,
            "ack_p99_ms": ack_p99_ms,
            "consumer_ack_p99_ms": cack_p99_ms,
            "latency_tail_spike": (
                (lane == "q0" and (ack_p99_ms or 0) > 50)
                or (lane != "q0" and ((ack_p99_ms or 0) > 100
                                       or (cack_p99_ms or 0) > 100))
            ),
            "subscribers": subscribers,
            "measured_offered": total_offered,
            "measured_committed": total_committed,
            "measured_delivered_copies": total_delivered,
            "measured_consumer_acked": total_acked,
            "rejected": rows[-1]["cum_rejected"],
            "unknown": rows[-1]["cum_unknown"],
            "shed": rows[-1]["cum_shed"],
            "final_outstanding": final_outstanding,
            "first_half_max_outstanding": first_max,
            "second_half_max_outstanding": second_max,
            "backlog_tolerance": tolerance,
            "no_class_violation": (rows[-1]["cum_rejected"] == 0
                                   and rows[-1]["cum_unknown"] == 0
                                   and rows[-1]["cum_shed"] == 0),
            "complete_delivery": (final_outstanding == 0),
            "no_backlog_growth": second_max <= first_max + tolerance,
            "bins": rows,
        }
        lanes[lane] = lane_result
    return {
        "run": run_dir.name,
        "status": run.get("status"),
        "config": config,
        "lanes": lanes,
    }


def resource_summary(run_dir: Path) -> dict:
    path = run_dir / "resources.jsonl"
    if not path.is_file():
        return {"status": "UNAVAILABLE"}
    records = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    result = {}
    for name in ("broker", "voter-2", "voter-3", "generator"):
        samples = [row[name] for row in records
                   if isinstance(row.get(name), dict) and "rss_bytes" in row[name]]
        if not samples:
            continue
        rss = [sample["rss_bytes"] for sample in samples]
        fds = [sample["fd_count"] for sample in samples]
        tail = samples[len(samples) // 2:]
        tail_rss = [sample["rss_bytes"] for sample in tail]
        tail_fds = [sample["fd_count"] for sample in tail]
        timed = [(row["time_mono_ns"], row[name]["cpu_seconds"]) for row in records
                 if isinstance(row.get(name), dict) and "cpu_seconds" in row[name]]
        cpu_mean = None
        if len(timed) > 1 and timed[-1][0] > timed[0][0]:
            cpu_mean = 100 * (timed[-1][1] - timed[0][1]) / ((timed[-1][0] - timed[0][0]) / 1e9)
        rss_ratio = max(rss) / max(1, min(rss))
        fd_growth = max(fds) - min(fds)
        tail_rss_ratio = max(tail_rss) / max(1, min(tail_rss))
        tail_fd_max = max(tail_fds)
        tail_fd_growth = tail_fds[-1] - tail_fds[0]
        result[name] = {
            "samples": len(samples),
            "rss_min_bytes": min(rss), "rss_max_bytes": max(rss),
            "rss_first_bytes": rss[0], "rss_last_bytes": rss[-1],
            "rss_max_min_ratio": rss_ratio,
            "fd_min": min(fds), "fd_max": max(fds), "fd_growth": fd_growth,
            "tail_rss_min_bytes": min(tail_rss), "tail_rss_max_bytes": max(tail_rss),
            "tail_rss_max_min_ratio": tail_rss_ratio,
            "tail_fd_first": tail_fds[0], "tail_fd_last": tail_fds[-1],
            "tail_fd_max": tail_fd_max, "tail_fd_net_growth": tail_fd_growth,
            "cpu_percent_mean": cpu_mean,
            # Startup allocations are excluded from the stability check; the tail is
            # the last half of the sampled process lifetime.
            "no_runaway_rss": tail_rss_ratio <= 1.5,
            "no_runaway_fds": (tail_fd_growth <= 16
                               and tail_fd_max <= max(64, tail_fds[0] * 2)),
        }
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-root", type=Path, required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    runs = []
    for run_dir in sorted(args.results_root.glob(f"{args.prefix}*/")):
        if not (run_dir / "generator/summary.json").is_file():
            continue
        analysis = load_run(run_dir)
        analysis["resources"] = resource_summary(run_dir)
        resource_ok = all(
            value.get("no_runaway_rss", True) and value.get("no_runaway_fds", True)
            for value in analysis["resources"].values() if isinstance(value, dict)
        )
        lane_ok = all(
            lane["no_class_violation"] and lane["complete_delivery"]
            and lane["no_backlog_growth"]
            for lane in analysis["lanes"].values()
        )
        analysis["resource_stable"] = resource_ok
        analysis["sustained_delivery_interval"] = (
            analysis["status"] == "COMPLETE" and lane_ok and resource_ok
        )
        analysis["stable_latency"] = not any(
            lane.get("latency_tail_spike") for lane in analysis["lanes"].values()
        )
        analysis["sustained_interval"] = (
            analysis["sustained_delivery_interval"] and analysis["stable_latency"]
        )
        runs.append(analysis)
    (args.output / "sustained-analysis.json").write_text(json.dumps(runs, indent=2) + "\n")
    lines = [
        "# Focused longer sustainable-region analysis",
        "",
        "Per-run verdicts are limited to the measured interval and workload. No percentile is averaged.",
        "",
        "| run | lane | offered | committed | delivered | acked | ack p99 ms | cack p99 ms | rejected/unknown/shed | final outstanding | second-half max | latency spike | delivery sustained | unqualified sustained |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- | --- | --- |",
    ]
    for run in runs:
        for lane, values in run["lanes"].items():
            lines.append(
                f"| {run['run']} | {lane} | {values['measured_offered']} | {values['measured_committed']} | "
                f"{values['measured_delivered_copies']} | {values['measured_consumer_acked']} | "
                f"{'' if values['ack_p99_ms'] is None else f'{values['ack_p99_ms']:.3f}'} | "
                f"{'' if values['consumer_ack_p99_ms'] is None else f'{values['consumer_ack_p99_ms']:.3f}'} | "
                f"{values['rejected']}/{values['unknown']}/{values['shed']} | {values['final_outstanding']} | "
                f"{values['second_half_max_outstanding']} | {values['latency_tail_spike']} | "
                f"{run['sustained_delivery_interval']} | {run['sustained_interval']} |"
            )
    (args.output / "sustained-analysis.md").write_text("\n".join(lines) + "\n")
    print(json.dumps({
        "runs": len(runs),
        "all_delivery_sustained": all(r["sustained_delivery_interval"] for r in runs),
        "all_stable_latency": all(r["stable_latency"] for r in runs),
        "all_unqualified_sustained": all(r["sustained_interval"] for r in runs),
    }))


if __name__ == "__main__":
    main()
