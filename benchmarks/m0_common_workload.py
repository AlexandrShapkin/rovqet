#!/usr/bin/env python3
"""Independent M0.1b common-workload oracle, raw/HDR math and evidence helpers.

This module is a second implementation written independently of the Rust
testkit oracle. It reads append-only raw JSONL journals, reconstructs the
deterministic plan from configuration, and independently recomputes identities,
counts, timing metrics, nearest-rank quantiles, HDR histogram bounds/overflow
and machine-readable verdicts. SYNTHETIC vectors are kept explicitly separate
from REAL control-receiver measurements.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
MAX_JSONL_LINE = 64 * 1024
MASK64 = (1 << 64) - 1
MAGIC = b"RQT1"
DEFAULT_MAX_GENERATOR_LATENESS_NS = 5_000_000
DEFAULT_MAX_DELIVERY_LATENCY_NS = 100_000_000
DEFAULT_FIRST_T0_NS = 50_000_000
METRIC_HDR_CONFIG = {"significant_value_digits": 3, "lowest_discernible_value": 1,
                     "highest_trackable_value": 10_000_000_000}


def rotl64(value: int, shift: int) -> int:
    value &= MASK64
    return ((value << shift) | (value >> (64 - shift))) & MASK64


def next_random(state: int) -> tuple[int, int]:
    state = (state + 0x9E3779B97F4A7C15) & MASK64
    value = state
    value = ((value ^ (value >> 30)) * 0xBF58476D1CE4E5B9) & MASK64
    value = ((value ^ (value >> 27)) * 0x94D049BB133111EB) & MASK64
    return (value ^ (value >> 31)) & MASK64, state


def payload(seed: int, ident: int, publisher: int, size: int) -> bytes:
    if size < 20:
        raise ValueError("payload too small")
    out = bytearray(size)
    out[0:4] = MAGIC
    out[4:12] = (ident & MASK64).to_bytes(8, "big")
    out[12:20] = (publisher & MASK64).to_bytes(8, "big")
    state = (seed ^ rotl64(ident & MASK64, 17) ^ rotl64(publisher & MASK64, 41)) & MASK64
    offset = 20
    while offset < size:
        value, state = next_random(state)
        word = value.to_bytes(8, "big")
        take = min(8, size - offset)
        out[offset:offset + take] = word[:take]
        offset += take
    return bytes(out)


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def payload_identity(data: bytes) -> tuple[int, int]:
    if len(data) < 20 or data[:4] != MAGIC:
        raise ValueError("invalid workload payload identity")
    return (int.from_bytes(data[4:12], "big"), int.from_bytes(data[12:20], "big"))


def interval_for_rate(rate: int) -> int:
    if rate <= 0 or rate > 10_000_000:
        raise ValueError("rate must be 1..=10,000,000")
    return max(1, 1_000_000_000 // rate)


def validate_config(config: dict[str, Any]) -> None:
    required = {
        "seed", "messages", "recipients", "payload_bytes", "rate", "interval_ns",
        "first_t0_ns", "publishers", "max_generator_lateness_ns", "max_delivery_latency_ns",
    }
    if set(config) != required:
        raise ValueError("config fields mismatch")
    messages = config["messages"]
    recipients = config["recipients"]
    if not isinstance(messages, int) or not 1 <= messages <= 1_000_000:
        raise ValueError("messages must be 1..=1,000,000")
    if not isinstance(recipients, int) or not 1 <= recipients <= 4096:
        raise ValueError("recipients must be 1..=4096")
    if messages * recipients > 5_000_000:
        raise ValueError("message*recipient slots exceed 5,000,000")
    if not isinstance(config["payload_bytes"], int) or not 20 <= config["payload_bytes"] <= 65_536:
        raise ValueError("payload_bytes must be 20..=65536")
    if not isinstance(config["publishers"], int) or not 1 <= config["publishers"] <= 1000:
        raise ValueError("publishers must be 1..=1000")
    if not isinstance(config["rate"], int) or not 1 <= config["rate"] <= 10_000_000:
        raise ValueError("rate must be 1..=10,000,000")
    for key in ("interval_ns", "first_t0_ns", "max_generator_lateness_ns",
                "max_delivery_latency_ns", "seed"):
        if not isinstance(config[key], int) or config[key] < 0:
            raise ValueError(f"invalid {key}")
    if config["interval_ns"] == 0:
        raise ValueError("interval_ns must be positive")
    if config["max_generator_lateness_ns"] == 0 or config["max_delivery_latency_ns"] == 0:
        raise ValueError("timing bounds must be positive")


def build_plan(config: dict[str, Any]) -> dict[str, Any]:
    validate_config(config)
    messages = []
    recipients = list(range(config["recipients"]))
    for index in range(config["messages"]):
        ident = index
        publisher = index % config["publishers"]
        body = payload(config["seed"], ident, publisher, config["payload_bytes"])
        t0 = config["first_t0_ns"] + index * config["interval_ns"]
        messages.append({
            "id": ident,
            "publisher": publisher,
            "recipients": list(recipients),
            "digest": digest(body),
            "payload_bytes": config["payload_bytes"],
            "t0_ns": t0,
        })
    canonical = "".join(
        f"{m['id']}|{m['publisher']}|{','.join(map(str, m['recipients']))}|"
        f"{m['digest']}|{m['payload_bytes']}|{m['t0_ns']}\n"
        for m in messages
    )
    return {"config": dict(config), "plan_digest": digest(canonical.encode("utf-8")),
            "messages": messages}


def default_config(messages: int = 100, recipients: int = 10, rate: int = 100,
                   seed: int = 42, payload_bytes: int = 256,
                   first_t0_ns: int = DEFAULT_FIRST_T0_NS,
                   max_generator_lateness_ns: int = DEFAULT_MAX_GENERATOR_LATENESS_NS,
                   max_delivery_latency_ns: int = DEFAULT_MAX_DELIVERY_LATENCY_NS,
                   publishers: int = 1) -> dict[str, Any]:
    return {
        "seed": seed,
        "messages": messages,
        "recipients": recipients,
        "payload_bytes": payload_bytes,
        "rate": rate,
        "interval_ns": interval_for_rate(rate),
        "first_t0_ns": first_t0_ns,
        "publishers": publishers,
        "max_generator_lateness_ns": max_generator_lateness_ns,
        "max_delivery_latency_ns": max_delivery_latency_ns,
    }


def nearest_rank(values: list[int], numerator: int, denominator: int) -> int | None:
    if not values or denominator <= 0 or numerator <= 0 or numerator > denominator:
        return None
    rank = max(1, (len(values) * numerator + denominator - 1) // denominator)
    return sorted(values)[rank - 1]


class HdrConfigError(ValueError):
    pass


class HdrHistogram:
    """Independent log-linear HDR-style histogram mirroring the Rust bounds."""

    def __init__(self, significant_value_digits: int, lowest_discernible_value: int,
                 highest_trackable_value: int):
        if not 1 <= significant_value_digits <= 4:
            raise HdrConfigError("significant_value_digits must be 1..=4")
        if lowest_discernible_value <= 0 or (lowest_discernible_value & (lowest_discernible_value - 1)):
            raise HdrConfigError("lowest_discernible_value must be a positive power of two")
        if highest_trackable_value < lowest_discernible_value:
            raise HdrConfigError("highest_trackable_value must be >= lowest_discernible_value")
        self.significant_value_digits = significant_value_digits
        self.lowest_discernible_value = lowest_discernible_value
        self.highest_trackable_value = highest_trackable_value
        self.unit_magnitude = lowest_discernible_value.bit_length() - 1
        two_sig = 2 * (10 ** significant_value_digits)
        sub_bucket_count = 1 << ((two_sig - 1).bit_length())
        self.half_count = sub_bucket_count // 2
        self.half_magnitude = self.half_count.bit_length() - 1
        self.max_bucket = self.bucket_of(highest_trackable_value)
        length = (self.max_bucket + 2) * self.half_count
        if length > 4_000_000:
            raise HdrConfigError("histogram allocation exceeds bound")
        self.counts = [0] * length
        self.underflow_count = 0
        self.overflow_count = 0
        self.tracked_count = 0
        self.total_count = 0

    def bucket_of(self, value: int) -> int:
        if value == 0:
            return 0
        ceiling = (value | (value - 1)).bit_length()
        bucket = ceiling - self.unit_magnitude - (self.half_magnitude + 1)
        return max(0, bucket)

    def index_for(self, value: int) -> int:
        if value == 0:
            return 0
        bucket = self.bucket_of(value)
        shift = bucket + self.unit_magnitude
        return bucket * self.half_count + (value >> shift)

    def bounds_for_index(self, index: int) -> tuple[int, int]:
        if index < self.half_count * 2:
            bucket, sub = 0, index
        else:
            bucket = index // self.half_count - 1
            sub = index - bucket * self.half_count
        shift = bucket + self.unit_magnitude
        width = 1 << shift
        low = sub << shift
        return low, low + width - 1

    def representative(self, index: int) -> tuple[int, int, int]:
        low, high = self.bounds_for_index(index)
        return low + (high - low) // 2, low, high

    def record(self, value: int) -> None:
        self.total_count += 1
        if value > self.highest_trackable_value:
            self.overflow_count += 1
            return
        if value != 0 and value < self.lowest_discernible_value:
            self.underflow_count += 1
            return
        index = self.index_for(value)
        if index >= len(self.counts):
            self.overflow_count += 1
            return
        self.counts[index] += 1
        self.tracked_count += 1

    def quantile_info(self, numerator: int, denominator: int) -> dict[str, Any] | None:
        if self.total_count == 0 or denominator <= 0 or numerator <= 0 or numerator > denominator:
            return None
        rank = max(1, (self.total_count * numerator + denominator - 1) // denominator)
        if rank <= self.underflow_count:
            return {"rank": rank, "count": self.total_count, "value_ns": None,
                    "lower_ns": None, "upper_ns": None, "underflow": True, "overflow": False}
        cumulative = self.underflow_count
        for index, count in enumerate(self.counts):
            if count == 0:
                continue
            cumulative += count
            if cumulative >= rank:
                value, lower, upper = self.representative(index)
                return {"rank": rank, "count": self.total_count, "value_ns": value,
                        "lower_ns": lower, "upper_ns": upper, "underflow": False,
                        "overflow": False}
        if rank <= self.underflow_count + self.tracked_count + self.overflow_count:
            return {"rank": rank, "count": self.total_count, "value_ns": None,
                    "lower_ns": None, "upper_ns": None, "underflow": False, "overflow": True}
        return None

    def max_relative_error_bound(self) -> float:
        return 1.0 / self.half_count


def summarize_metric(values: list[int]) -> dict[str, Any]:
    histogram = HdrHistogram(METRIC_HDR_CONFIG["significant_value_digits"],
                             METRIC_HDR_CONFIG["lowest_discernible_value"],
                             METRIC_HDR_CONFIG["highest_trackable_value"])
    for value in values:
        histogram.record(value)
    return {
        "status": "N/A" if not values else "AVAILABLE",
        "count": len(values),
        "p50_ns": nearest_rank(values, 50, 100),
        "p95_ns": nearest_rank(values, 95, 100),
        "p99_ns": nearest_rank(values, 99, 100),
        "p999_ns": nearest_rank(values, 999, 1000),
        "max_ns": max(values) if values else None,
        "min_ns": min(values) if values else None,
        "nearest_rank_rule": "sort ascending; rank=ceil(p*n); 1-based",
        "hdr": {
            "significant_value_digits": histogram.significant_value_digits,
            "lowest_discernible_value": histogram.lowest_discernible_value,
            "highest_trackable_value": histogram.highest_trackable_value,
            "total_count": histogram.total_count,
            "tracked_count": histogram.tracked_count,
            "underflow_count": histogram.underflow_count,
            "overflow_count": histogram.overflow_count,
            "max_relative_error_bound": f"{histogram.max_relative_error_bound():.6f}",
            "p50": histogram.quantile_info(50, 100),
            "p95": histogram.quantile_info(95, 100),
            "p99": histogram.quantile_info(99, 100),
            "p999": histogram.quantile_info(999, 1000),
            "max": histogram.quantile_info(1000, 1000),
        },
    }


EVENT_FIELDS: dict[str, set[str]] = {
    "run_start": {"run", "role", "data_class", "fault", "plan_digest", "config", "at_local_ns"},
    "scheduled": {"id", "publisher", "recipients", "digest", "payload_bytes", "t0_ns"},
    "attempted": {"id", "attempt", "t1_ns"},
    "sent": {"id", "attempt", "t2_ns"},
    "outcome": {"id", "attempt", "outcome", "ta_ns"},
    "received": {"id", "publisher", "recipient", "tr_local_ns", "digest", "payload_bytes",
                 "identity_ok"},
    "consumer_ack": {"id", "recipient", "tc_local_ns", "group", "generation"},
    "unexpected_frame": {"recipient", "tr_local_ns", "digest", "reason"},
    "clock_sync": {"phase", "t_g_send_ns", "t_g_recv_ns", "t_r_recv_ns", "t_r_send_ns",
                   "rtt_ns", "offset_ns", "max_error_ns"},
    "error": {"message", "at_local_ns"},
    "run_end": {"at_local_ns", "frames_expected", "frames_received", "note"},
}
OUTCOMES = {"admitted", "committed_local", "committed_quorum", "rejected", "unknown",
            "published_unconfirmed"}


def validate_event(obj: Any) -> dict[str, Any]:
    if not isinstance(obj, dict):
        raise ValueError("event must be an object")
    tag = obj.get("event")
    if tag not in EVENT_FIELDS:
        raise ValueError(f"unknown event tag {tag!r}")
    extra = set(obj) - EVENT_FIELDS[tag] - {"event"}
    if extra:
        raise ValueError(f"unknown fields for {tag}: {sorted(extra)}")
    missing = (EVENT_FIELDS[tag] | {"event"}) - set(obj)
    if missing:
        raise ValueError(f"missing fields for {tag}: {sorted(missing)}")
    if tag == "run_start":
        validate_config(obj["config"])
        for key in ("run", "role", "data_class", "fault", "plan_digest"):
            if not isinstance(obj[key], str):
                raise ValueError(f"run_start.{key} must be string")
        if not isinstance(obj["at_local_ns"], int):
            raise ValueError("run_start.at_local_ns must be integer")
    elif tag in ("attempted", "sent"):
        if not isinstance(obj["id"], int) or not isinstance(obj["attempt"], int):
            raise ValueError(f"{tag} id/attempt must be integers")
        time_key = "t1_ns" if tag == "attempted" else "t2_ns"
        if not isinstance(obj[time_key], int):
            raise ValueError(f"{tag}.{time_key} must be integer")
    elif tag == "outcome":
        if obj["outcome"] not in OUTCOMES:
            raise ValueError("invalid outcome")
        if not isinstance(obj["id"], int) or not isinstance(obj["attempt"], int):
            raise ValueError("outcome id/attempt must be integers")
        if obj["ta_ns"] is not None and not isinstance(obj["ta_ns"], int):
            raise ValueError("outcome.ta_ns must be integer or null")
    elif tag == "scheduled":
        if not isinstance(obj["id"], int) or not isinstance(obj["publisher"], int):
            raise ValueError("scheduled id/publisher must be integers")
        if not isinstance(obj["recipients"], list) or any(
            not isinstance(r, int) for r in obj["recipients"]
        ):
            raise ValueError("scheduled recipients must be integer list")
        if not isinstance(obj["digest"], str) or not isinstance(obj["payload_bytes"], int) \
                or not isinstance(obj["t0_ns"], int):
            raise ValueError("scheduled fields invalid")
    elif tag == "received":
        if obj["id"] is not None and not isinstance(obj["id"], int):
            raise ValueError("received.id invalid")
        if obj["publisher"] is not None and not isinstance(obj["publisher"], int):
            raise ValueError("received.publisher invalid")
        for key in ("recipient", "tr_local_ns", "payload_bytes"):
            if not isinstance(obj[key], int):
                raise ValueError(f"received.{key} invalid")
        if not isinstance(obj["digest"], str) or not isinstance(obj["identity_ok"], bool):
            raise ValueError("received digest/identity invalid")
    elif tag == "consumer_ack":
        if obj["id"] is not None and not isinstance(obj["id"], int):
            raise ValueError("consumer_ack.id invalid")
        for key in ("recipient", "tc_local_ns", "generation"):
            if not isinstance(obj[key], int):
                raise ValueError(f"consumer_ack.{key} invalid")
        if not isinstance(obj["group"], str):
            raise ValueError("consumer_ack.group invalid")
    elif tag == "clock_sync":
        for key in ("t_g_send_ns", "t_g_recv_ns", "t_r_recv_ns", "t_r_send_ns",
                    "rtt_ns", "offset_ns", "max_error_ns"):
            if not isinstance(obj[key], int):
                raise ValueError(f"clock_sync.{key} invalid")
        if not isinstance(obj["phase"], str):
            raise ValueError("clock_sync.phase invalid")
    elif tag == "unexpected_frame":
        if not isinstance(obj["recipient"], int) or not isinstance(obj["tr_local_ns"], int):
            raise ValueError("unexpected_frame fields invalid")
        if not isinstance(obj["digest"], str) or not isinstance(obj["reason"], str):
            raise ValueError("unexpected_frame fields invalid")
    elif tag == "error":
        if not isinstance(obj["message"], str) or not isinstance(obj["at_local_ns"], int):
            raise ValueError("error fields invalid")
    elif tag == "run_end":
        if not isinstance(obj["at_local_ns"], int):
            raise ValueError("run_end.at_local_ns invalid")
        for key in ("frames_expected", "frames_received"):
            if obj[key] is not None and not isinstance(obj[key], int):
                raise ValueError(f"run_end.{key} invalid")
        if obj["note"] is not None and not isinstance(obj["note"], str):
            raise ValueError("run_end.note invalid")
    return obj


def load_events(path: str | Path) -> list[dict[str, Any]]:
    raw = Path(path).read_bytes()
    if not raw:
        raise ValueError("empty journal")
    events = []
    start = 0
    number = 0
    while start < len(raw):
        newline = raw.find(b"\n", start)
        if newline < 0:
            raise ValueError(f"truncated/oversized JSONL line {number + 1}")
        number += 1
        line = raw[start:newline + 1]
        if len(line) > MAX_JSONL_LINE:
            raise ValueError(f"truncated/oversized JSONL line {number}")
        try:
            obj = json.loads(line)
        except ValueError as exc:
            raise ValueError(f"invalid JSONL line {number}: {exc}") from exc
        events.append(validate_event(obj))
        start = newline + 1
    return events


def _invalid(data_class: str, reason: str) -> dict[str, Any]:
    return {
        "verdict": "INVALID",
        "data_class": data_class,
        "reasons": [reason],
        "counts": {key: 0 for key in COUNT_KEYS},
        "metrics": {},
        "clock": {"syncs": 0, "offset_ns": 0, "clock_error_ns": 0,
                  "max_sync_rtt_ns": 0, "drift_ns": 0, "required_for_real": True},
        "plan_digest": None,
        "max_generator_lateness_ns": None,
        "max_delivery_latency_ns": None,
        "max_observed_lateness_ns": None,
        "max_observed_e2e_ns": None,
    }


COUNT_KEYS = [
    "scheduled", "scheduled_events", "attempted", "attempts", "sent", "sent_attempts",
    "outcomes", "admitted", "admitted_outcomes", "committed_local",
    "committed_local_outcomes", "committed_quorum", "committed_quorum_outcomes",
    "rejected", "unknown", "published_unconfirmed", "delivery_events",
    "unique_delivered", "expected_pairs", "missing_pairs", "missing_admitted_pairs",
    "missing_unknown_pairs", "missing_other_pairs", "duplicates", "corrupt",
    "malformed_payloads", "unexpected", "consumer_acks", "schedule_late",
    "late_delivery", "timing_violations", "timing_ambiguous", "delivery_without_send",
    "missing_attempts", "missing_sent", "missing_outcomes", "duplicate_outcomes",
    "consumer_ack_errors", "plan_mismatches",
]


def _start_meta(events: list[dict[str, Any]], label: str,
                allowed_roles: set[str]) -> dict[str, Any]:
    if not events:
        raise ValueError(f"{label}: empty journal")
    first = events[0]
    if first.get("event") != "run_start":
        raise ValueError(f"{label}: first event must be run_start")
    if first["role"] not in allowed_roles:
        raise ValueError(f"{label}: invalid role {first['role']}")
    if first["data_class"] not in ("real", "synthetic"):
        raise ValueError(f"{label}: invalid data_class {first['data_class']}")
    if len(events) < 2:
        raise ValueError(f"{label}: missing run_end")
    end_seen = False
    for index, event in enumerate(events[1:], 1):
        if event["event"] == "run_start":
            raise ValueError(f"{label}: duplicate run_start at index {index}")
        if event["event"] == "run_end":
            if index != len(events) - 1:
                raise ValueError(f"{label}: event after run_end at index {index}")
            end_seen = True
        elif end_seen:
            raise ValueError(f"{label}: event after run_end at index {index}")
    if not end_seen:
        raise ValueError(f"{label}: missing run_end")
    return first


def _clock_summary(main: list[dict[str, Any]], data_class: str) -> dict[str, Any]:
    syncs = []
    for event in main:
        if event["event"] != "clock_sync":
            continue
        if not event["phase"]:
            raise ValueError("clock_sync phase empty")
        rtt = event["t_g_recv_ns"] - event["t_g_send_ns"]
        if rtt < 0:
            raise ValueError("clock_sync negative generator RTT")
        if rtt != event["rtt_ns"]:
            raise ValueError("clock_sync rtt does not match timestamps")
        left = event["t_r_recv_ns"] - event["t_g_send_ns"]
        right = event["t_r_send_ns"] - event["t_g_recv_ns"]
        offset = (left + right) // 2
        if offset != event["offset_ns"]:
            raise ValueError("clock_sync offset does not match timestamps")
        error = rtt // 2 + rtt % 2
        if error != event["max_error_ns"]:
            raise ValueError("clock_sync error bound does not match RTT")
        syncs.append((event["offset_ns"], rtt))
    if not syncs:
        if data_class == "real":
            raise ValueError("real journal requires clock_sync evidence")
        return {"syncs": 0, "offset_ns": 0, "clock_error_ns": 0, "max_sync_rtt_ns": 0,
                "drift_ns": 0, "required_for_real": True}
    lower, upper = None, None
    max_rtt = 0
    offsets = [offset for offset, _ in syncs]
    for offset, rtt in syncs:
        bound = (rtt + 1) // 2
        lo, hi = offset - bound, offset + bound
        lower = lo if lower is None else max(lower, lo)
        upper = hi if upper is None else min(upper, hi)
        max_rtt = max(max_rtt, rtt)
    if lower is None or upper is None or lower > upper:
        raise ValueError(f"clock_sync bound intervals do not intersect ({lower} > {upper})")
    offset = (lower + upper) // 2
    error = max(offset - lower, upper - offset)
    return {"syncs": len(syncs), "offset_ns": offset, "clock_error_ns": error,
            "max_sync_rtt_ns": max_rtt, "drift_ns": max(offsets) - min(offsets),
            "required_for_real": True}


def reconcile(main: list[dict[str, Any]], observed: list[dict[str, Any]]) -> dict[str, Any]:
    try:
        main_meta = _start_meta(main, "generator", {"generator", "synthetic"})
    except ValueError as exc:
        return _invalid("unknown", str(exc))
    try:
        obs_meta = _start_meta(observed, "receiver", {"receiver", "synthetic"})
    except ValueError as exc:
        return _invalid(main_meta["data_class"], str(exc))
    if main_meta["data_class"] != obs_meta["data_class"]:
        return _invalid(main_meta["data_class"], "generator/receiver data_class mismatch")
    if main_meta["config"] != obs_meta["config"]:
        return _invalid(main_meta["data_class"], "generator/receiver config mismatch")
    if main_meta["plan_digest"] != obs_meta["plan_digest"]:
        return _invalid(main_meta["data_class"], "generator/receiver plan_digest mismatch")
    config = main_meta["config"]
    try:
        expected_plan = build_plan(config)
    except ValueError as exc:
        return _invalid(main_meta["data_class"], str(exc))
    if expected_plan["plan_digest"] != main_meta["plan_digest"]:
        return _invalid(main_meta["data_class"],
                        "run_start plan_digest does not match deterministic plan")
    try:
        clock = _clock_summary(main, main_meta["data_class"])
    except ValueError as exc:
        return _invalid(main_meta["data_class"], str(exc))
    for event in observed:
        if event["event"] in ("clock_sync", "scheduled"):
            return _invalid(main_meta["data_class"],
                            "receiver journal contains generator-only event")
    planned = {m["id"]: m for m in expected_plan["messages"]}
    counts = {key: 0 for key in COUNT_KEYS}
    counts["scheduled"] = len(planned)
    counts["expected_pairs"] = sum(len(m["recipients"]) for m in expected_plan["messages"])
    failures: set[str] = set()
    inconclusive: set[str] = set()
    scheduled_seen: set[int] = set()
    attempts: dict[tuple[int, int], int] = {}
    attempted_ids: set[int] = set()
    sends: dict[tuple[int, int], int] = {}
    sent_ids: set[int] = set()
    outcomes: dict[tuple[int, int], tuple[str, int | None]] = {}
    outcome_ids: dict[int, set[str]] = {}
    lateness_values: list[int] = []
    send_duration_values: list[int] = []
    ack_latency_values: list[int] = []
    max_lateness = 0
    # --- main journal ---
    for event in main[1:]:
        tag = event["event"]
        if tag in ("run_start", "clock_sync", "received", "consumer_ack", "unexpected_frame",
                   "run_end"):
            continue
        if tag == "error":
            failures.add("generator_error")
        elif tag == "scheduled":
            counts["scheduled_events"] += 1
            ident = event["id"]
            plan_item = planned.get(ident)
            if plan_item is None:
                counts["plan_mismatches"] += 1
                failures.add("scheduled_id_not_in_plan")
                continue
            if ident in scheduled_seen:
                counts["plan_mismatches"] += 1
                failures.add("duplicate_scheduled_id")
            scheduled_seen.add(ident)
            if (event["publisher"] != plan_item["publisher"]
                    or event["recipients"] != plan_item["recipients"]
                    or event["digest"] != plan_item["digest"]
                    or event["payload_bytes"] != plan_item["payload_bytes"]
                    or event["t0_ns"] != plan_item["t0_ns"]):
                counts["plan_mismatches"] += 1
                failures.add("scheduled_event_differs_from_deterministic_plan")
        elif tag == "attempted":
            ident, attempt, t1 = event["id"], event["attempt"], event["t1_ns"]
            plan_item = planned.get(ident)
            if plan_item is None:
                counts["plan_mismatches"] += 1
                failures.add("attempt_id_not_in_plan")
                continue
            key = (ident, attempt)
            if key in attempts:
                counts["plan_mismatches"] += 1
                failures.add("duplicate_attempt_key")
                continue
            if t1 < plan_item["t0_ns"]:
                counts["timing_violations"] += 1
                failures.add("attempt_before_scheduled_time")
            else:
                late = t1 - plan_item["t0_ns"]
                max_lateness = max(max_lateness, late)
                lateness_values.append(late)
                if late > config["max_generator_lateness_ns"]:
                    counts["schedule_late"] += 1
                    failures.add("generator_schedule_late")
            attempts[key] = t1
            attempted_ids.add(ident)
            counts["attempts"] += 1
        elif tag == "sent":
            ident, attempt, t2 = event["id"], event["attempt"], event["t2_ns"]
            key = (ident, attempt)
            if key not in attempts:
                failures.add("sent_without_attempt")
                continue
            if key in sends:
                failures.add("duplicate_sent_key")
                continue
            if t2 < attempts[key]:
                counts["timing_violations"] += 1
                failures.add("sent_before_attempt")
            else:
                send_duration_values.append(t2 - attempts[key])
            sends[key] = t2
            sent_ids.add(ident)
            counts["sent_attempts"] += 1
        elif tag == "outcome":
            ident, attempt, outcome, ta = (event["id"], event["attempt"], event["outcome"],
                                           event["ta_ns"])
            key = (ident, attempt)
            if key not in sends:
                failures.add("outcome_without_sent")
                continue
            if key in outcomes:
                counts["duplicate_outcomes"] += 1
                failures.add("duplicate_outcome")
                continue
            if ta is not None:
                if ta < sends[key]:
                    counts["timing_violations"] += 1
                    failures.add("outcome_before_sent")
                else:
                    ack_latency_values.append(ta - sends[key])
            elif outcome != "unknown":
                failures.add("known_outcome_without_ta")
            outcomes[key] = (outcome, ta)
            outcome_ids.setdefault(ident, set()).add(outcome)
            counts["outcomes"] += 1
            if outcome == "admitted":
                counts["admitted_outcomes"] += 1
            elif outcome == "committed_local":
                counts["committed_local_outcomes"] += 1
            elif outcome == "committed_quorum":
                counts["committed_quorum_outcomes"] += 1
            elif outcome == "rejected":
                counts["rejected"] += 1
            elif outcome == "unknown":
                counts["unknown"] += 1
            elif outcome == "published_unconfirmed":
                counts["published_unconfirmed"] += 1
    if counts["scheduled_events"] != len(expected_plan["messages"]) or len(scheduled_seen) != len(planned):
        failures.add("scheduled_set_incomplete_or_extra")
    counts["attempted"] = len(attempted_ids)
    counts["sent"] = len(sent_ids)
    for ident in planned:
        if ident not in attempted_ids:
            counts["missing_attempts"] += 1
        if ident not in sent_ids:
            counts["missing_sent"] += 1
        if ident not in outcome_ids:
            counts["missing_outcomes"] += 1
    for key in attempts:
        if key not in sends:
            counts["missing_sent"] += 1
            failures.add("attempt_without_sent")
    for key in sends:
        if key not in outcomes:
            counts["missing_outcomes"] += 1
            failures.add("sent_without_outcome")
    if counts["missing_attempts"] > 0:
        failures.add("scheduled_id_not_attempted")
    if counts["missing_outcomes"] > 0:
        failures.add("incomplete_outcomes")
    for outcomes_for_id in outcome_ids.values():
        if "admitted" in outcomes_for_id:
            counts["admitted"] += 1
        if "committed_local" in outcomes_for_id:
            counts["committed_local"] += 1
        if "committed_quorum" in outcomes_for_id:
            counts["committed_quorum"] += 1

    def accepted_id(ident: int) -> bool:
        return bool(outcome_ids.get(ident, set()) & {"admitted", "committed_local", "committed_quorum"})

    def unknown_id(ident: int) -> bool:
        return "unknown" in outcome_ids.get(ident, set())

    delivery_attempt: dict[int, int] = {}
    for (ident, attempt) in sends:
        outcome = outcomes.get((ident, attempt), (None, None))[0]
        accepted = outcome in ("admitted", "committed_local", "committed_quorum")
        prior = delivery_attempt.get(ident)
        prior_accepted = prior is not None and outcomes.get(
            (ident, prior), (None, None))[0] in ("admitted", "committed_local", "committed_quorum")
        if (prior is None or (accepted and not prior_accepted)
                or (accepted == prior_accepted and attempt >= prior)):
            delivery_attempt[ident] = attempt
    # --- receiver journal ---
    observed_received_pairs: dict[tuple[int, int], int] = {}
    consumer_ack_seen: set[tuple[int, int]] = set()
    seen_any: set[tuple[int, int]] = set()
    valid_pairs: set[tuple[int, int]] = set()
    e2e_values: list[int] = []
    full_values: list[int] = []
    tc_minus_tr_values: list[int] = []
    tc_minus_t2_values: list[int] = []
    max_e2e = 0
    received_frame_count = 0
    for event in observed[1:]:
        tag = event["event"]
        if tag in ("run_start", "scheduled", "attempted", "sent", "outcome", "clock_sync"):
            continue
        if tag == "error":
            failures.add("receiver_error")
        elif tag == "received":
            counts["delivery_events"] += 1
            received_frame_count += 1
            ident = event["id"]
            if ident is None:
                counts["malformed_payloads"] += 1
                counts["corrupt"] += 1
                failures.add("received_payload_without_identity")
                continue
            plan_item = planned.get(ident)
            if plan_item is None:
                counts["unexpected"] += 1
                failures.add("received_unexpected_message_id")
                continue
            recipient = event["recipient"]
            if recipient not in plan_item["recipients"]:
                counts["unexpected"] += 1
                failures.add("received_unexpected_recipient")
                continue
            pair = (ident, recipient)
            if pair in seen_any:
                counts["duplicates"] += 1
                failures.add("duplicate_receipt")
            seen_any.add(pair)
            identity_and_meta_ok = (
                event["identity_ok"]
                and event["publisher"] == plan_item["publisher"]
                and event["payload_bytes"] == plan_item["payload_bytes"]
            )
            if not identity_and_meta_ok:
                counts["malformed_payloads"] += 1
                counts["corrupt"] += 1
                failures.add("received_identity_or_size_mismatch")
                continue
            if event["digest"] != plan_item["digest"]:
                counts["corrupt"] += 1
                failures.add("corrupt_receipt_digest")
                continue
            if pair in valid_pairs:
                continue
            valid_pairs.add(pair)
            observed_received_pairs[pair] = event["tr_local_ns"]
            if ident not in delivery_attempt:
                counts["delivery_without_send"] += 1
                failures.add("delivery_without_send")
                continue
            t2 = sends[(ident, delivery_attempt[ident])]
            tr_adj = event["tr_local_ns"] - clock["offset_ns"]
            delta = tr_adj - t2
            if delta < 0:
                if -delta <= clock["clock_error_ns"]:
                    counts["timing_ambiguous"] += 1
                    inconclusive.add("delivery_timestamp_within_clock_error")
                else:
                    counts["timing_violations"] += 1
                    failures.add("delivery_before_send")
                continue
            max_e2e = max(max_e2e, delta)
            e2e_values.append(delta)
            t0 = plan_item["t0_ns"]
            if tr_adj >= t0:
                full_values.append(tr_adj - t0)
            else:
                counts["timing_violations"] += 1
                failures.add("delivery_before_schedule")
            if delta > config["max_delivery_latency_ns"]:
                if delta - clock["clock_error_ns"] <= config["max_delivery_latency_ns"]:
                    counts["timing_ambiguous"] += 1
                    inconclusive.add("delivery_latency_boundary_ambiguous")
                else:
                    counts["late_delivery"] += 1
                    failures.add("late_delivery")
        elif tag == "unexpected_frame":
            counts["delivery_events"] += 1
            received_frame_count += 1
            counts["unexpected"] += 1
            failures.add("unexpected_frame")
        elif tag == "consumer_ack":
            ident = event["id"]
            recipient = event["recipient"]
            if ident is None:
                counts["consumer_ack_errors"] += 1
                failures.add("consumer_ack_without_identity")
                continue
            if (ident, recipient) not in observed_received_pairs:
                counts["consumer_ack_errors"] += 1
                failures.add("consumer_ack_without_valid_receipt")
                continue
            if (ident, recipient) in consumer_ack_seen:
                continue
            consumer_ack_seen.add((ident, recipient))
            counts["consumer_acks"] += 1
            tr_raw = observed_received_pairs[(ident, recipient)]
            tc = event["tc_local_ns"]
            if tc < tr_raw:
                counts["timing_violations"] += 1
                failures.add("consumer_ack_before_receipt")
                continue
            tc_minus_tr_values.append(tc - tr_raw)
            if ident in delivery_attempt:
                t2 = sends[(ident, delivery_attempt[ident])]
                tc_adj = tc - clock["offset_ns"]
                delta = tc_adj - t2
                if delta < 0:
                    if -delta <= clock["clock_error_ns"]:
                        counts["timing_ambiguous"] += 1
                        inconclusive.add("consumer_ack_within_clock_error")
                    else:
                        counts["timing_violations"] += 1
                        failures.add("consumer_ack_before_send")
                else:
                    tc_minus_t2_values.append(delta)
        elif tag == "run_end":
            if event["frames_expected"] is not None and event["frames_expected"] != counts["expected_pairs"]:
                failures.add("receiver_frames_expected_mismatch")
            if event["frames_received"] is not None and event["frames_received"] != received_frame_count:
                failures.add("receiver_frames_received_mismatch")
    counts["unique_delivered"] = len(valid_pairs)
    for message in expected_plan["messages"]:
        for recipient in message["recipients"]:
            pair = (message["id"], recipient)
            if pair in valid_pairs:
                continue
            counts["missing_pairs"] += 1
            ident = message["id"]
            if accepted_id(ident):
                counts["missing_admitted_pairs"] += 1
            elif unknown_id(ident):
                counts["missing_unknown_pairs"] += 1
                inconclusive.add("unknown_outcome_missing_delivery")
            else:
                counts["missing_other_pairs"] += 1
    if counts["missing_admitted_pairs"] > 0:
        failures.add("missing_delivery_for_accepted_publication")
    if counts["missing_other_pairs"] > 0:
        failures.add("missing_delivery_for_non_unknown_publication")
    if counts["corrupt"] > 0:
        failures.add("corrupt_receipts")
    if counts["duplicates"] > 0:
        failures.add("duplicate_receipts")
    if counts["unexpected"] > 0:
        failures.add("unexpected_deliveries")
    if counts["unknown"] > 0:
        inconclusive.add("unknown_outcomes_present")
    if counts["delivery_without_send"] > 0:
        failures.add("delivery_without_sent_message")
    metrics = {
        "t1_minus_t0_ns": summarize_metric(lateness_values),
        "t2_minus_t1_ns": summarize_metric(send_duration_values),
        "ta_minus_t2_ns": summarize_metric(ack_latency_values),
        "tr_minus_t2_ns": summarize_metric(e2e_values),
        "tr_minus_t0_ns": summarize_metric(full_values),
        "tc_minus_tr_ns": summarize_metric(tc_minus_tr_values),
        "tc_minus_t2_ns": summarize_metric(tc_minus_t2_values),
    }
    reasons: set[str] = set()
    for tag, count in (
        ("corrupt", counts["corrupt"]),
        ("duplicate", counts["duplicates"]),
        ("missing_pairs", counts["missing_pairs"]),
        ("missing_admitted_pairs", counts["missing_admitted_pairs"]),
        ("missing_unknown_pairs", counts["missing_unknown_pairs"]),
        ("missing_other_pairs", counts["missing_other_pairs"]),
        ("unexpected", counts["unexpected"]),
        ("malformed_payloads", counts["malformed_payloads"]),
        ("unknown_outcomes", counts["unknown"]),
        ("schedule_late", counts["schedule_late"]),
        ("late_delivery", counts["late_delivery"]),
        ("timing_violations", counts["timing_violations"]),
        ("timing_ambiguous", counts["timing_ambiguous"]),
        ("missing_attempts", counts["missing_attempts"]),
        ("missing_sent", counts["missing_sent"]),
        ("missing_outcomes", counts["missing_outcomes"]),
        ("duplicate_outcomes", counts["duplicate_outcomes"]),
        ("consumer_ack_errors", counts["consumer_ack_errors"]),
        ("plan_mismatches", counts["plan_mismatches"]),
    ):
        if count > 0:
            reasons.add(f"{tag}={count}")
    for tag in failures:
        reasons.add(f"fail:{tag}")
    for tag in inconclusive:
        reasons.add(f"unknown:{tag}")
    verdict = "FAIL" if failures else ("INCONCLUSIVE" if inconclusive else "PASS")
    return {
        "verdict": verdict,
        "data_class": main_meta["data_class"],
        "reasons": sorted(reasons),
        "counts": counts,
        "metrics": metrics,
        "clock": clock,
        "plan_digest": expected_plan["plan_digest"],
        "max_generator_lateness_ns": config["max_generator_lateness_ns"],
        "max_delivery_latency_ns": config["max_delivery_latency_ns"],
        "max_observed_lateness_ns": max_lateness if lateness_values else None,
        "max_observed_e2e_ns": max_e2e if e2e_values else None,
    }


def reconcile_files(generator_path: str | Path, receiver_path: str | Path) -> dict[str, Any]:
    try:
        main = load_events(generator_path)
    except (ValueError, OSError) as exc:
        return _invalid("unknown", f"generator journal: {exc}")
    try:
        observed = load_events(receiver_path)
    except (ValueError, OSError) as exc:
        return _invalid("unknown", f"receiver journal: {exc}")
    return reconcile(main, observed)


# --- deterministic event builders for synthetic control vectors ---

def make_events(config: dict[str, Any], data_class: str = "synthetic", fault: str = "none",
                outcome: str = "admitted", include_consumer_acks: bool = True,
                clock_syncs: list[dict[str, Any]] | None = None
                ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    plan = build_plan(config)
    main: list[dict[str, Any]] = [{
        "event": "run_start", "run": "synthetic", "role": "generator",
        "data_class": data_class, "fault": fault, "plan_digest": plan["plan_digest"],
        "config": config, "at_local_ns": 0,
    }]
    observed: list[dict[str, Any]] = [{
        "event": "run_start", "run": "synthetic", "role": "receiver",
        "data_class": data_class, "fault": fault, "plan_digest": plan["plan_digest"],
        "config": config, "at_local_ns": 0,
    }]
    if clock_syncs:
        main.extend(clock_syncs)
    for message in plan["messages"]:
        ident = message["id"]
        main.append({
            "event": "scheduled", "id": ident, "publisher": message["publisher"],
            "recipients": message["recipients"], "digest": message["digest"],
            "payload_bytes": message["payload_bytes"], "t0_ns": message["t0_ns"],
        })
        t1 = message["t0_ns"] + 10
        t2 = t1 + 10
        main.append({"event": "attempted", "id": ident, "attempt": 0, "t1_ns": t1})
        main.append({"event": "sent", "id": ident, "attempt": 0, "t2_ns": t2})
        for recipient in message["recipients"]:
            tr = t2 + 20
            observed.append({
                "event": "received", "id": ident, "publisher": message["publisher"],
                "recipient": recipient, "tr_local_ns": tr, "digest": message["digest"],
                "payload_bytes": message["payload_bytes"], "identity_ok": True,
            })
            if include_consumer_acks:
                observed.append({
                    "event": "consumer_ack", "id": ident, "recipient": recipient,
                    "tc_local_ns": tr + 5, "group": "control", "generation": 1,
                })
        main.append({
            "event": "outcome", "id": ident, "attempt": 0, "outcome": outcome,
            "ta_ns": None if outcome == "unknown" else t2 + 30,
        })
    total_pairs = config["messages"] * config["recipients"]
    main.append({"event": "run_end", "at_local_ns": 100_000_000_000,
                 "frames_expected": None, "frames_received": None, "note": None})
    received_count = len([e for e in observed if e["event"] == "received"])
    observed.append({
        "event": "run_end", "at_local_ns": 100_000_000_000,
        "frames_expected": total_pairs, "frames_received": received_count, "note": None,
    })
    return main, observed


def _find_event(events: list[dict[str, Any]], tag: str, **match: Any) -> int:
    for index, event in enumerate(events):
        if event["event"] != tag:
            continue
        if all(event.get(key) == value for key, value in match.items()):
            return index
    raise KeyError((tag, match))


def build_synthetic_vectors() -> dict[str, dict[str, Any]]:
    """All positive/negative control vectors, clearly labelled synthetic."""
    vectors: dict[str, dict[str, Any]] = {}

    def add(name: str, main: list[dict[str, Any]], observed: list[dict[str, Any]],
            expected_verdict: str, **expected: Any) -> None:
        vectors[name] = {"main": main, "observed": observed,
                         "expected": {"verdict": expected_verdict, **expected}}

    # Positive control and exact 100x10 pair accounting.
    cfg = default_config(100, 10, rate=100)
    main, observed = make_events(cfg)
    add("control_clean_100x10", main, observed, "PASS", delivery_events=1000,
        unique_delivered=1000, missing_pairs=0, duplicates=0, corrupt=0)

    # Raw timing vectors from the test card.
    timing_cfg = default_config(1000, 1, rate=1_000_000, first_t0_ns=10_000_000,
                                max_delivery_latency_ns=10_000_000)
    timing_plan = build_plan(timing_cfg)

    def timing_variant(name: str, tr_offset: int = 0, t0_shift: int = 0,
                       t2_shift: int = 0, ta_shift: int = 0,
                       expected_extra: dict[str, Any] | None = None) -> None:
        local_cfg = dict(timing_cfg)
        if t0_shift:
            local_cfg["first_t0_ns"] += t0_shift
        local_plan = build_plan(local_cfg)
        m, o = make_events(local_cfg)
        by_id = {msg["id"]: msg for msg in timing_plan["messages"]}
        for event in m:
            if event["event"] == "scheduled":
                base = by_id[event["id"]]
                event["t0_ns"] = base["t0_ns"] + t0_shift
            elif event["event"] == "attempted":
                event["t1_ns"] = by_id[event["id"]]["t0_ns"]
            elif event["event"] == "sent":
                event["t2_ns"] = by_id[event["id"]]["t0_ns"] + t2_shift
            elif event["event"] == "outcome":
                event["ta_ns"] = by_id[event["id"]]["t0_ns"] + t2_shift + 30 + ta_shift
        for event in o:
            if event["event"] == "received":
                base = by_id[event["id"]]
                value_us = event["id"] + 1
                event["tr_local_ns"] = (base["t0_ns"] + t2_shift +
                                        value_us * 1000 + tr_offset)
            elif event["event"] == "consumer_ack":
                base = by_id[event["id"]]
                value_us = event["id"] + 1
                event["tc_local_ns"] = (base["t0_ns"] + t2_shift +
                                        value_us * 1000 + tr_offset + 5)
        for event in (m[0], o[0]):
            event["plan_digest"] = local_plan["plan_digest"]
        add(name, m, o, "PASS", **(expected_extra or {}))

    # Base exact 1..1000 microseconds.
    timing_variant("timing_exact_1_to_1000us",
                   expected_extra={"p99_tr_minus_t2_ns": 990_000,
                                   "p99_tr_minus_t0_ns": 990_000})
    timing_variant("timing_plus_5ms_tr", tr_offset=5_000_000,
                   expected_extra={"p99_tr_minus_t2_ns": 5_990_000})
    timing_variant("timing_shift_t0_only", t0_shift=-5_000_000,
                   expected_extra={"p99_tr_minus_t2_ns": 990_000,
                                   "p99_tr_minus_t0_ns": 5_990_000,
                                   "p99_t1_minus_t0_ns": 5_000_000})
    timing_variant("timing_t2_sender_delay", t2_shift=5_000_000,
                   expected_extra={"p99_tr_minus_t2_ns": 990_000,
                                   "p99_tr_minus_t0_ns": 5_990_000,
                                   "p99_ta_minus_t2_ns": 30})

    # Exact 1000 replacement: 100 publications x 10 recipients = 1000 events,
    # 999 unique pairs, one duplicate, one missing.
    cfg = default_config(100, 10, rate=100)
    main, observed = make_events(cfg)
    missing_idx = _find_event(observed, "received", id=99, recipient=9)
    duplicate = next(e for e in observed if e["event"] == "received" and e["id"] == 0
                     and e["recipient"] == 0)
    observed[missing_idx] = dict(duplicate)
    ack_missing_idx = _find_event(observed, "consumer_ack", id=99, recipient=9)
    ack_duplicate = next(e for e in observed if e["event"] == "consumer_ack" and e["id"] == 0
                         and e["recipient"] == 0)
    observed[ack_missing_idx] = dict(ack_duplicate)
    add("replacement_1000", main, observed, "FAIL", delivery_events=1000,
        unique_delivered=999, duplicates=1, missing_pairs=1, missing_admitted_pairs=1)

    cfg = default_config(10, 1, rate=100)
    # Corrupted digest receipt.
    main, observed = make_events(cfg)
    idx = _find_event(observed, "received", id=9)
    observed[idx]["digest"] = "0" * 64
    add("corrupt_digest", main, observed, "FAIL", corrupt=1, missing_pairs=1)

    # Missing receipt.
    main, observed = make_events(cfg)
    ridx = _find_event(observed, "received", id=9)
    observed.pop(ridx)
    aidx = _find_event(observed, "consumer_ack", id=9)
    observed.pop(aidx)
    end = observed[-1]
    end["frames_received"] = len([e for e in observed if e["event"] == "received"])
    add("missing_receipt", main, observed, "FAIL", missing_pairs=1)

    # Duplicate receipt (no drop).
    main, observed = make_events(cfg)
    ridx = _find_event(observed, "received", id=9)
    observed.insert(ridx, dict(observed[ridx]))
    ack_after = _find_event(observed, "consumer_ack", id=9)
    observed.insert(ack_after + 1, dict(observed[ack_after]))
    observed[-1]["frames_received"] = len([e for e in observed if e["event"] == "received"])
    add("duplicate_receipt", main, observed, "FAIL", duplicates=1, unique_delivered=10)

    # Foreign recipient.
    main, observed = make_events(default_config(10, 2, rate=100))
    ridx = _find_event(observed, "received", id=9, recipient=1)
    observed[ridx]["recipient"] = 7
    observed.pop(_find_event(observed, "consumer_ack", id=9, recipient=1))
    observed[-1]["frames_received"] = len([e for e in observed if e["event"] == "received"])
    add("foreign_recipient", main, observed, "FAIL", unexpected=1)

    # Foreign message ID.
    cfg = default_config(10, 1, rate=100)
    main, observed = make_events(cfg)
    ridx = _find_event(observed, "received", id=9)
    observed[ridx]["id"] = 9999
    observed[ridx]["digest"] = "f" * 64
    observed.pop(_find_event(observed, "consumer_ack", id=9))
    add("foreign_id", main, observed, "FAIL", unexpected=1, missing_pairs=1)

    # Late delivery beyond declared E2E boundary.
    cfg = default_config(10, 1, rate=100, max_delivery_latency_ns=100_000_000)
    main, observed = make_events(cfg)
    idx = _find_event(observed, "received", id=9)
    sent_t2 = next(e["t2_ns"] for e in main if e["event"] == "sent" and e["id"] == 9)
    observed[idx]["tr_local_ns"] = sent_t2 + 150_000_000
    observed[_find_event(observed, "consumer_ack", id=9)]["tc_local_ns"] = sent_t2 + 150_000_010
    add("late_delivery", main, observed, "FAIL", late_delivery=1)

    # Timing-boundary violations: delivery before send, outcome before send,
    # attempt before schedule, consumer ack before receipt.
    main, observed = make_events(cfg)
    sent_t2 = next(e["t2_ns"] for e in main if e["event"] == "sent" and e["id"] == 9)
    observed[_find_event(observed, "received", id=9)]["tr_local_ns"] = sent_t2 - 5_000_000
    observed[_find_event(observed, "consumer_ack", id=9)]["tc_local_ns"] = sent_t2 + 5
    add("delivery_before_send", main, observed, "FAIL", timing_violations=1)

    main, observed = make_events(cfg)
    sent_t2 = next(e["t2_ns"] for e in main if e["event"] == "sent" and e["id"] == 9)
    outcome_idx = _find_event(main, "outcome", id=9)
    main[outcome_idx]["ta_ns"] = sent_t2 - 5_000_000
    add("outcome_before_send", main, observed, "FAIL", timing_violations=1)

    main, observed = make_events(cfg)
    attempt_idx = _find_event(main, "attempted", id=9)
    main[attempt_idx]["t1_ns"] = 0
    add("attempt_before_schedule", main, observed, "FAIL", timing_violations=1)

    main, observed = make_events(cfg)
    ridx = _find_event(observed, "received", id=9)
    aidx = _find_event(observed, "consumer_ack", id=9)
    observed[aidx]["tc_local_ns"] = observed[ridx]["tr_local_ns"] - 1
    add("consumer_ack_before_receipt", main, observed, "FAIL", timing_violations=1)

    # Honest UNKNOWN: lost response is not a failure and not counted as admitted.
    main, observed = make_events(cfg)
    main[_find_event(main, "outcome", id=9)]["outcome"] = "unknown"
    main[_find_event(main, "outcome", id=9)]["ta_ns"] = None
    add("unknown_lost_response", main, observed, "INCONCLUSIVE", unknown=1, admitted=9,
        missing_pairs=0)

    # Retry with same ID: attempts counted separately, useful unique work not doubled.
    cfg_retry = default_config(1, 1, rate=100)
    main, observed = make_events(cfg_retry)
    outcome_idx = _find_event(main, "outcome", id=0)
    main[outcome_idx]["outcome"] = "rejected"
    first_t2 = next(e["t2_ns"] for e in main if e["event"] == "sent" and e["id"] == 0)
    main.insert(outcome_idx + 1, {"event": "attempted", "id": 0, "attempt": 1,
                                  "t1_ns": first_t2 + 100})
    main.insert(outcome_idx + 2, {"event": "sent", "id": 0, "attempt": 1,
                                  "t2_ns": first_t2 + 200})
    main.insert(outcome_idx + 3, {"event": "outcome", "id": 0, "attempt": 1,
                                  "outcome": "admitted", "ta_ns": first_t2 + 250})
    # move deliveries after the accepted retry
    for event in observed:
        if event["event"] == "received":
            event["tr_local_ns"] = first_t2 + 210
        elif event["event"] == "consumer_ack":
            event["tc_local_ns"] = first_t2 + 215
    add("retry_same_id", main, observed, "PASS", attempts=2, sent_attempts=2,
        rejected=1, admitted=1, unique_delivered=1, scheduled=1)

    # Metric with zero samples is N/A/null, never zero.
    main, observed = make_events(cfg_retry, include_consumer_acks=False)
    add("no_consumer_ack_metric_na", main, observed, "PASS", consumer_acks=0,
        tc_metric_count=0)

    # Distinct committed stages are counted separately and satisfy accepted IDs.
    cfg_committed = default_config(2, 1, rate=100)
    main, observed = make_events(cfg_committed)
    main[_find_event(main, "outcome", id=0)]["outcome"] = "committed_local"
    main[_find_event(main, "outcome", id=1)]["outcome"] = "committed_quorum"
    add("committed_outcomes", main, observed, "PASS", admitted=0,
        committed_local=1, committed_quorum=1, unique_delivered=2)

    # HDR bucket boundaries around the 3-significant-digit layout.
    cfg_boundary = default_config(5, 1, rate=100)
    main, observed = make_events(cfg_boundary)
    boundary_values = [2047, 2048, 4096, 100_000, 1_000_000]
    for ident, boundary in enumerate(boundary_values):
        t1 = next(e["t1_ns"] for e in main if e["event"] == "attempted" and e["id"] == ident)
        t2 = t1 + boundary
        main[_find_event(main, "sent", id=ident)]["t2_ns"] = t2
        main[_find_event(main, "outcome", id=ident)]["ta_ns"] = t2 + 30
        observed[_find_event(observed, "received", id=ident)]["tr_local_ns"] = t2 + 20
        observed[_find_event(observed, "consumer_ack", id=ident)]["tc_local_ns"] = t2 + 25
    add("hdr_boundaries", main, observed, "PASS")

    # HDR overflow preserves raw max while histogram reports explicit overflow.
    cfg_hdr = default_config(1, 1, rate=100)
    main, observed = make_events(cfg_hdr)
    hdr_t1 = next(e["t1_ns"] for e in main if e["event"] == "attempted" and e["id"] == 0)
    hdr_t2 = hdr_t1 + 20_000_000_000
    main[_find_event(main, "sent", id=0)]["t2_ns"] = hdr_t2
    main[_find_event(main, "outcome", id=0)]["ta_ns"] = hdr_t2 + 30
    observed[_find_event(observed, "received", id=0)]["tr_local_ns"] = hdr_t2 + 20
    observed[_find_event(observed, "consumer_ack", id=0)]["tc_local_ns"] = hdr_t2 + 25
    add("hdr_overflow_raw_preserved", main, observed, "PASS", raw_max=20_000_000_000,
        hdr_overflow=1)

    # Clock-interval ambiguity: a small receipt before send is ambiguous within
    # the documented clock error interval, not upgraded to PASS or FAIL.
    cfg_clock = default_config(1, 1, rate=100)
    sync = [{"event": "clock_sync", "phase": "before", "t_g_send_ns": 0,
             "t_g_recv_ns": 1000, "t_r_recv_ns": 500, "t_r_send_ns": 500,
             "rtt_ns": 1000, "offset_ns": 0, "max_error_ns": 500}]
    main, observed = make_events(cfg_clock, clock_syncs=sync)
    t2 = next(e["t2_ns"] for e in main if e["event"] == "sent")
    # offset=0, clock_error=500; delivery is 100 ns before send but within the error interval.
    observed[_find_event(observed, "received", id=0)]["tr_local_ns"] = t2 - 100
    observed[_find_event(observed, "consumer_ack", id=0)]["tc_local_ns"] = t2 + 10
    add("clock_interval_ambiguous", main, observed, "INCONCLUSIVE",
        timing_ambiguous=1)

    # Structural INVALID: missing run_end / truncated receiver journal.
    main, observed = make_events(default_config(1, 1, rate=100))
    observed.pop()
    add("missing_run_end_invalid", main, observed, "INVALID")

    return vectors


def _metric_value(verdict: dict[str, Any], key: str, field: str) -> Any:
    return verdict["metrics"].get(key, {}).get(field)


def check_vector(name: str, expected: dict[str, Any],
                 verdict: dict[str, Any]) -> list[str]:
    problems: list[str] = []
    if verdict["verdict"] != expected["verdict"]:
        problems.append(f"{name}: verdict {verdict['verdict']} != {expected['verdict']}")
    counts = verdict["counts"]
    for key, value in expected.items():
        if key == "verdict":
            continue
        if key == "p99_tr_minus_t2_ns":
            got = _metric_value(verdict, "tr_minus_t2_ns", "p99_ns")
        elif key == "p99_tr_minus_t0_ns":
            got = _metric_value(verdict, "tr_minus_t0_ns", "p99_ns")
        elif key == "p99_t1_minus_t0_ns":
            got = _metric_value(verdict, "t1_minus_t0_ns", "p99_ns")
        elif key == "p99_ta_minus_t2_ns":
            got = _metric_value(verdict, "ta_minus_t2_ns", "p99_ns")
        elif key == "tc_metric_count":
            got = _metric_value(verdict, "tc_minus_tr_ns", "count")
        elif key == "raw_max":
            got = _metric_value(verdict, "t2_minus_t1_ns", "max_ns")
        elif key == "hdr_overflow":
            got = verdict["metrics"]["t2_minus_t1_ns"]["hdr"]["overflow_count"]
        else:
            got = counts.get(key)
        if got != value:
            problems.append(f"{name}: {key}={got} != expected {value}")
    return problems


def write_jsonl(path: Path, events: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as output:
        for event in events:
            output.write(json.dumps(event, sort_keys=True, separators=(",", ":")) + "\n")


def verify_evidence(evidence_dir: str | Path) -> tuple[bool, list[str]]:
    """Verify checksums, deterministic synthetic vectors and raw recomputation."""
    directory = Path(evidence_dir)
    problems: list[str] = []
    checksum_path = directory / "checksums.sha256"
    if not checksum_path.is_file():
        return False, ["missing checksums.sha256"]
    listed: dict[str, str] = {}
    for line in checksum_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        parts = line.split(None, 1)
        if len(parts) != 2:
            problems.append(f"bad checksum line: {line!r}")
            continue
        expected_hash, rel = parts[0], parts[1].lstrip("*").strip()
        path = (directory / rel).resolve()
        if not path.is_relative_to(directory.resolve()) or not path.is_file():
            problems.append(f"checksum path missing/outside archive: {rel}")
            continue
        actual = hashlib.sha256(path.read_bytes()).hexdigest()
        if actual != expected_hash:
            problems.append(f"checksum mismatch: {rel}")
        listed[rel] = expected_hash
    # Check no unlisted evidence files exist (except the manifest itself).
    for path in sorted(directory.rglob("*")):
        if not path.is_file() or path.name == "checksums.sha256":
            continue
        rel = path.relative_to(directory).as_posix()
        if rel not in listed:
            problems.append(f"unlisted evidence file: {rel}")
    verdicts_path = directory / "verdicts.json"
    if not verdicts_path.is_file():
        problems.append("missing verdicts.json")
        return False, problems
    summary = json.loads(verdicts_path.read_text(encoding="utf-8"))
    if summary.get("schema") != "m0.1b-verdicts-v1":
        problems.append("unexpected verdicts schema")
    if summary.get("status") != "PASS":
        problems.append(f"verdicts status is {summary.get('status')!r}")
    if summary.get("data_class_separation", {}).get("real_dir") != "real" or \
            summary.get("data_class_separation", {}).get("synthetic_dir") != "synthetic":
        problems.append("real/synthetic directory separation not declared")
    # Independently recompute every committed synthetic raw vector.
    vectors = build_synthetic_vectors()
    synthetic_summary = summary.get("synthetic", {})
    for name, vector in vectors.items():
        expected = vector["expected"]
        main_path = directory / "synthetic" / "raw" / f"{name}.generator.jsonl"
        recv_path = directory / "synthetic" / "raw" / f"{name}.receiver.jsonl"
        if not main_path.is_file() or not recv_path.is_file():
            problems.append(f"missing synthetic raw files for {name}")
            continue
        recomputed = reconcile_files(main_path, recv_path)
        problems.extend(check_vector(name, expected, recomputed))
        if recomputed["data_class"] != "synthetic":
            problems.append(f"{name}: data_class not synthetic")
        recorded = synthetic_summary.get(name, {})
        for key in ("verdict", "reasons", "counts", "metrics"):
            if recorded.get(key) != recomputed.get(key):
                problems.append(f"{name}: recorded {key} differs from recomputation")
    # Independently recompute every committed real scenario from raw journals.
    real_summary = summary.get("real", {})
    for name, record in real_summary.items():
        gen_path = directory / "real" / name / "generator.jsonl"
        recv_path = directory / "real" / name / "receiver.jsonl"
        if not gen_path.is_file() or not recv_path.is_file():
            problems.append(f"missing real raw journals for {name}")
            continue
        recomputed = reconcile_files(gen_path, recv_path)
        if recomputed["data_class"] != "real":
            problems.append(f"{name}: data_class not real")
        if recomputed["verdict"] != record.get("verdict"):
            problems.append(f"{name}: real verdict changed")
        if recomputed["counts"] != record.get("counts"):
            problems.append(f"{name}: real counts changed")
        if recomputed["metrics"] != record.get("metrics"):
            problems.append(f"{name}: real metrics changed")
    return (not problems), problems


def main() -> int:
    parser = argparse.ArgumentParser(description="Independent M0.1b common-workload oracle")
    sub = parser.add_subparsers(dest="command", required=True)
    rec = sub.add_parser("reconcile")
    rec.add_argument("--generator", required=True)
    rec.add_argument("--receiver", required=True)
    rec.add_argument("--output")
    syn = sub.add_parser("synthetic")
    syn.add_argument("--output-dir", required=True)
    ver = sub.add_parser("verify")
    ver.add_argument("--evidence-dir", required=True)
    args = parser.parse_args()
    if args.command == "reconcile":
        verdict = reconcile_files(args.generator, args.receiver)
        text = json.dumps(verdict, indent=2, sort_keys=True)
        if args.output:
            Path(args.output).write_text(text + "\n", encoding="utf-8")
        else:
            print(text)
        return 0 if verdict["verdict"] != "INVALID" else 1
    if args.command == "synthetic":
        out = Path(args.output_dir)
        out.mkdir(parents=True, exist_ok=True)
        results = {}
        for name, vector in build_synthetic_vectors().items():
            write_jsonl(out / "raw" / f"{name}.generator.jsonl", vector["main"])
            write_jsonl(out / "raw" / f"{name}.receiver.jsonl", vector["observed"])
            verdict = reconcile(vector["main"], vector["observed"])
            problems = check_vector(name, vector["expected"], verdict)
            results[name] = {"expected": vector["expected"], "verdict": verdict,
                             "problems": problems}
        (out / "results.json").write_text(
            json.dumps(results, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        failed = [name for name, item in results.items() if item["problems"]]
        if failed:
            print("synthetic vector failures:", failed)
            return 1
        print(f"synthetic vectors PASS: {len(results)}")
        return 0
    if args.command == "verify":
        ok, problems = verify_evidence(args.evidence_dir)
        if not ok:
            print("evidence verification FAILED")
            for problem in problems:
                print(" -", problem)
            return 1
        print("evidence verification PASS")
        return 0
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
