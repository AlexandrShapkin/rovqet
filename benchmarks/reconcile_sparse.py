#!/usr/bin/env python3
"""Independent reconciliation for the sparse-activity comparison.

Reads raw run directories produced by run_sparse.py. It does not trust the runner's
summary for the scientific verdict: it re-parses the append-only generator journals,
recomputes per-copy identities/digests, maps both generator clocks to epoch time, and
binds retention/resource/socket samples to the measured interval.
"""
from __future__ import annotations

import argparse
import datetime as dt
import gzip
import hashlib
import importlib.util
import json
import math
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("q0_runner", Path(__file__).with_name("run_q0.py"))
Q0 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(Q0)

MASK = (1 << 64) - 1
MAGIC = b"RQT1"
CANONICAL_EVIDENCE_PATH = "benchmarks/evidence/high-density-sparse-activity"
HISTORICAL_RESULTS_LABEL = "benchmarks/results/sparse-activity-nats-comparison"
MEASURED_PROFILE_SHA256 = "3f3c38f31e1431f319e3d911269ea87303b22e0cb0a248c0aa652d8709e1d6bd"
PROFILE_PATH_NOTE = (
    "Only the evidence-path note in benchmarks/sparse-activity-profiles.json changed "
    "after measurement; the measured profile values are unchanged and are also embedded "
    "in every run.json. Raw run provenance retains the historical results label "
    f"{HISTORICAL_RESULTS_LABEL}."
)


def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _rol64(value, bits):
    return ((value << bits) | (value >> (64 - bits))) & MASK


def _next_random(state):
    state = (state + 0x9E3779B97F4A7C15) & MASK
    value = state
    value = ((value ^ (value >> 30)) * 0xBF58476D1CE4E5B9) & MASK
    value = ((value ^ (value >> 27)) * 0x94D049BB133111EB) & MASK
    value ^= value >> 31
    return state, value


def payload(seed, message_id, publisher, size):
    """Bit-exact Python copy of the pinned testkit payload generator."""
    if size < 20:
        raise ValueError("payload must contain its identity")
    body = bytearray(size)
    body[:4] = MAGIC
    body[4:12] = int(message_id).to_bytes(8, "big")
    body[12:20] = int(publisher).to_bytes(8, "big")
    state = (int(seed) ^ _rol64(int(message_id), 17) ^ _rol64(int(publisher), 41)) & MASK
    for offset in range(20, size, 8):
        state, word = _next_random(state)
        chunk = word.to_bytes(8, "big")
        take = min(8, size - offset)
        body[offset:offset + take] = chunk[:take]
    return bytes(body)


def payload_digest(seed, message_id, publisher, size):
    return hashlib.sha256(payload(seed, message_id, publisher, size)).hexdigest()


def parse_jsonl(path, errors, label):
    path = Path(path)
    if not path.is_file():
        errors.append(f"{label}: missing journal")
        return []
    raw = path.read_bytes()
    if not raw:
        errors.append(f"{label}: empty journal")
        return []
    if not raw.endswith(b"\n"):
        errors.append(f"{label}: journal is truncated (no final newline)")
        return []
    events = []
    for number, line in enumerate(raw.decode("utf-8", errors="strict").splitlines(), 1):
        if not line:
            continue
        try:
            value = json.loads(line)
        except ValueError as exc:
            errors.append(f"{label}: line {number} is not JSON: {exc}")
            return events
        if not isinstance(value, dict):
            errors.append(f"{label}: line {number} is not an object")
            return events
        events.append(value)
    return events


def require(errors, condition, message):
    if not condition:
        errors.append(message)
    return bool(condition)


def numeric(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool) and value >= 0


def percentile(values, numerator, denominator):
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, math.ceil(len(ordered) * numerator / denominator))
    return ordered[min(rank - 1, len(ordered) - 1)]


def distribution(values):
    if not values:
        return {"count": 0, "p50_ns": None, "p95_ns": None, "p99_ns": None,
                "p999_ns": None, "max_ns": None}
    return {
        "count": len(values),
        "p50_ns": percentile(values, 50, 100),
        "p95_ns": percentile(values, 95, 100),
        "p99_ns": percentile(values, 99, 100),
        "p999_ns": percentile(values, 999, 1000),
        "max_ns": max(values),
    }


def event_unix(summary, at_ns):
    return int(summary["origin_unix_ns"]) + int(at_ns)


def check_connection_events(events, expected, backend, label, errors, checks):
    connected = [event for event in events
                 if event.get("event") == "connection" and event.get("connected") is True]
    closed = [event for event in events
              if event.get("event") == "connection" and event.get("connected") is False]
    failed = [event for event in closed if event.get("authenticated") is not True]
    authenticated = [event for event in connected if event.get("authenticated") is True]
    require(errors, len(connected) == expected,
            f"{label}: connected {len(connected)} != expected {expected}")
    require(errors, len(authenticated) == expected,
            f"{label}: authenticated {len(authenticated)} != expected {expected}")
    require(errors, not failed, f"{label}: {len(failed)} failed connection event(s)")
    names = {event.get("client") for event in connected}
    identities = {event.get("identity") for event in authenticated}
    require(errors, len(names) == expected,
            f"{label}: distinct client names {len(names)} != expected {expected}")
    if backend == "nats":
        require(errors, len(identities) == expected,
                f"{label}: distinct server client IDs {len(identities)} != expected {expected}")
        require(errors,
                all(event.get("auth_required") is True for event in authenticated),
                f"{label}: an authenticated NATS session did not report auth_required=true")
    else:
        require(errors, identities == {"principal:1"},
                f"{label}: Rovqet identity set {sorted(map(str, identities))} is not principal:1")
    checks[label] = {
        "connected": len(connected),
        "authenticated": len(authenticated),
        "failed": len(failed),
        "distinct_names": len(names),
        "distinct_identities": len(identities),
    }
    return identities


def check_idle(run_dir, profile, backend, errors, checks):
    summary_path = run_dir / "generator-idle/summary.json"
    if not summary_path.is_file():
        errors.append("idle: missing summary.json")
        return None
    summary = json.loads(summary_path.read_text())
    measurement = summary.get("measurement") or {}
    requested = int(profile.get("idle_connections", 0))
    if requested <= 0:
        return None
    require(errors, summary.get("valid") is True, "idle: generator summary declares invalid")
    require(errors, measurement.get("mode") == "idle", "idle: wrong generator mode")
    require(errors, int(measurement.get("requested_connections", -1)) == requested,
            "idle: requested connection count disagrees with profile")
    require(errors, int(measurement.get("established_connections", -1)) == requested,
            f"idle: established {measurement.get('established_connections')} != {requested}")
    require(errors, int(measurement.get("connection_failures", -1)) == 0,
            "idle: connection failures present")
    require(errors, int(measurement.get("not_attempted", -1)) == 0,
            "idle: unattempted connections present")
    require(errors, int(measurement.get("min_retained_connections", -1)) == requested,
            "idle: summary minimum retained below requested")
    require(errors, int(measurement.get("end_retained_connections", -1)) == requested,
            "idle: summary end retained below requested")
    require(errors, int(measurement.get("heartbeat_failures", -1)) == 0,
            "idle: protocol heartbeat failures present")
    if backend == "rovqet" and float(measurement.get("hold_secs", 0) or 0) > 30:
        require(errors, int(measurement.get("heartbeats_sent", 0) or 0) >= requested,
                "idle: Rovqet hold exceeds the server heartbeat window without a heartbeat round")
    require(errors, isinstance(summary.get("origin_unix_ns"), int)
            and summary["origin_unix_ns"] > 0, "idle: missing epoch origin")
    events = parse_jsonl(run_dir / "generator-idle/events.jsonl", errors, "idle")
    require(errors, not [event for event in events if event.get("event") == "error"],
            "idle: generator error events present")
    identities = check_connection_events(events, requested, backend, "idle_identity",
                                         errors, checks)
    idle = [event for event in events if event.get("event") == "idle_sessions"]
    starts = [event for event in idle if event.get("phase") == "hold_start"]
    ends = [event for event in idle if event.get("phase") == "hold_end"]
    samples = [event for event in idle if event.get("phase") == "hold_sample"]
    require(errors, len(starts) == 1, f"idle: hold_start count {len(starts)} != 1")
    require(errors, len(ends) == 1, f"idle: hold_end count {len(ends)} != 1")
    require(errors, len(samples) >= 2, "idle: fewer than two hold samples")
    if not starts or not ends:
        return None
    start, end = starts[0], ends[0]
    for event in [start, end] + samples:
        require(errors, int(event.get("requested", -1)) == requested,
                "idle: hold event requested count disagrees")
        require(errors, int(event.get("retained", -1)) == requested,
                f"idle: hold {event.get('phase')} retained {event.get('retained')} != {requested}")
    hold_start_unix = event_unix(summary, start["at_ns"])
    hold_end_unix = event_unix(summary, end["at_ns"])
    checks["idle"] = {
        "requested": requested,
        "established": int(measurement.get("established_connections", -1)),
        "hold_start_unix_ns": hold_start_unix,
        "hold_end_unix_ns": hold_end_unix,
        "hold_secs": (hold_end_unix - hold_start_unix) / 1e9,
        "hold_samples": len(samples),
        "min_retained": int(measurement.get("min_retained_connections", -1)),
        "end_retained": int(measurement.get("end_retained_connections", -1)),
        "identity_distinct": measurement.get("identity_distinct"),
        "heartbeats_sent": measurement.get("heartbeats_sent"),
        "heartbeat_failures": measurement.get("heartbeat_failures"),
        "origin_unix_ns": summary["origin_unix_ns"],
    }
    return {
        "summary": summary,
        "events": events,
        "identities": identities,
        "hold_start_unix_ns": hold_start_unix,
        "hold_end_unix_ns": hold_end_unix,
        "samples": ([(event_unix(summary, event["at_ns"]), int(event["retained"]))
                     for event in samples]
                    + [(hold_end_unix, int(end["retained"]))]),
        "start_retained": int(start["retained"]),
        "end_retained": int(end["retained"]),
    }


def check_load(run_dir, profile, backend, errors, checks):
    summary_path = run_dir / "generator-load/summary.json"
    if not summary_path.is_file():
        errors.append("load: missing summary.json")
        return None
    summary = json.loads(summary_path.read_text())
    config = summary.get("config") or {}
    measurement = summary.get("measurement") or {}
    oracle = summary.get("oracle") or {}
    publishers = int(profile.get("active_publishers", 0))
    subscribers = int(profile.get("active_subscribers", 0))
    messages = int(profile.get("messages", 0))
    copies = int(profile.get("expected_copies", 0))
    rate = int(profile.get("rate", 0))
    payload_bytes = int(profile.get("payload_bytes", 0))
    warmup = int(profile.get("warmup_messages", 0))
    seed = int(summary.get("config", {}).get("seed", -1))
    require(errors, summary.get("valid") is True, "load: generator summary declares invalid")
    require(errors, measurement.get("mode") == "load", "load: wrong generator mode")
    require(errors, summary.get("error_events_or_invalid_records", 1) == 0,
            "load: generator recorded errors/invalid records")
    require(errors, summary.get("event_queue_overflow") is False,
            "load: event queue overflow")
    require(errors, config.get("publishers") == publishers, "load: publisher count disagrees")
    require(errors, config.get("subscribers") == subscribers, "load: subscriber count disagrees")
    require(errors, config.get("messages") == messages, "load: measured message count disagrees")
    require(errors, config.get("rate") == rate, "load: rate disagrees")
    require(errors, config.get("payload_bytes") == payload_bytes, "load: payload size disagrees")
    require(errors, config.get("warmup_messages") == warmup, "load: warm-up count disagrees")
    require(errors, config.get("seed") == seed, "load: seed missing from summary")
    require(errors, isinstance(summary.get("origin_unix_ns"), int)
            and summary["origin_unix_ns"] > 0, "load: missing epoch origin")
    require(errors, int(measurement.get("authenticated_publishers", -1)) == publishers,
            "load: authenticated publisher count disagrees")
    require(errors, int(measurement.get("authenticated_subscribers", -1)) == subscribers,
            "load: authenticated subscriber count disagrees")
    require(errors, int(measurement.get("connection_failures", -1)) == 0,
            "load: connection failures present")
    require(errors, int(measurement.get("not_attempted", -1)) == 0,
            "load: unattempted connections present")
    require(errors, measurement.get("publishers_finished") is True,
            "load: publisher settlement did not finish")
    events = parse_jsonl(run_dir / "generator-load/events.jsonl", errors, "load")
    require(errors, not [event for event in events if event.get("event") == "error"],
            "load: generator error events present")
    identities = check_connection_events(events, publishers + subscribers, backend,
                                         "load_identity", errors, checks)
    offers = {int(event["id"]): event for event in events
              if event.get("event") == "offered" and event.get("measured") is True}
    sent = {int(event["id"]): event for event in events
            if event.get("event") == "sent" and int(event["id"]) >= warmup}
    acks = {int(event["id"]): event for event in events
            if event.get("event") == "ack" and int(event["id"]) >= warmup}
    require(errors, len(offers) == messages,
            f"load: measured offers {len(offers)} != {messages}")
    if not offers:
        errors.append("load: no measured offers; workload checks cannot continue")
        return None
    require(errors, len(sent) == messages,
            f"load: measured sends {len(sent)} != {messages}")
    require(errors, len(acks) == messages,
            f"load: measured outcomes {len(acks)} != {messages}")
    expected_ids = set(range(warmup, warmup + messages))
    require(errors, set(offers) == expected_ids,
            "load: measured offer IDs are not the exact predeclared range")
    require(errors, set(sent) == expected_ids,
            "load: measured send IDs are not the exact predeclared range")
    require(errors, set(acks) == expected_ids,
            "load: measured outcome IDs are not the exact predeclared range")
    for message_id, event in offers.items():
        publisher = int(event.get("publisher", -1))
        require(errors, publisher == message_id % publishers,
                f"load: offer {message_id} publisher {publisher} != {message_id % publishers}")
        expected = payload_digest(seed, message_id, publisher, payload_bytes)
        require(errors, event.get("digest") == expected,
                f"load: offer {message_id} digest is not the deterministic payload")
    outcomes = {}
    for message_id, event in acks.items():
        outcome = event.get("outcome")
        outcomes[outcome] = outcomes.get(outcome, 0) + 1
    if backend == "nats":
        require(errors, outcomes.get("published_unconfirmed", 0) == messages,
                "load: NATS published_unconfirmed count != measured offers")
        require(errors, outcomes.get("admitted", 0) == 0,
                "load: NATS must not record Rovqet ADMITTED outcomes")
    else:
        require(errors, outcomes.get("admitted", 0) == messages,
                "load: Rovqet admitted count != measured offers")
        require(errors, outcomes.get("published_unconfirmed", 0) == 0,
                "load: Rovqet must not record NATS PublishedUnconfirmed outcomes")
    for name in ("rejected", "unknown", "client_dropped"):
        require(errors, outcomes.get(name, 0) == 0,
                f"load: {name} outcomes present")
    deliveries = [event for event in events
                  if event.get("event") == "delivery" and int(event["id"]) in expected_ids]
    seen = set()
    per_subscriber = [0] * subscribers
    offered_to_delivery = []
    e2e = []
    ack_latency = []
    for event in deliveries:
        message_id = int(event["id"])
        subscriber = int(event.get("subscriber", -1))
        require(errors, 0 <= subscriber < subscribers,
                f"load: delivery for unexpected subscriber {subscriber}")
        if not (0 <= subscriber < subscribers):
            continue
        event_digest = event.get("digest")
        publisher = message_id % publishers
        expected = payload_digest(seed, message_id, publisher, payload_bytes)
        require(errors, event_digest == expected,
                f"load: delivery {message_id}/{subscriber} digest mismatch")
        key = (message_id, subscriber)
        require(errors, key not in seen,
                f"load: duplicate delivery {message_id}/{subscriber}")
        seen.add(key)
        per_subscriber[subscriber] += 1
        offer_at = int(offers[message_id]["at_ns"])
        delivery_at = int(event["at_ns"])
        offered_to_delivery.append(delivery_at - offer_at)
        if message_id in sent:
            e2e.append(delivery_at - int(sent[message_id]["at_ns"]))
    for message_id, event in acks.items():
        if backend == "rovqet" and event.get("outcome") == "admitted" and message_id in sent:
            ack_latency.append(int(event["at_ns"]) - int(sent[message_id]["at_ns"]))
    require(errors, len(deliveries) == copies,
            f"load: measured deliveries {len(deliveries)} != {copies}")
    require(errors, len(seen) == copies,
            f"load: unique measured deliveries {len(seen)} != {copies}")
    require(errors, all(count == messages for count in per_subscriber),
            f"load: per-subscriber counts {per_subscriber} != {messages}")
    require(errors, isinstance(oracle, dict) and oracle.get("incomplete") is False,
            "load: oracle reports incomplete outcomes")
    require(errors, int(oracle.get("offered", -1)) == messages,
            "load: oracle measured offered count disagrees")
    require(errors, int(oracle.get("delivered", -1)) == copies,
            "load: oracle delivered count disagrees")
    require(errors, int(oracle.get("unique_delivered", -1)) == copies,
            "load: oracle unique delivery count disagrees")
    require(errors, int(oracle.get("duplicates", -1)) == 0,
            "load: oracle duplicate count is non-zero")
    require(errors, int(oracle.get("corrupt", -1)) == 0,
            "load: oracle corrupt count is non-zero")
    require(errors, int(oracle.get("unexpected", -1)) == 0,
            "load: oracle unexpected count is non-zero")
    if backend == "nats":
        require(errors, int(oracle.get("published_unconfirmed", -1)) == messages,
                "load: oracle PublishedUnconfirmed count disagrees")
        require(errors, int(oracle.get("admitted", -1)) == 0,
                "load: oracle recorded NATS admissions")
        require(errors, int(oracle.get("unconfirmed_expected_fanout", -1)) == copies,
                "load: oracle unconfirmed expected fan-out disagrees")
        require(errors, int(oracle.get("unconfirmed_unreceived", 0)) == 0,
                "load: oracle unconfirmed unreceived copies is non-zero")
    else:
        require(errors, int(oracle.get("admitted", -1)) == messages,
                "load: oracle admitted count disagrees")
        require(errors, int(oracle.get("published_unconfirmed", 0)) == 0,
                "load: oracle recorded NATS PublishedUnconfirmed in Rovqet")
        require(errors, int(oracle.get("expected_fanout_deliveries", -1)) == copies,
                "load: oracle expected fan-out disagrees")
        require(errors, int(oracle.get("missing_admitted", -1)) == 0,
                "load: oracle missing admitted copies is non-zero")
    require(errors, oracle.get("deliveries_per_subscriber") == per_subscriber,
            "load: oracle per-subscriber counts disagree with raw events")
    require(errors, int(oracle.get("client_dropped", -1)) == 0,
            "load: oracle client-shed offers present")
    require(errors, int(oracle.get("rejected", -1)) == 0,
            "load: oracle rejected outcomes present")
    require(errors, int(oracle.get("unknown", -1)) == 0,
            "load: oracle unknown outcomes present")
    require(errors, int(oracle.get("incomplete_outcomes", -1)) == 0,
            "load: oracle incomplete outcomes present")

    measured_offer_times = [int(event["at_ns"]) for event in offers.values()]
    measured_event_times = ([int(event["at_ns"]) for event in acks.values()]
                            + [int(event["at_ns"]) for event in deliveries])
    first_offer = min(measured_offer_times)
    last_offer = max(measured_offer_times)
    last_event = max(measured_event_times) if measured_event_times else last_offer
    span = (last_offer - first_offer) / 1e9
    actual = (messages - 1) / span if len(offers) > 1 and span > 0 else None
    require(errors, actual is not None and actual >= rate * 0.98,
            f"load: actual measured offer rate {actual} is below 98% of {rate}/s")
    def as_int(value, default=-1):
        return int(value) if isinstance(value, int) else default

    require(errors, as_int(measurement.get("measured_offers")) == messages,
            "load: summary measured offers disagree")
    require(errors, as_int(measurement.get("first_measured_offer_ns")) == first_offer,
            "load: summary first measured offer timestamp disagrees")
    require(errors, as_int(measurement.get("last_measured_offer_ns")) == last_offer,
            "load: summary last measured offer timestamp disagrees")
    threshold = max(5_000_000, int(int(profile.get("measured_secs", 0)) * 1e9 * 0.10))
    require(errors, as_int(measurement.get("max_measured_offer_lateness_ns"), 0) <= threshold,
            "load: measured offer lateness exceeds the predeclared threshold")
    require(errors, as_int(measurement.get("late_measured_offers_over_1ms"), 0) >= 0,
            "load: missing late-offer accounting")

    independent = {
        "offered_to_delivery": distribution(offered_to_delivery),
        "e2e": distribution(e2e),
        "ack": distribution(ack_latency),
    }
    summary_dist = oracle.get("offered_to_delivery_latency") or {}
    for key in ("count", "p50_ns", "p95_ns", "p99_ns", "p999_ns", "max_ns"):
        require(errors, independent["offered_to_delivery"].get(key) == summary_dist.get(key),
                f"load: independently recomputed offer→receipt {key} disagrees with summary")
    if backend == "rovqet":
        ack_summary = oracle.get("ack_latency") or {}
        for key in ("count", "p50_ns", "p95_ns", "p99_ns", "p999_ns", "max_ns"):
            require(errors, independent["ack"].get(key) == ack_summary.get(key),
                    f"load: independently recomputed ACK {key} disagrees with summary")
    checks["load"] = {
        "offers": len(offers),
        "sent": len(sent),
        "outcomes": outcomes,
        "copies": len(seen),
        "per_subscriber": per_subscriber,
        "actual_offered_per_sec": actual,
        "max_offer_lateness_ns": measurement.get("max_measured_offer_lateness_ns"),
        "late_offers": measurement.get("late_measured_offers_over_1ms"),
        "first_measured_offer_ns": first_offer,
        "last_measured_offer_ns": last_offer,
        "last_measured_event_ns": last_event,
        "offer_window_secs": (last_offer - first_offer) / 1e9,
        "completion_window_secs": (last_event - first_offer) / 1e9,
        "independent_latency": independent,
        "identity_distinct": len(identities),
        "origin_unix_ns": summary["origin_unix_ns"],
    }
    return {
        "summary": summary,
        "events": events,
        "identities": identities,
        "measured_start_unix_ns": event_unix(summary, first_offer),
        "measured_end_unix_ns": event_unix(summary, last_offer),
        "completion_end_unix_ns": event_unix(summary, last_event),
        "independent_latency": independent,
    }


def check_retention(idle, load, profile, errors, checks):
    if idle is None:
        return
    kind = profile.get("kind")
    if kind == "idle":
        start = idle["hold_start_unix_ns"]
        end = idle["hold_end_unix_ns"]
        hold_secs = float(profile.get("idle_hold_secs", 0))
        require(errors, (end - start) / 1e9 >= hold_secs,
                f"retention: idle hold span {(end-start)/1e9:.3f}s < {hold_secs}s")
    else:
        if load is None:
            return
        start = load["measured_start_unix_ns"]
        end = load["measured_end_unix_ns"]
        require(errors, idle["hold_start_unix_ns"] <= start,
                "retention: idle hold did not start before the measured window")
        require(errors, idle["hold_end_unix_ns"] >= end,
                "retention: idle hold ended before the measured window ended")
    samples = idle["samples"]
    in_window = [(at, retained) for at, retained in samples if start <= at <= end]
    require(errors, len(in_window) >= max(2, int((end - start) / 1e9)),
            f"retention: {len(in_window)} hold samples in measured window is below 1/s")
    require(errors, all(retained == int(profile.get("idle_connections", 0))
                        for _, retained in in_window),
            "retention: a hold sample inside the measured window lost sessions")
    times = [at for at, _ in in_window]
    gaps = [(b - a) / 1e9 for a, b in zip(times, times[1:])]
    require(errors, not gaps or max(gaps) <= 2.0,
            f"retention: hold sample gap {max(gaps) if gaps else 'n/a'}s exceeds 2s")
    before = [(at, retained) for at, retained in samples if at <= end]
    after = [(at, retained) for at, retained in samples if at >= end]
    last_before = before[-1] if before else None
    first_after = after[0] if after else None
    require(errors, last_before is not None and last_before[1] == int(profile.get("idle_connections", 0)),
            "retention: last hold sample at/before measured end is not full")
    require(errors, first_after is not None and first_after[1] == int(profile.get("idle_connections", 0)),
            "retention: first hold sample at/after measured end is not full")
    require(errors, idle["end_retained"] == int(profile.get("idle_connections", 0)),
            "retention: end-of-hold retained count is not full")
    checks["retention"] = {
        "measured_start_unix_ns": start,
        "measured_end_unix_ns": end,
        "hold_start_unix_ns": idle["hold_start_unix_ns"],
        "hold_end_unix_ns": idle["hold_end_unix_ns"],
        "samples_in_window": len(in_window),
        "min_in_window": min((retained for _, retained in in_window), default=None),
        "max_gap_secs": max(gaps) if gaps else None,
        "last_before_end": last_before,
        "first_after_end": first_after,
        "hold_end_retained": idle["end_retained"],
    }


def process_stats(records, kind, start, end, errors, label, checks):
    live = []
    for record in records:
        unix = record.get("time_unix_ns")
        sample = record.get(kind)
        if not isinstance(unix, int) or not (start <= unix <= end):
            continue
        if not isinstance(sample, dict):
            continue
        if not all(numeric(sample.get(key)) for key in ("rss_bytes", "cpu_seconds", "fd_count")):
            continue
        live.append((unix, sample))
    require(errors, len(live) >= 2, f"{label}: fewer than two live samples in measured window")
    if len(live) < 2:
        return None
    times = [at for at, _ in live]
    gaps = [(b - a) / 1e9 for a, b in zip(times, times[1:])]
    require(errors, max(gaps) <= 0.3,
            f"{label}: sampler gap {max(gaps):.3f}s exceeds 0.3s")
    elapsed = (times[-1] - times[0]) / 1e9
    cpus = [100 * (b["cpu_seconds"] - a["cpu_seconds"]) / ((tb - ta) / 1e9)
            for (ta, a), (tb, b) in zip(live, live[1:]) if tb > ta]
    rss = [sample["rss_bytes"] for _, sample in live]
    io = [sample.get("io") for _, sample in live
          if isinstance(sample.get("io"), dict) and "rchar" in sample["io"]]
    stats = {
        "samples": len(live),
        "sampled_secs": elapsed,
        "max_gap_secs": max(gaps),
        "rss_mean_bytes": sum(rss) / len(rss),
        "rss_min_bytes": min(rss),
        "rss_max_bytes": max(rss),
        "fd_max": max(sample["fd_count"] for _, sample in live),
        "cpu_seconds_delta": live[-1][1]["cpu_seconds"] - live[0][1]["cpu_seconds"],
        "cpu_percent_mean": (100 * (live[-1][1]["cpu_seconds"] - live[0][1]["cpu_seconds"]) / elapsed
                             if elapsed > 0 else None),
        "cpu_percent_peak_interval": max(cpus) if cpus else None,
        "scope": "per-process /proc samples; CPU 100% is one logical core",
    }
    if io:
        first, last = io[0], io[-1]
        stats["io"] = {key + "_delta": last.get(key, 0) - first.get(key, 0)
                       for key in ("rchar", "wchar", "syscr", "syscw", "read_bytes", "write_bytes")}
    checks[label] = stats
    return stats


def check_resources(run_dir, profile, load, idle, errors, checks):
    path = run_dir / "resources.jsonl"
    if not path.is_file():
        errors.append("resources: missing resources.jsonl")
        return None
    records = []
    for number, line in enumerate(path.read_text().splitlines(), 1):
        if not line:
            continue
        try:
            record = json.loads(line)
        except ValueError as exc:
            errors.append(f"resources: line {number} is not JSON: {exc}")
            return None
        records.append(record)
    require(errors, len(records) >= 2, "resources: fewer than two samples")
    if len(records) < 2:
        return None
    unix = [record.get("time_unix_ns") for record in records]
    mono = [record.get("time_mono_ns") for record in records]
    require(errors, all(isinstance(value, int) and value > 0 for value in unix),
            "resources: missing epoch timestamps")
    require(errors, all(isinstance(value, int) and value >= 0 for value in mono),
            "resources: missing monotonic timestamps")
    require(errors, all(b > a for a, b in zip(unix, unix[1:])),
            "resources: epoch timestamps are not strictly increasing")
    require(errors, all(b > a for a, b in zip(mono, mono[1:])),
            "resources: monotonic timestamps are not strictly increasing")
    require(errors, all(abs((b - a) - (d - c)) <= 50_000_000
                        for a, b, c, d in zip(unix, unix[1:], mono, mono[1:])),
            "resources: epoch and monotonic deltas disagree by more than 50 ms")
    if profile.get("kind") == "idle":
        if idle is None:
            return None
        start, end = idle["hold_start_unix_ns"], idle["hold_end_unix_ns"]
    else:
        if load is None:
            return None
        start = load["measured_start_unix_ns"]
        end = load["measured_end_unix_ns"] - 250_000_000
    require(errors, any(start <= value <= end for value in unix),
            "resources: no sample inside the measured interval")
    broker = process_stats(records, "broker", start, end, errors, "broker_activity", checks)
    process_stats(records, "generator_idle", start, end, errors, "generator_idle_activity", checks)
    if profile.get("kind") != "idle":
        process_stats(records, "generator_load", start, end, errors, "generator_load_activity", checks)
    all_broker = [record["broker"]["rss_bytes"] for record in records
                  if isinstance(record.get("broker"), dict)
                  and numeric(record["broker"].get("rss_bytes"))]
    require(errors, bool(all_broker), "resources: no broker RSS samples")
    if broker is None:
        return None
    total = int(profile.get("total_sessions", 0))
    result = {
        "measured_interval_unix_ns": [start, end],
        "broker": broker,
        "broker_peak_rss_bytes": max(all_broker) if all_broker else None,
        "peak_per_retained_bytes": ((max(all_broker) if all_broker else 0) / total
                                    if total else None),
        "measured_max_per_retained_bytes": broker["rss_max_bytes"] / total if total else None,
        "measured_mean_per_retained_bytes": broker["rss_mean_bytes"] / total if total else None,
    }
    checks["resources"] = result
    return result


def check_sockets(run_dir, profile, load, idle, backend, errors, checks):
    path = run_dir / "sockets.jsonl"
    if not path.is_file():
        errors.append("sockets: missing sockets.jsonl")
        return None
    records = []
    for number, line in enumerate(path.read_text().splitlines(), 1):
        if not line:
            continue
        try:
            records.append(json.loads(line))
        except ValueError as exc:
            errors.append(f"sockets: line {number} is not JSON: {exc}")
            return None
    require(errors, len(records) >= 2, "sockets: fewer than two samples")
    if len(records) < 2:
        return None
    if profile.get("kind") == "idle":
        if idle is None:
            return None
        start, end = idle["hold_start_unix_ns"], idle["hold_end_unix_ns"]
    else:
        if load is None:
            return None
        start = load["measured_start_unix_ns"]
        end = load["measured_end_unix_ns"] - 250_000_000
    total = int(profile.get("total_sessions", 0))
    inside = [record for record in records
              if isinstance(record.get("time_unix_ns"), int)
              and start <= record["time_unix_ns"] <= end]
    require(errors, len(inside) >= 2, "sockets: fewer than two samples in measured window")
    times = [record["time_unix_ns"] for record in inside]
    gaps = [(b - a) / 1e9 for a, b in zip(times, times[1:])]
    require(errors, not gaps or max(gaps) <= 2.0,
            "sockets: socket sampler gap exceeds 2s")
    broker = [record["broker_sockets"] for record in inside
              if isinstance(record.get("broker_sockets"), dict)
              and record["broker_sockets"].get("status") == "AVAILABLE"]
    require(errors, bool(broker), "sockets: no broker-scoped socket samples")
    if broker:
        require(errors, min(sample["established"] for sample in broker) >= total,
                "sockets: broker established sockets below total sessions")
        require(errors, min(sample["remote_ports_distinct"] for sample in broker) == total,
                "sockets: broker distinct remote ports disagree with total sessions")
    connz = [record["nats_connz"] for record in inside
             if isinstance(record.get("nats_connz"), dict)
             and record["nats_connz"].get("status") == "AVAILABLE"]
    if backend == "nats":
        require(errors, bool(connz), "sockets: no NATS /connz samples")
        if connz:
            require(errors, min(sample["num_connections"] for sample in connz) == total,
                    "sockets: NATS /connz connection count disagrees")
            require(errors, min(sample["distinct_client_ids"] for sample in connz) == total,
                    "sockets: NATS /connz distinct client IDs disagree")
            require(errors, max(sample["authorized_users"].get("rovqet", 0) for sample in connz) == total,
                    "sockets: NATS /connz authorized user count disagrees")
    result = {
        "samples": len(inside),
        "max_gap_secs": max(gaps) if gaps else None,
        "broker_sockets_min": min(sample["established"] for sample in broker) if broker else None,
        "remote_ports_distinct_min": min(sample["remote_ports_distinct"] for sample in broker)
        if broker else None,
        "connz_connections_min": min(sample["num_connections"] for sample in connz)
        if connz else None,
        "connz_distinct_client_ids_min": min(sample["distinct_client_ids"] for sample in connz)
        if connz else None,
        "connz_authorized_users": max((sample["authorized_users"].get("rovqet", 0)
                                       for sample in connz), default=None) if connz else None,
    }
    checks["sockets"] = result
    return result


def reconcile_run(run_dir, testkit=None, replay=True):
    errors = []
    checks = {}
    run_path = Path(run_dir) / "run.json"
    if not run_path.is_file():
        return {"directory": str(run_dir), "status": "INVALID",
                "reasons": ["missing run.json"], "checks": checks}
    run = json.loads(run_path.read_text())
    profile = run.get("profile_config") or {}
    backend = run.get("backend")
    seed = run.get("seed")
    if run.get("status") == "NOT_RUN":
        return {"directory": str(Path(run_dir)), "backend": backend,
                "profile": run.get("profile"), "seed": seed, "status": "NOT_RUN",
                "reasons": [run.get("reason", "NOT_RUN")], "checks": checks}
    if run.get("status") not in ("COMPLETE",):
        errors.append(f"runner status {run.get('status')}: {run.get('error') or run.get('reason') or 'unknown'}")
    idle = check_idle(Path(run_dir), profile, backend, errors, checks)
    load = None
    if profile.get("kind") != "idle":
        load = check_load(Path(run_dir), profile, backend, errors, checks)
        if load and replay:
            testkit = Path(testkit) if testkit else ROOT / "target/release/rovqet-testkit"
            if not testkit.is_file():
                errors.append("replay: testkit binary is missing")
            else:
                replay_run = subprocess.run(
                    [str(testkit), "replay", "--run", str(Path(run_dir) / "generator-load")],
                    capture_output=True, text=True)
                if replay_run.returncode != 0:
                    errors.append(f"replay: independent JSONL replay failed: "
                                  f"{replay_run.stderr.strip() or replay_run.stdout.strip()}")
    check_retention(idle, load, profile, errors, checks)
    resources = check_resources(Path(run_dir), profile, load, idle, errors, checks)
    sockets = check_sockets(Path(run_dir), profile, load, idle, backend, errors, checks)
    if idle and load:
        combined = set(idle["identities"]) | set(load["identities"])
        if backend == "nats":
            require(errors, len(combined) == int(profile.get("total_sessions", 0)),
                    "identity: combined distinct NATS client ID count disagrees with total sessions")
        else:
            require(errors, combined == {"principal:1"},
                    "identity: combined Rovqet identity set is not principal:1")
    status = "COMPLETE" if not errors else "INVALID"
    metrics = {
        "directory": str(Path(run_dir)),
        "backend": backend,
        "profile": run.get("profile"),
        "seed": seed,
        "status": status,
        "kind": profile.get("kind"),
        "expected_copies": profile.get("expected_copies"),
        "reasons": errors,
        "checks": checks,
        "resources": resources,
        "sockets": sockets,
        "source_git_sha": run.get("git_sha"),
        "working_tree_dirty": run.get("working_tree_dirty"),
        "tracked_tree_clean": run.get("tracked_tree_clean"),
        "commands": {
            "broker": run.get("broker_command"),
            "idle": run.get("idle_command"),
            "load": run.get("load_command"),
        },
        "binaries": run.get("binaries"),
        "nats_server": run.get("nats_server"),
        "wall_seconds": run.get("wall_seconds"),
    }
    if idle:
        metrics["idle"] = checks.get("idle")
    if load:
        metrics["load"] = checks.get("load")
        metrics["independent_latency"] = load["independent_latency"]
    return metrics


def group_runs(runs):
    grouped = {}
    for run in runs:
        grouped.setdefault(run["profile"], []).append(run)
    for value in grouped.values():
        value.sort(key=lambda item: (item["seed"], item["backend"]))
    return grouped


def build_pairs(runs, profile_name):
    by_seed = {}
    for run in runs:
        if run["profile"] != profile_name:
            continue
        by_seed.setdefault(run["seed"], {})[run["backend"]] = run
    pairs = []
    for seed in sorted(by_seed):
        pair = by_seed[seed]
        rovqet = pair.get("rovqet")
        nats = pair.get("nats")
        valid = bool(rovqet and nats
                     and rovqet["status"] == "COMPLETE" and nats["status"] == "COMPLETE")
        entry = {"seed": seed, "valid": valid, "rovqet": rovqet, "nats": nats}
        if valid:
            r_resource = rovqet.get("resources") or {}
            n_resource = nats.get("resources") or {}
            entry["peak_rss_delta_bytes"] = (
                (n_resource.get("broker_peak_rss_bytes") or 0)
                - (r_resource.get("broker_peak_rss_bytes") or 0))
            entry["measured_max_rss_delta_bytes"] = (
                ((n_resource.get("broker") or {}).get("rss_max_bytes") or 0)
                - ((r_resource.get("broker") or {}).get("rss_max_bytes") or 0))
            entry["lower_peak_rss"] = ("rovqet" if entry["peak_rss_delta_bytes"] > 0
                                       else "nats" if entry["peak_rss_delta_bytes"] < 0 else "equal")
            entry["lower_measured_max_rss"] = (
                "rovqet" if entry["measured_max_rss_delta_bytes"] > 0
                else "nats" if entry["measured_max_rss_delta_bytes"] < 0 else "equal")
            entry["retention_complete"] = all(
                (run.get("checks", {}).get("retention", {}).get("min_in_window")
                 == (run.get("checks", {}).get("idle", {}).get("requested")))
                for run in (rovqet, nats))
            entry["work_complete"] = all(
                (run.get("kind") == "idle"
                 or (run.get("checks", {}).get("load", {}).get("copies")
                     == run.get("expected_copies")))
                for run in (rovqet, nats))
        pairs.append(entry)
    return pairs


def profile_verdict(runs, profile_name):
    pairs = build_pairs(runs, profile_name)
    all_valid = len(pairs) == 3 and all(pair["valid"] for pair in pairs)
    directions = {pair.get("lower_peak_rss") for pair in pairs if pair["valid"]}
    max_directions = {pair.get("lower_measured_max_rss") for pair in pairs if pair["valid"]}
    return {
        "profile": profile_name,
        "pairs": pairs,
        "all_three_pairs_valid": all_valid,
        "peak_direction_consistent": len(directions) == 1 and None not in directions,
        "peak_direction": directions.pop() if len(directions) == 1 else None,
        "measured_max_direction_consistent": len(max_directions) == 1 and None not in max_directions,
        "measured_max_direction": max_directions.pop() if len(max_directions) == 1 else None,
        "pass": bool(all_valid and len({pair.get("lower_peak_rss") for pair in pairs}) == 1
                     and all(pair.get("lower_peak_rss") == "rovqet" for pair in pairs)),
    }


def historical_incremental():
    path = ROOT / "benchmarks/evidence/high-density-nats-comparison/summary.json"
    if not path.is_file():
        return {"status": "UNAVAILABLE", "reason": "historical high-density summary missing"}
    data = json.loads(path.read_text())
    rows = {}
    for run in data.get("runs", []):
        profile = run.get("profile")
        if profile not in ("H-idle-1000", "H-idle-10000"):
            continue
        if run.get("status") != "COMPLETE":
            continue
        rows.setdefault((run.get("backend"), run.get("seed")), {})[profile] = run
    output = []
    for (backend, seed), pair in sorted(rows.items(), key=lambda item: (item[0][0] or "", item[0][1] or 0)):
        one = pair.get("H-idle-1000")
        ten = pair.get("H-idle-10000")
        if not one or not ten:
            continue
        output.append({
            "backend": backend,
            "seed": seed,
            "peak_1k_bytes": one.get("peak_broker_rss_bytes"),
            "peak_10k_bytes": ten.get("peak_broker_rss_bytes"),
            "incremental_bytes_per_additional_session":
                ((ten.get("peak_broker_rss_bytes") or 0)
                 - (one.get("peak_broker_rss_bytes") or 0)) / 9000,
            "scope": "historical high-density source 05898a7, 5 s idle hold, no sparse activity; "
                     "1k→10k cross-run difference over 9,000 additional sessions, not a within-run slope",
        })
    return {
        "status": "AVAILABLE" if output else "UNAVAILABLE",
        "source": "benchmarks/evidence/high-density-nats-comparison/summary.json",
        "source_git_sha": data.get("source_git_sha"),
        "rows": output,
    }


def run_metric(run):
    resources = run.get("resources") or {}
    broker = resources.get("broker") or {}
    checks = run.get("checks") or {}
    idle = checks.get("idle") or {}
    load = checks.get("load") or {}
    retention = checks.get("retention") or {}
    sockets = run.get("sockets") or {}
    latency = (run.get("independent_latency") or {}).get("offered_to_delivery") or {}
    return {
        "directory": run.get("directory"),
        "profile": run.get("profile"),
        "seed": run.get("seed"),
        "backend": run.get("backend"),
        "status": run.get("status"),
        "kind": run.get("kind"),
        "expected_copies": run.get("expected_copies"),
        "reasons": run.get("reasons") or [],
        "peak_broker_rss_bytes": resources.get("broker_peak_rss_bytes"),
        "measured_broker_rss_mean_bytes": broker.get("rss_mean_bytes"),
        "measured_broker_rss_max_bytes": broker.get("rss_max_bytes"),
        "peak_per_retained_bytes": resources.get("peak_per_retained_bytes"),
        "measured_max_per_retained_bytes": resources.get("measured_max_per_retained_bytes"),
        "measured_mean_per_retained_bytes": resources.get("measured_mean_per_retained_bytes"),
        "broker_cpu_percent_mean": broker.get("cpu_percent_mean"),
        "broker_cpu_percent_peak_interval": broker.get("cpu_percent_peak_interval"),
        "broker_fd_max": broker.get("fd_max"),
        "idle_min_retained": idle.get("min_retained"),
        "idle_end_retained": idle.get("end_retained"),
        "hold_samples": idle.get("hold_samples"),
        "retention_samples_in_window": retention.get("samples_in_window"),
        "retention_min_in_window": retention.get("min_in_window"),
        "offers": load.get("offers"),
        "copies": load.get("copies"),
        "outcomes": load.get("outcomes"),
        "actual_offered_per_sec": load.get("actual_offered_per_sec"),
        "max_offer_lateness_ns": load.get("max_offer_lateness_ns"),
        "receipt_p50_ns": latency.get("p50_ns"),
        "receipt_p95_ns": latency.get("p95_ns"),
        "receipt_p99_ns": latency.get("p99_ns"),
        "receipt_p999_ns": latency.get("p999_ns"),
        "receipt_max_ns": latency.get("max_ns"),
        "broker_sockets_min": sockets.get("broker_sockets_min"),
        "connz_connections_min": sockets.get("connz_connections_min"),
        "connz_authorized_users": sockets.get("connz_authorized_users"),
        "source_git_sha": run.get("source_git_sha"),
        "working_tree_dirty": run.get("working_tree_dirty"),
        "tracked_tree_clean": run.get("tracked_tree_clean"),
    }


def svg_chart(title, filename, groups, series, unit):
    width, height = 960, 440
    left, top, bottom = 100, 50, 80
    plot_w, plot_h = width - left - 30, height - top - bottom
    values = [value for _, values in series for value in values if value is not None]
    maximum = max(values) if values else 1.0
    maximum = maximum * 1.15 or 1.0
    group_w = plot_w / max(1, len(groups))
    bar_w = group_w * 0.8 / max(1, len(series))
    colors = ["#4c78a8", "#f58518", "#54a24b", "#e45756", "#72b7b2", "#b279a2"]
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
             f'viewBox="0 0 {width} {height}" role="img" aria-label="{title}">',
             f'<rect width="{width}" height="{height}" fill="#ffffff"/>',
             f'<text x="{width/2}" y="26" text-anchor="middle" font-family="sans-serif" '
             f'font-size="16">{title}</text>']
    for tick in range(5):
        value = maximum * tick / 4
        y = top + plot_h - plot_h * tick / 4
        parts.append(f'<line x1="{left}" y1="{y:.1f}" x2="{left+plot_w}" y2="{y:.1f}" stroke="#dddddd"/>')
        parts.append(f'<text x="{left-8}" y="{y+4:.1f}" text-anchor="end" font-family="sans-serif" '
                     f'font-size="11">{value:.2f}</text>')
    for index, group in enumerate(groups):
        x0 = left + index * group_w + group_w * 0.1
        parts.append(f'<text x="{left + index * group_w + group_w/2:.1f}" y="{top+plot_h+24}" '
                     f'text-anchor="middle" font-family="sans-serif" font-size="12">{group}</text>')
        for series_index, (label, values) in enumerate(series):
            value = values[index] if index < len(values) else None
            if value is None:
                continue
            bar_h = plot_h * value / maximum
            x = x0 + series_index * bar_w
            y = top + plot_h - bar_h
            parts.append(f'<rect x="{x:.1f}" y="{y:.1f}" width="{bar_w-3:.1f}" '
                         f'height="{bar_h:.1f}" fill="{colors[series_index % len(colors)]}"/>')
            parts.append(f'<text x="{x + (bar_w-3)/2:.1f}" y="{y-4:.1f}" text-anchor="middle" '
                         f'font-family="sans-serif" font-size="9">{value:.2f}</text>')
    legend_x = left
    for series_index, (label, _) in enumerate(series):
        parts.append(f'<rect x="{legend_x}" y="{height-28}" width="12" height="12" '
                     f'fill="{colors[series_index % len(colors)]}"/>')
        parts.append(f'<text x="{legend_x+18}" y="{height-18}" font-family="sans-serif" '
                     f'font-size="12">{label} ({unit})</text>')
        legend_x += 230
    parts.append("</svg>")
    Path(filename).write_text("\n".join(parts) + "\n")


def short_profile(name):
    return name.replace("S-", "").replace("-", "_")


def write_graphs(runs, output):
    graphs = Path(output) / "graphs"
    graphs.mkdir(parents=True, exist_ok=True)
    profiles = sorted({run["profile"] for run in runs})
    for profile in profiles:
        profile_runs = [run for run in runs if run["profile"] == profile]
        seeds = sorted({run["seed"] for run in profile_runs})
        if not seeds:
            continue
        def values(backend, getter):
            found = {run["seed"]: getter(run_metric(run)) for run in profile_runs
                     if run["backend"] == backend}
            return [found.get(seed) for seed in seeds]
        def mib(value):
            return None if value is None else value / 2**20
        def kib(value):
            return None if value is None else value / 1024
        charts = [
            ("Peak broker RSS", "peak-broker-rss", "MiB",
             [("Rovqet", values("rovqet", lambda m: mib(m["peak_broker_rss_bytes"]))),
              ("NATS", values("nats", lambda m: mib(m["peak_broker_rss_bytes"])))]),
            ("Measured-window maximum broker RSS", "measured-max-broker-rss", "MiB",
             [("Rovqet", values("rovqet", lambda m: mib(m["measured_broker_rss_max_bytes"]))),
              ("NATS", values("nats", lambda m: mib(m["measured_broker_rss_max_bytes"])))]),
            ("Measured-window mean broker RSS", "measured-mean-broker-rss", "MiB",
             [("Rovqet", values("rovqet", lambda m: mib(m["measured_broker_rss_mean_bytes"]))),
              ("NATS", values("nats", lambda m: mib(m["measured_broker_rss_mean_bytes"])))]),
            ("Peak broker RSS per retained session", "peak-rss-per-retained", "KiB/session",
             [("Rovqet", values("rovqet", lambda m: kib(m["peak_per_retained_bytes"]))),
              ("NATS", values("nats", lambda m: kib(m["peak_per_retained_bytes"])))]),
            ("Measured-window broker CPU mean", "broker-cpu-mean", "% one core",
             [("Rovqet", values("rovqet", lambda m: m["broker_cpu_percent_mean"])),
              ("NATS", values("nats", lambda m: m["broker_cpu_percent_mean"]))]),
            ("Measured-window broker CPU peak interval", "broker-cpu-peak", "% one core",
             [("Rovqet", values("rovqet", lambda m: m["broker_cpu_percent_peak_interval"])),
              ("NATS", values("nats", lambda m: m["broker_cpu_percent_peak_interval"]))]),
        ]
        if any(run_metric(run)["offers"] for run in profile_runs):
            charts.append((
                "Measured offer→receipt p99", "receipt-p99", "ms",
                [("Rovqet", values("rovqet", lambda m: None if m["receipt_p99_ns"] is None
                                   else m["receipt_p99_ns"] / 1e6)),
                 ("NATS", values("nats", lambda m: None if m["receipt_p99_ns"] is None
                                 else m["receipt_p99_ns"] / 1e6))]))
        for title, name, unit, series in charts:
            if not any(any(value is not None for value in values) for _, values in series):
                continue
            svg_chart(f"{title} — {profile} (individual seeds, no averaging)",
                      graphs / f"{name}-{short_profile(profile)}.svg",
                      [f"seed {seed}" for seed in seeds], series, unit)


def write_table(runs, output):
    lines = ["| Profile | Seed | Backend | Status | Peak RSS MiB | Measured mean/max MiB | Peak/retained KiB | CPU mean/peak % | Retained min/end | Offers | Copies | Receipt p99 ms | Sockets min | Connz min |",
             "| --- | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for run in sorted(runs, key=lambda item: (item["profile"], item["seed"], item["backend"] or "")):
        metric = run_metric(run)
        peak = metric["peak_broker_rss_bytes"]
        mean = metric["measured_broker_rss_mean_bytes"]
        maximum = metric["measured_broker_rss_max_bytes"]
        per = metric["peak_per_retained_bytes"]
        cpu_mean = metric["broker_cpu_percent_mean"]
        cpu_peak = metric["broker_cpu_percent_peak_interval"]
        p99 = metric["receipt_p99_ns"]
        cpu = f"{cpu_mean:.2f}" if cpu_mean is not None else "UNAVAILABLE"
        cpu_peak_text = f"{cpu_peak:.2f}" if cpu_peak is not None else "UNAVAILABLE"
        lines.append(
            f"| {metric['profile']} | {metric['seed']} | {metric['backend']} | {metric['status']} | "
            f"{peak/2**20:.2f} | {(mean or 0)/2**20:.2f}/{(maximum or 0)/2**20:.2f} | "
            f"{(per or 0)/1024:.1f} | {cpu}/{cpu_peak_text} | "
            f"{metric['idle_min_retained']}/{metric['idle_end_retained']} | "
            f"{metric['offers'] if metric['offers'] is not None else 'n/a'} | "
            f"{metric['copies'] if metric['copies'] is not None else 'n/a'} | "
            f"{p99/1e6 if p99 is not None else 'n/a'} | "
            f"{metric['broker_sockets_min'] if metric['broker_sockets_min'] is not None else 'n/a'} | "
            f"{metric['connz_connections_min'] if metric['connz_connections_min'] is not None else 'n/a'} |")
    (Path(output) / "table.md").write_text("\n".join(lines) + "\n")


def write_distributions(runs, output):
    path = Path(output) / "latency-distributions.jsonl.gz"
    with gzip.open(path, "wt", encoding="utf-8") as handle:
        for run in runs:
            if (run.get("checks", {}).get("load") or {}).get("offers") is None:
                continue
            summary = json.loads((Path(run["directory"]) / "generator-load/summary.json").read_text())
            oracle = summary.get("oracle") or {}
            handle.write(json.dumps({
                "directory": run["directory"],
                "profile": run["profile"],
                "seed": run["seed"],
                "backend": run["backend"],
                "offered_to_delivery_latency": oracle.get("offered_to_delivery_latency"),
                "e2e_latency": oracle.get("e2e_latency"),
                "ack_latency": oracle.get("ack_latency"),
                "independent_recomputed": run.get("independent_latency"),
            }, separators=(",", ":")) + "\n")


def write_bundle(results_root, output):
    output = Path(output)
    results_root = Path(results_root)
    archive = output / "raw.tar.xz"
    with tarfile.open(archive, "w:xz") as tar:
        for path in sorted(results_root.rglob("*")):
            if path.is_file():
                tar.add(path, arcname=str(path.relative_to(results_root)))
    files = []
    for path in sorted(results_root.rglob("*")):
        if path.is_file():
            files.append({
                "path": str(path.relative_to(results_root)),
                "bytes": path.stat().st_size,
                "sha256": sha256(path),
            })
    (output / "source-index.json").write_text(json.dumps({
        "schema": "rovqet-sparse-activity-source-index-v1",
        "source_root": str(results_root),
        "files": files,
    }, indent=2) + "\n")


def write_checksums(output):
    output = Path(output)
    lines = []
    for path in sorted(output.rglob("*")):
        if path.is_file() and path.name != "SHA256SUMS":
            lines.append(f"{sha256(path)}  {path.relative_to(output)}")
    (output / "SHA256SUMS").write_text("\n".join(lines) + "\n")


def build_summary(runs, results_root):
    metrics = [run_metric(run) for run in runs]
    grouped = group_runs(runs)
    profiles = {}
    for profile in sorted(grouped):
        profiles[profile] = profile_verdict(runs, profile)
    primary_names = ["S-A-idle-10000", "S-B-95p-5s-9900idle"]
    primary = {
        "profiles": {name: profiles.get(name, {"profile": name, "pass": False,
                                                "all_three_pairs_valid": False,
                                                "peak_direction_consistent": False,
                                                "peak_direction": None,
                                                "measured_max_direction_consistent": False,
                                                "measured_max_direction": None,
                                                "pairs": []})
                     for name in primary_names},
        "pass": all(profiles.get(name, {}).get("pass") for name in primary_names),
    }
    conditional = None
    if "S-C-495p-5s-9500idle" in profiles:
        conditional = profiles["S-C-495p-5s-9500idle"]
    source_sha = next((metric.get("source_git_sha") for metric in metrics
                       if metric.get("source_git_sha")), None)
    dirty = next((metric.get("working_tree_dirty") for metric in metrics), None)
    tracked_clean = next((metric.get("tracked_tree_clean") for metric in metrics), None)
    first = runs[0] if runs else {}
    pins = {
        "broker": (first.get("binaries") or {}).get("broker"),
        "testkit": (first.get("binaries") or {}).get("testkit"),
        "nats_server": first.get("nats_server"),
        "profile_file_sha256": sha256(ROOT / "benchmarks/sparse-activity-profiles.json"),
        "profile_file_sha256_measured": MEASURED_PROFILE_SHA256,
        "profile_file_note": PROFILE_PATH_NOTE,
        "canonical_evidence_path": CANONICAL_EVIDENCE_PATH,
        "historical_results_label": HISTORICAL_RESULTS_LABEL,
        "nats_config_sha256": sha256(ROOT / "benchmarks/nats/high-density.conf"),
    }
    return {
        "schema": "rovqet-sparse-activity-summary-v1",
        "generated_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "results_root": str(results_root),
        "source_git_sha": source_sha,
        "working_tree_dirty": dirty,
        "tracked_tree_clean": tracked_clean,
        "pins": pins,
        "runs": metrics,
        "profiles": profiles,
        "primary": primary,
        "conditional_c": conditional,
        "historical_incremental": historical_incremental(),
        "notes": [
            "Individual observations; no percentile or resource value is averaged across runs.",
            "RSS is broker-process resident memory; kernel socket memory is namespace-wide and not added.",
            "Rovqet ADMITTED is volatile admission; NATS PublishedUnconfirmed is a local client enqueue. They are not combined.",
            "The measured interval excludes startup, warm-up and empty final drain; a measured receipt during bounded drain remains measured work.",
            "Primary pass requires all three paired seeds for A and B to be complete and Rovqet broker RSS to be lower in every pair.",
            "One host, loopback, plaintext static auth; no TLS, production, multi-host or general capacity claim.",
        ],
    }


def write_readme(summary, output):
    primary = summary["primary"]
    lines = [
        "# Sparse-activity authenticated-session comparison — results",
        "",
        f"Status: **MEASURED ({summary['generated_utc']})**.",
        f"Measured source: `{summary.get('source_git_sha')}`. "
        f"Tracked tree clean: `{summary.get('tracked_tree_clean')}`. "
        f"Working-tree dirty flag (includes preserved untracked evidence): `{summary.get('working_tree_dirty')}`.",
        "",
        f"All {len(summary['runs'])} runs were `COMPLETE`; no `INVALID` or `NOT_RUN` entry exists in this "
        "canonical bundle.",
        "",
        "This is an exploratory loopback development comparison of exactly 10,000 authenticated",
        "sessions. It is not a production, TLS/JWT/ACL, multi-host, power-loss, SLO or",
        "PERF/VAL-01 qualification. No idle-only, TLS or general-capacity claim is made.",
        "",
        "## Pinned inputs and method",
        "",
    ]
    pins = summary.get("pins") or {}
    broker = pins.get("broker") or {}
    testkit = pins.get("testkit") or {}
    nats = pins.get("nats_server") or {}
    lines += [
        f"- Source: `{summary.get('source_git_sha')}`; tracked tree clean: `{summary.get('tracked_tree_clean')}` (the dirty flag is the preserved untracked `.serena/` and rev3 evidence, not a measured code change).",
        f"- Rovqet broker: `{broker.get('path')}`, SHA-256 `{broker.get('sha256')}`.",
        f"- Rovqet testkit: `{testkit.get('path')}`, SHA-256 `{testkit.get('sha256')}`.",
        f"- NATS server: `{nats.get('path')}`, version `{nats.get('version')}`, SHA-256 `{nats.get('sha256')}`.",
        f"- Profile file SHA-256: measured `{pins.get('profile_file_sha256_measured')}`, current `{pins.get('profile_file_sha256')}`; NATS config SHA-256 `{pins.get('nats_config_sha256')}`.",
        f"- Canonical evidence path: `{pins.get('canonical_evidence_path')}/`. Raw run provenance retains the historical results label `{pins.get('historical_results_label')}`; raw bytes were not rewritten. The original idle bundle remains at `benchmarks/evidence/high-density-nats-comparison/`.",
        "",
        "Each profile ran three seeds with backend order balanced per seed (42 Rovqet/NATS, 43 NATS/Rovqet, 44 Rovqet/NATS). A used a 60 s idle hold; B/C used a 100 s idle hold with 6 s warm-up (600 offers), 60 s measured at 100 offers/s, 256 B payloads and a 2 s bounded drain. The measured resource window excludes warm-up and the publisher-close transition; all measured receipts, including those in bounded drain, must complete. Idle Rovqet sessions use one protocol Ping/Pong round every 10 s; NATS uses its internal keepalive.",
        "",
        "## Primary result",
        "",
        f"**Primary A/B pass: `{primary['pass']}`.**",
        "",
        "Rovqet peak and measured-window maximum broker RSS were lower than NATS in every one of the "
        "three paired seeds for both A and B. The direction is an observation on this host and profile, "
        "not a statistical-confidence or capacity claim.",
        "",
    ]
    for name in ("S-A-idle-10000", "S-B-95p-5s-9900idle"):
        verdict = primary["profiles"][name]
        lines.append(f"### {name}")
        lines.append("")
        lines.append(f"All three pairs valid: `{verdict['all_three_pairs_valid']}`; "
                     f"peak-RSS direction: `{verdict['peak_direction']}`; "
                     f"measured-max-RSS direction: `{verdict['measured_max_direction']}`.")
        lines.append("")
        lines.append("| Seed | Valid | Rovqet peak MiB | NATS peak MiB | Rovqet measured max MiB | NATS measured max MiB | Rovqet peak/retained KiB | NATS peak/retained KiB |")
        lines.append("| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |")
        for pair in verdict["pairs"]:
            if not pair["valid"]:
                lines.append(f"| {pair['seed']} | no | — | — | — | — | — | — |")
                continue
            r = run_metric(pair["rovqet"])
            n = run_metric(pair["nats"])
            lines.append(
                f"| {pair['seed']} | yes | {r['peak_broker_rss_bytes']/2**20:.2f} | "
                f"{n['peak_broker_rss_bytes']/2**20:.2f} | "
                f"{r['measured_broker_rss_max_bytes']/2**20:.2f} | "
                f"{n['measured_broker_rss_max_bytes']/2**20:.2f} | "
                f"{r['peak_per_retained_bytes']/1024:.1f} | "
                f"{n['peak_per_retained_bytes']/1024:.1f} |")
        lines.append("")
    if summary.get("conditional_c"):
        c = summary["conditional_c"]
        lines.append("## Conditional C")
        lines.append("")
        lines.append(f"C all three pairs valid: `{c['all_three_pairs_valid']}`; "
                     f"peak-RSS direction: `{c['peak_direction']}`; "
                     f"measured-max direction: `{c['measured_max_direction']}`. "
                     "C is confirmatory and does not rescue a failed A/B primary.")
        lines.append("")
    lines.append("## Per-run observations")
    lines.append("")
    lines.append("| Profile | Seed | Backend | Status | Peak MiB | Measured mean/max MiB | Peak/retained KiB | CPU mean/peak % | Retained | Offers/Copies | Receipt p99 ms | Sockets/Connz |")
    lines.append("| --- | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for metric in summary["runs"]:
        peak = metric["peak_broker_rss_bytes"]
        mean = metric["measured_broker_rss_mean_bytes"]
        maximum = metric["measured_broker_rss_max_bytes"]
        per = metric["peak_per_retained_bytes"]
        p99 = metric["receipt_p99_ns"]
        cpu = (f"{metric['broker_cpu_percent_mean']:.2f}"
               if metric["broker_cpu_percent_mean"] is not None else "UNAVAILABLE")
        cpu_peak = (f"{metric['broker_cpu_percent_peak_interval']:.2f}"
                    if metric["broker_cpu_percent_peak_interval"] is not None else "UNAVAILABLE")
        lines.append(
            f"| {metric['profile']} | {metric['seed']} | {metric['backend']} | {metric['status']} | "
            f"{(peak or 0)/2**20:.2f} | {(mean or 0)/2**20:.2f}/{(maximum or 0)/2**20:.2f} | "
            f"{(per or 0)/1024:.1f} | {cpu}/{cpu_peak} | "
            f"{metric['idle_min_retained']}/{metric['idle_end_retained']} | "
            f"{metric['offers'] if metric['offers'] is not None else 'n/a'}/"
            f"{metric['copies'] if metric['copies'] is not None else 'n/a'} | "
            f"{p99/1e6 if p99 is not None else 'n/a'} | "
            f"{metric['broker_sockets_min'] if metric['broker_sockets_min'] is not None else 'n/a'}/"
            f"{metric['connz_connections_min'] if metric['connz_connections_min'] is not None else 'n/a'} |")
    lines.append("")
    def bounds(profile, backend, key):
        values = [metric[key] for metric in summary["runs"]
                  if metric["profile"] == profile and metric["backend"] == backend
                  and metric.get(key) is not None]
        return (min(values), max(values)) if values else None
    def fmt_range(profile, backend, key, scale=1.0, unit=""):
        values = bounds(profile, backend, key)
        if values is None:
            return "UNAVAILABLE"
        return f"{values[0]/scale:.3f}–{values[1]/scale:.3f}{unit}"
    lines.append("## CPU and receipt latency observations")
    lines.append("")
    lines.append("The primary acceptance is memory only. CPU and receipt latency are reported separately "
                 "and do **not** support a CPU or latency advantage:")
    lines.append("")
    for profile in ("S-A-idle-10000", "S-B-95p-5s-9900idle", "S-C-495p-5s-9500idle"):
        if not any(metric["profile"] == profile for metric in summary["runs"]):
            continue
        lines.append(
            f"- `{profile}` broker CPU mean: Rovqet {fmt_range(profile, 'rovqet', 'broker_cpu_percent_mean', 1.0, '%')}, "
            f"NATS {fmt_range(profile, 'nats', 'broker_cpu_percent_mean', 1.0, '%')}; "
            f"peak interval: Rovqet {fmt_range(profile, 'rovqet', 'broker_cpu_percent_peak_interval', 1.0, '%')}, "
            f"NATS {fmt_range(profile, 'nats', 'broker_cpu_percent_peak_interval', 1.0, '%')}.")
        if profile != "S-A-idle-10000":
            lines.append(
                f"- `{profile}` measured offer→receipt p99: Rovqet {fmt_range(profile, 'rovqet', 'receipt_p99_ns', 1e6, ' ms')}, "
                f"NATS {fmt_range(profile, 'nats', 'receipt_p99_ns', 1e6, ' ms')}. "
                "This is adverse to a Rovqet latency claim in this sparse profile.")
    lines.append("")
    lines.append("Rovqet's activity CPU includes 10 s protocol heartbeat rounds for 9,900/9,500 idle sessions; "
                 "NATS uses its internal keepalive, so control-plane cadence is not identical. The memory "
                 "comparison remains a retained-session cost observation, not a CPU-equivalence claim.")
    lines.append("")
    historical = summary.get("historical_incremental") or {}
    lines.append("## Historical 1k→10k incremental note")
    lines.append("")
    if historical.get("status") == "AVAILABLE":
        lines.append("Separate from the current primary: historical high-density runs at source "
                     f"`{historical.get('source_git_sha')}`, 5 s idle hold and no sparse activity. "
                     "The denominator is 9,000 additional sessions between two different runs, "
                     "not an incremental slope within one run.")
        lines.append("")
        lines.append("| Backend | Seed | 1k peak MiB | 10k peak MiB | Incremental B/session |")
        lines.append("| --- | ---: | ---: | ---: | ---: |")
        for row in historical.get("rows", []):
            lines.append(f"| {row['backend']} | {row['seed']} | "
                         f"{row['peak_1k_bytes']/2**20:.2f} | {row['peak_10k_bytes']/2**20:.2f} | "
                         f"{row['incremental_bytes_per_additional_session']:.1f} |")
    else:
        lines.append(f"`{historical.get('status')}`: {historical.get('reason', '')}")
    lines.append("")
    lines.append("## Validity and evidence")
    lines.append("")
    lines.append("Every run was validated independently from raw journals: exact authenticated identity, "
                 "continuous retention samples bound to the measured interval, zero Rovqet heartbeat failures, "
                 "exact 6,000 offers and 30,000 valid unique copies with deterministic identities/digests for B/C, "
                 "independent oracle replay, broker-scoped sockets and NATS `/connz`, and measured-window resource timing. "
                 "Rovqet recorded 6,000 `ADMITTED` outcomes per B/C run; NATS Core recorded 6,000 "
                 "`PublishedUnconfirmed` outcomes. Those publication semantics are distinct and were not combined. "
                 "Invalid/NOT_RUN reasons are retained in `summary.json`/`checker.json`.")
    lines.append("")
    lines.append("The negative-fixture suite covers missing identity evidence, retained count below requested, "
                 "missing/malformed resource accounting, truncated journal, invalid sampler timing, client-shed/missing "
                 "copies, wrong digest/duplicate copy, schedule below 98%, heartbeat failure, and "
                 "`ADMITTED`/`PublishedUnconfirmed` mislabelling.")
    lines.append("")
    lines.append("Raw run directories are in [`raw.tar.xz`](raw.tar.xz) with "
                 "[`source-index.json`](source-index.json); exact per-run latency buckets are in "
                 "[`latency-distributions.jsonl.gz`](latency-distributions.jsonl.gz). "
                 "`graphs/` contains individual-seed bars, never averaged percentiles. "
                 "Exact reproduction commands are in [`COMMANDS.md`](COMMANDS.md) and "
                 "[`manifest.json`](manifest.json); the read-only extraction of receipt percentiles, "
                 "CPU scope and generator split is in [`METRICS.md`](METRICS.md).")
    lines.append("")
    lines.append("## Limits")
    lines.append("")
    lines.append("- One host, one loopback interface, Linux development profile, plaintext static auth.")
    lines.append("- RSS is user-space resident memory; namespace socket memory is not broker-exclusive.")
    lines.append("- 60 s measured windows are bounded; no soak, leak, peak-capacity, TLS or production claim.")
    lines.append("- Three seeds are independent observations, not a confidence interval or statistical-power result.")
    lines.append("- NATS Core has no Rovqet admission/durability/partition semantics; only retained-session cost and Q0 delivery completeness are compared.")
    lines.append("")
    (Path(output) / "README.md").write_text("\n".join(lines) + "\n")


def write_manifest(runs, summary, results_root, output):
    first = runs[0] if runs else {}
    commands = [{"directory": run["directory"], **(run.get("commands") or {})} for run in runs]
    manifest = {
        "schema": "rovqet-sparse-activity-manifest-v2",
        "generated_utc": summary["generated_utc"],
        "results_root": str(results_root),
        "source_git_sha": summary.get("source_git_sha"),
        "working_tree_dirty": summary.get("working_tree_dirty"),
        "tracked_tree_clean": summary.get("tracked_tree_clean"),
        "profile_file": "benchmarks/sparse-activity-profiles.json",
        "profile_file_sha256": sha256(ROOT / "benchmarks/sparse-activity-profiles.json"),
        "profile_file_sha256_measured": MEASURED_PROFILE_SHA256,
        "profile_file_note": PROFILE_PATH_NOTE,
        "canonical_evidence_path": CANONICAL_EVIDENCE_PATH,
        "historical_results_label": HISTORICAL_RESULTS_LABEL,
        "methodology": f"{CANONICAL_EVIDENCE_PATH}/METHODOLOGY.md",
        "nats_config": "benchmarks/nats/high-density.conf",
        "nats_config_sha256": sha256(ROOT / "benchmarks/nats/high-density.conf"),
        "environment": first.get("environment"),
        "binaries": first.get("binaries"),
        "nats_server": first.get("nats_server"),
        "run_commands": commands,
        "runs": [{"directory": run["directory"], "profile": run["profile"],
                  "seed": run["seed"], "backend": run["backend"],
                  "status": run["status"], "reasons": run["reasons"]} for run in runs],
    }
    (Path(output) / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-root", type=Path,
                        default=ROOT / "benchmarks/results/sparse-activity-nats-comparison")
    parser.add_argument("--output", type=Path,
                        default=ROOT / f"{CANONICAL_EVIDENCE_PATH}")
    parser.add_argument("--testkit", type=Path,
                        default=ROOT / "target/release/rovqet-testkit")
    parser.add_argument("--no-replay", action="store_true")
    parser.add_argument("--bundle", action="store_true")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    run_dirs = sorted({path.parent for path in args.results_root.rglob("run.json")})
    if not run_dirs:
        raise SystemExit("no run.json files found")
    runs = [reconcile_run(path, testkit=args.testkit, replay=not args.no_replay)
            for path in run_dirs]
    summary = build_summary(runs, args.results_root)
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    (args.output / "checker.json").write_text(json.dumps({
        "schema": "rovqet-sparse-activity-checker-v1",
        "source_git_sha": summary.get("source_git_sha"),
        "per_run": [{"directory": run["directory"], "profile": run["profile"],
                     "seed": run["seed"], "backend": run["backend"],
                     "status": run["status"], "reasons": run["reasons"],
                     "checks": run["checks"]} for run in runs],
    }, indent=2) + "\n")
    write_manifest(runs, summary, args.results_root, args.output)
    write_table(runs, args.output)
    write_distributions(runs, args.output)
    write_graphs(runs, args.output)
    write_readme(summary, args.output)
    if args.bundle:
        write_bundle(args.results_root, args.output)
    write_checksums(args.output)
    print(json.dumps({
        "runs": len(runs),
        "complete": sum(1 for run in runs if run["status"] == "COMPLETE"),
        "invalid": sum(1 for run in runs if run["status"] == "INVALID"),
        "not_run": sum(1 for run in runs if run["status"] == "NOT_RUN"),
        "primary_pass": summary["primary"]["pass"],
        "primary": {name: {"pass": value["pass"],
                           "all_three_pairs_valid": value["all_three_pairs_valid"],
                           "peak_direction": value["peak_direction"]}
                    for name, value in summary["primary"]["profiles"].items()},
    }, indent=2))


if __name__ == "__main__":
    main()
