#!/usr/bin/env python3
"""Independent M0.1e storage/dedup oracle and evidence verifier.

Recomputes deterministic traces, lookup probes, commit/lookup quantiles, recovery
identity/order checks and crash-window reconciliation from raw JSONL evidence.
It never trusts adapter summary counters for correctness or aggregate metrics.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import sys
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
import m0_common_workload as m0  # noqa: E402

SCHEMA = 1
CANDIDATES = ("wal_derived", "redb")
MAX_JSONL_LINE = 256 * 1024
CRASH_WINDOWS = ("before_commit", "after_commit_before_ack", "after_ack")
WORKLOAD_KEYS = (
    "run", "profile", "candidate", "mode", "seed", "producers", "records",
    "payload_bytes", "batch_size", "lookup_probes", "max_outcomes",
    "max_producers", "max_segment_bytes", "maintenance", "snapshot_restore",
    "crash_window", "crash_barrier_batch",
)

def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()

def canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)

def load_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))

def load_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.is_file():
        raise ValueError(f"missing journal {path.name}")
    raw = path.read_bytes()
    if raw and not raw.endswith(b"\n"):
        raise ValueError(f"{path.name}: missing trailing newline")
    events: list[dict[str, Any]] = []
    for lineno, line in enumerate(raw.splitlines(), 1):
        if len(line) > MAX_JSONL_LINE:
            raise ValueError(f"{path.name}:{lineno}: line exceeds bound")
        if not line.strip():
            raise ValueError(f"{path.name}:{lineno}: blank line")
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"{path.name}:{lineno}: invalid JSON: {exc}") from exc
        if not isinstance(obj, dict):
            raise ValueError(f"{path.name}:{lineno}: event is not an object")
        events.append(obj)
    return events

def is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)

def require_int(value: Any, name: str, minimum: int = 0) -> int:
    if not is_int(value) or value < minimum:
        raise ValueError(f"{name} must be integer >= {minimum}")
    return value

def quantile_summary(values: list[int]) -> dict[str, Any]:
    for value in values:
        if not is_int(value) or value < 0:
            raise ValueError("negative/non-integer timing observation")
    if not values:
        return {"n": 0}
    return {
        "n": len(values),
        "min": min(values),
        "max": max(values),
        "p50": m0.nearest_rank(values, 50, 100),
        "p95": m0.nearest_rank(values, 95, 100),
        "p99": m0.nearest_rank(values, 99, 100),
        "p99_9": m0.nearest_rank(values, 999, 1000),
    }

def profile_config(
    profiles: dict[str, Any], profile_name: str, seed: int, candidate: str, run_id: str
) -> dict[str, Any]:
    if profile_name not in profiles["profiles"]:
        raise ValueError(f"unknown profile {profile_name}")
    merged = dict(profiles["defaults"])
    merged.update(profiles["profiles"][profile_name])
    config = {
        "run": run_id,
        "profile": profile_name,
        "candidate": candidate,
        "mode": merged["mode"],
        "seed": seed,
        "producers": merged["producers"],
        "records": merged["records"],
        "payload_bytes": merged["payload_bytes"],
        "batch_size": merged["batch_size"],
        "lookup_probes": merged["lookup_probes"],
        "max_outcomes": merged["max_outcomes"],
        "max_producers": merged["max_producers"],
        "max_segment_bytes": merged["max_segment_bytes"],
        "maintenance": merged["maintenance"],
        "snapshot_restore": merged["snapshot_restore"],
        "crash_window": merged["crash_window"],
        "crash_barrier_batch": merged["crash_barrier_batch"],
    }
    return config

def planned_runs(
    profiles: dict[str, Any], passport: dict[str, Any]
) -> list[dict[str, Any]]:
    candidate_order = profiles["candidates"]
    seeds = profiles["seeds"]
    blocks = profiles["blocks_per_profile"]
    runs: list[dict[str, Any]] = []
    index = 0
    for profile_index, profile_name in enumerate(profiles["profile_order"]):
        for block in range(blocks):
            ordered = list(candidate_order)
            if (profile_index + block) % 2 == 1:
                ordered.reverse()
            for candidate in ordered:
                run_id = f"{index:03d}-{profile_name}-{candidate}-b{block}"
                runs.append({
                    "order_index": index,
                    "run_id": run_id,
                    "profile": profile_name,
                    "candidate": candidate,
                    "block": block,
                    "seed": seeds[block],
                    "config": profile_config(
                        profiles, profile_name, seeds[block], candidate, run_id
                    ),
                })
                index += 1
    if index != passport["expected_runs"]:
        raise ValueError(
            f"planned run count {index} != passport expected_runs {passport['expected_runs']}"
        )
    return runs

def producer_id(producer_index: int) -> int:
    return 1000 + producer_index

def message_plan(config: dict[str, Any], index: int) -> dict[str, Any]:
    producers = config["producers"]
    producer_index = index % producers
    sequence = index // producers
    payload = m0.payload(
        config["seed"], index, producer_index, config["payload_bytes"]
    )
    return {
        "index": index,
        "producer_index": producer_index,
        "producer_id": producer_id(producer_index),
        "producer_epoch": 1,
        "sequence": sequence,
        "message_id": index,
        "payload_bytes": config["payload_bytes"],
        "digest": m0.digest(payload),
        "message_offset": 2 * index,
    }

def batch_count(config: dict[str, Any]) -> int:
    return (config["records"] + config["batch_size"] - 1) // config["batch_size"]

def batch_range(config: dict[str, Any], batch: int) -> range:
    start = batch * config["batch_size"]
    end = min(start + config["batch_size"], config["records"])
    return range(start, end)

def producer_sequence_count(config: dict[str, Any], p: int, available: int) -> int:
    if p >= available:
        return 0
    return (available - 1 - p) // config["producers"] + 1

def probe_plan(config: dict[str, Any], probe_index: int, available: int) -> dict[str, Any]:
    if available <= 0 or not 0 <= probe_index < config["lookup_probes"]:
        raise ValueError("probe outside available evidence")
    kind = ("duplicate", "conflict", "gap", "fenced")[probe_index % 4]
    source_index = (
        ((probe_index // 4) * 7919 + (config["seed"] % 4096)) % available
    )
    base = message_plan(config, source_index)
    digest = base["digest"]
    if kind == "duplicate":
        producer_epoch = base["producer_epoch"]
        sequence = base["sequence"]
        expected = "duplicate"
        expected_offset = base["message_offset"]
    elif kind == "conflict":
        producer_epoch = base["producer_epoch"]
        sequence = base["sequence"]
        raw = bytearray(bytes.fromhex(digest))
        raw[0] ^= 0x01
        digest = raw.hex()
        expected = "conflict"
        expected_offset = None
    elif kind == "gap":
        producer_epoch = base["producer_epoch"]
        sequence = producer_sequence_count(config, base["producer_index"], available) + 7
        expected = "gap"
        expected_offset = None
    else:
        producer_epoch = 0
        sequence = base["sequence"]
        expected = "fenced"
        expected_offset = None
    return {
        "probe": probe_index,
        "kind": kind,
        "source_index": source_index,
        "producer_id": base["producer_id"],
        "producer_epoch": producer_epoch,
        "sequence": sequence,
        "digest": digest,
        "expected": expected,
        "expected_offset": expected_offset,
    }

def validate_config(config: dict[str, Any], expected: dict[str, Any]) -> list[str]:
    reasons: list[str] = []
    if set(config) != set(WORKLOAD_KEYS):
        reasons.append(f"config keys mismatch: {sorted(set(config) ^ set(WORKLOAD_KEYS))}")
        return reasons
    for key in WORKLOAD_KEYS:
        if config[key] != expected[key]:
            reasons.append(f"config.{key} mismatch: {config[key]!r} != {expected[key]!r}")
    return reasons

def validate_lookup_events(
    events: list[dict[str, Any]],
    phase: str,
    config: dict[str, Any],
    available: int,
) -> tuple[list[int], list[str]]:
    reasons: list[str] = []
    timings: list[int] = []
    expected_count = config["records"] if phase == "ingest" else config["lookup_probes"]
    if len(events) != expected_count:
        reasons.append(f"{phase}: expected {expected_count} lookup events, got {len(events)}")
    for position, event in enumerate(events):
        try:
            if event.get("schema") != SCHEMA or event.get("phase") != phase:
                raise ValueError("schema/phase mismatch")
            ns = require_int(event.get("ns"), "ns")
            timings.append(ns)
            if phase == "ingest":
                if event.get("probe") is not None or event.get("probe_kind") is not None:
                    raise ValueError("ingest event must not carry probe metadata")
                if event.get("source_index") is not None or event.get("offset") is not None:
                    raise ValueError("ingest event unexpected source/offset")
                if event.get("expected_offset") is not None:
                    raise ValueError("ingest event unexpected expected_offset")
                if event.get("index") != position:
                    raise ValueError("ingest index order mismatch")
                if event.get("observed") != "new_expected" or event.get("expected") != "new_expected":
                    raise ValueError("ingest lookup outcome not new_expected")
                if event.get("ok") is not True:
                    raise ValueError("ingest lookup ok flag false")
            else:
                if available <= 0:
                    raise ValueError("probe present but no recovered entries")
                probe = probe_plan(config, position, available)
                if event.get("probe") != position:
                    raise ValueError("probe index order mismatch")
                if event.get("probe_kind") != probe["kind"]:
                    raise ValueError("probe kind mismatch")
                if event.get("source_index") != probe["source_index"]:
                    raise ValueError("probe source index mismatch")
                if event.get("index") != probe["source_index"]:
                    raise ValueError("probe index field mismatch")
                if event.get("expected") != probe["expected"]:
                    raise ValueError("probe expected kind mismatch")
                if event.get("expected_offset") != probe["expected_offset"]:
                    raise ValueError("probe expected offset mismatch")
                if event.get("observed") != probe["expected"]:
                    raise ValueError(
                        f"probe observed {event.get('observed')} != expected {probe['expected']}"
                    )
                if event.get("offset") != probe["expected_offset"]:
                    raise ValueError("probe observed offset mismatch")
                if event.get("ok") is not True:
                    raise ValueError("probe ok flag false")
        except ValueError as exc:
            reasons.append(f"{phase}[{position}]: {exc}")
            if len(reasons) >= 8:
                break
    return timings, reasons

def validate_recovered_file(
    path: Path, config: dict[str, Any], expected_count: int
) -> tuple[list[dict[str, Any]], list[str]]:
    reasons: list[str] = []
    try:
        records = load_jsonl(path)
    except ValueError as exc:
        return [], [str(exc)]
    if len(records) != expected_count:
        reasons.append(f"recovered count {len(records)} != expected {expected_count}")
    expected_fields = {
        "offset", "message_id", "producer_id", "producer_epoch",
        "sequence", "payload_bytes", "digest",
    }
    for position, record in enumerate(records[:expected_count]):
        if set(record) != expected_fields:
            reasons.append(f"recovered[{position}] fields mismatch")
            break
        plan = message_plan(config, position)
        expected = {
            "offset": plan["message_offset"],
            "message_id": plan["message_id"],
            "producer_id": plan["producer_id"],
            "producer_epoch": plan["producer_epoch"],
            "sequence": plan["sequence"],
            "payload_bytes": plan["payload_bytes"],
            "digest": plan["digest"],
        }
        if record != expected:
            reasons.append(f"recovered[{position}] identity/order mismatch")
            if len(reasons) >= 6:
                break
    return records, reasons

def validate_recovery_dir(
    out_dir: Path,
    config: dict[str, Any],
    expected_count: int,
    allow_repair: bool,
) -> tuple[dict[str, Any], list[str]]:
    reasons: list[str] = []
    result: dict[str, Any] = {}
    recovery_path = out_dir / "recovery.json"
    if not recovery_path.is_file():
        return {}, [f"missing {recovery_path.name}"]
    try:
        recovery = load_json(recovery_path)
    except Exception as exc:
        return {}, [f"recovery.json: {exc}"]
    for key in ("run", "profile", "candidate", "seed"):
        if recovery.get(key) != config[key]:
            reasons.append(f"recovery.{key} mismatch")
    for key in ("open_ns", "integrity_ns", "scan_ns", "duration_ns"):
        try:
            require_int(recovery.get(key), f"recovery.{key}")
        except ValueError as exc:
            reasons.append(str(exc))
    records, recovered_reasons = validate_recovered_file(
        out_dir / "recovered.jsonl", config, expected_count
    )
    reasons.extend(recovered_reasons)
    if recovery.get("recovered_messages") != expected_count:
        reasons.append(
            f"recovery.recovered_messages {recovery.get('recovered_messages')} != {expected_count}"
        )
    if recovery.get("recovered_records") != expected_count * 2:
        reasons.append("recovery.recovered_records mismatch")
    if config["candidate"] == "wal_derived":
        expected_ledger = expected_count * 2
    else:
        expected_producers = min(config["producers"], expected_count)
        expected_ledger = expected_count + expected_producers
    if recovery.get("ledger_checks") != expected_ledger:
        reasons.append(
            f"recovery.ledger_checks {recovery.get('ledger_checks')} != {expected_ledger}"
        )
    if not isinstance(recovery.get("integrity_repaired"), bool):
        reasons.append("recovery.integrity_repaired must be bool")
    elif recovery.get("integrity_repaired") and not allow_repair:
        reasons.append("recovery integrity repair unexpectedly required")
    if recovery.get("probe_mismatches") != 0:
        reasons.append("recovery probe mismatches nonzero")
    probe_events: list[dict[str, Any]] = []
    probe_path = out_dir / "recovery_lookups.jsonl"
    if expected_count > 0:
        try:
            probe_events = load_jsonl(probe_path)
        except ValueError as exc:
            reasons.append(str(exc))
        probe_timings, probe_reasons = validate_lookup_events(
            probe_events, "recovery_probe", config, expected_count
        )
        reasons.extend(probe_reasons)
        if recovery.get("lookup_probes") != config["lookup_probes"]:
            reasons.append("recovery.lookup_probes mismatch")
    else:
        if probe_path.is_file():
            try:
                probe_events = load_jsonl(probe_path)
            except ValueError as exc:
                reasons.append(str(exc))
            if probe_events:
                reasons.append("recovery probes present with zero recovered entries")
        probe_timings = []
    probe_summary = quantile_summary(probe_timings) if probe_timings else {"n": 0}
    result = {
        "recovery": recovery,
        "recovered_count": len(records),
        "probe_events": probe_events,
        "probe_summary": probe_summary,
        "recovery_probe_p99_ns": probe_summary.get("p99"),
    }
    return result, reasons

def validate_proc_pair(
    before: Any, after: Any, delta: Any, label: str
) -> tuple[list[str], dict[str, Any]]:
    reasons: list[str] = []
    metrics: dict[str, Any] = {}
    if not isinstance(before, dict) or not isinstance(after, dict):
        return [f"{label}: missing proc snapshots"], metrics
    before_io = before.get("io")
    after_io = after.get("io")
    if isinstance(before_io, dict) and isinstance(after_io, dict):
        expected_delta = {}
        for key in ("rchar", "wchar", "syscr", "syscw", "read_bytes", "write_bytes"):
            before_value = before_io.get(key)
            after_value = after_io.get(key)
            if not is_int(before_value) or not is_int(after_value) or after_value < before_value:
                reasons.append(f"{label}: invalid proc io {key}")
                expected_delta[key] = 0
            else:
                expected_delta[key] = after_value - before_value
        if delta != expected_delta:
            reasons.append(f"{label}: io delta arithmetic mismatch")
        metrics["io_write_bytes"] = expected_delta["write_bytes"]
        metrics["io_wchar"] = expected_delta["wchar"]
    else:
        if not any(value is None for value in (delta or {}).values()):
            reasons.append(f"{label}: io delta must be null when proc io unavailable")
        metrics["io_write_bytes"] = None
        metrics["io_wchar"] = None
    stats_before = before.get("stats", {})
    stats_after = after.get("stats", {})
    for key in ("rss_kb", "peak_rss_kb", "cpu_user_ticks", "cpu_system_ticks"):
        for snapshot, name in ((stats_before, "before"), (stats_after, "after")):
            value = snapshot.get(key)
            if value is not None and (not is_int(value) or value < 0):
                reasons.append(f"{label}: invalid proc {name}.{key}")
    if stats_after.get("peak_rss_kb") is not None:
        metrics["peak_rss_kb"] = stats_after["peak_rss_kb"]
    else:
        metrics["peak_rss_kb"] = None
    if stats_before.get("rss_kb") is not None:
        metrics["baseline_rss_kb"] = stats_before["rss_kb"]
    else:
        metrics["baseline_rss_kb"] = None
    return reasons, metrics

def process_commands(process: dict[str, Any]) -> dict[str, dict[str, Any]]:
    commands = process.get("commands")
    if not isinstance(commands, list):
        return {}
    result: dict[str, dict[str, Any]] = {}
    for command in commands:
        if isinstance(command, dict) and isinstance(command.get("name"), str):
            result[command["name"]] = command
    return result

def reconcile_workload(
    run_dir: Path, config: dict[str, Any], expected_config: dict[str, Any]
) -> dict[str, Any]:
    reasons: list[str] = []
    metrics: dict[str, Any] = {}
    result: dict[str, Any] = {
        "run": config.get("run"),
        "profile": config.get("profile"),
        "candidate": config.get("candidate"),
        "mode": config.get("mode"),
        "seed": config.get("seed"),
        "valid": False,
        "status": "FAIL",
        "reasons": reasons,
        "metrics": metrics,
    }
    reasons.extend(validate_config(config, expected_config))
    if reasons:
        return result
    process_path = run_dir / "process.json"
    if not process_path.is_file():
        reasons.append("missing process.json")
        return result
    try:
        process = load_json(process_path)
    except Exception as exc:
        reasons.append(f"process.json: {exc}")
        return result
    commands = process_commands(process)
    for required in ("workload", "recover"):
        command = commands.get(required)
        if not command or command.get("returncode") != 0:
            reasons.append(f"{required} command missing or non-zero")
    if config["snapshot_restore"]:
        command = commands.get("snapshot_recover")
        if not command or command.get("returncode") != 0:
            reasons.append("snapshot_recover command missing or non-zero")
    try:
        workload_result = load_json(run_dir / "result.json")
        events = load_jsonl(run_dir / "events.jsonl")
        lookups = load_jsonl(run_dir / "lookups.jsonl")
    except Exception as exc:
        reasons.append(str(exc))
        return result
    for key in ("run", "profile", "candidate", "mode", "seed"):
        if workload_result.get(key) != config[key]:
            reasons.append(f"result.{key} mismatch")
    if workload_result.get("config") != config:
        reasons.append("result.config mismatch")
    if workload_result.get("batches") != batch_count(config):
        reasons.append("result.batches mismatch")
    if workload_result.get("messages") != config["records"]:
        reasons.append("result.messages mismatch")
    if workload_result.get("logical_message_bytes") != config["records"] * config["payload_bytes"]:
        reasons.append("result.logical_message_bytes mismatch")
    if workload_result.get("probe_mismatches") != 0:
        reasons.append("result.probe_mismatches nonzero")
    try:
        require_int(workload_result.get("open_ns"), "result.open_ns")
        require_int(workload_result.get("duration_ns"), "result.duration_ns")
    except ValueError as exc:
        reasons.append(str(exc))
    if not events or events[0].get("event") != "run_start":
        reasons.append("events missing run_start")
    if not events or events[-1].get("event") != "run_end":
        reasons.append("events missing run_end")
    batch_events = [event for event in events if event.get("event") == "batch_committed"]
    if len(batch_events) != batch_count(config):
        reasons.append(f"expected {batch_count(config)} batch events, got {len(batch_events)}")
    prepare_values: list[int] = []
    durable_values: list[int] = []
    total_values: list[int] = []
    for position, event in enumerate(batch_events):
        try:
            if event.get("batch") != position:
                raise ValueError("batch index/order mismatch")
            event_range = batch_range(config, position)
            if event.get("first_index") != event_range.start or event.get("count") != len(event_range):
                raise ValueError("batch range mismatch")
            if event.get("offset_start") != 2 * event_range.start or event.get("offset_end") != 2 * (event_range.stop - 1):
                raise ValueError("batch offset range mismatch")
            prepare_ns = require_int(event.get("prepare_ns"), "prepare_ns")
            durable_ns = require_int(event.get("durable_ns"), "durable_ns")
            total_ns = require_int(event.get("total_ns"), "total_ns")
            if total_ns < prepare_ns or total_ns < durable_ns:
                raise ValueError("batch total timing smaller than stage")
            prepare_values.append(prepare_ns)
            durable_values.append(durable_ns)
            total_values.append(total_ns)
        except ValueError as exc:
            reasons.append(f"batch[{position}]: {exc}")
            if len(reasons) >= 8:
                break
    if sum(prepare_values) != workload_result.get("batch_prepare_ns_total"):
        reasons.append("result batch_prepare_ns_total mismatch")
    if sum(durable_values) != workload_result.get("batch_durable_ns_total"):
        reasons.append("result batch_durable_ns_total mismatch")
    if sum(total_values) != workload_result.get("batch_total_ns_total"):
        reasons.append("result batch_total_ns_total mismatch")
    ingest_timings, ingest_reasons = validate_lookup_events(
        [event for event in lookups if event.get("phase") == "ingest"],
        "ingest",
        config,
        0,
    )
    reasons.extend(ingest_reasons)
    probe_timings, probe_reasons = validate_lookup_events(
        [event for event in lookups if event.get("phase") == "probe"],
        "probe",
        config,
        config["records"],
    )
    reasons.extend(probe_reasons)
    if len([event for event in lookups if event.get("phase") not in ("ingest", "probe")]) != 0:
        reasons.append("lookups contains unexpected phase")
    recovery_data, recovery_reasons = validate_recovery_dir(
        run_dir, config, config["records"], allow_repair=False
    )
    reasons.extend(recovery_reasons)
    recovery = recovery_data.get("recovery", {})
    proc_reasons, workload_proc_metrics = validate_proc_pair(
        workload_result.get("proc_before"),
        workload_result.get("proc_after"),
        workload_result.get("io_delta"),
        "workload",
    )
    reasons.extend(proc_reasons)
    rec_proc_reasons, rec_metrics = validate_proc_pair(
        recovery.get("proc_before"),
        recovery.get("proc_after"),
        recovery.get("io_delta"),
        "recovery",
    )
    reasons.extend(rec_proc_reasons)
    storage = workload_result.get("storage", {})
    if not isinstance(storage, dict) or not is_int(storage.get("storage_bytes")):
        reasons.append("result.storage invalid")
        storage = {"storage_bytes": 0}
    recovery_storage = recovery.get("storage")
    if (
        not isinstance(recovery_storage, dict)
        or not is_int(recovery_storage.get("storage_bytes"))
        or recovery_storage.get("storage_bytes", 0) <= 0
    ):
        reasons.append("recovery storage stats invalid")
    start_storage = workload_result.get("start_storage", {})
    logical_bytes = config["records"] * config["payload_bytes"]
    storage_bytes = storage.get("storage_bytes", 0)
    io_write_bytes = workload_proc_metrics.get("io_write_bytes")
    metrics.update({
        "ingest_lookup_p99_ns": quantile_summary(ingest_timings).get("p99"),
        "probe_lookup_p50_ns": quantile_summary(probe_timings).get("p50"),
        "probe_lookup_p95_ns": quantile_summary(probe_timings).get("p95"),
        "probe_lookup_p99_ns": quantile_summary(probe_timings).get("p99"),
        "probe_lookup_p999_ns": quantile_summary(probe_timings).get("p99_9"),
        "recovery_probe_p99_ns": recovery_data.get("recovery_probe_p99_ns"),
        "commit_prepare_p99_ns": quantile_summary(prepare_values).get("p99"),
        "commit_durable_p50_ns": quantile_summary(durable_values).get("p50"),
        "commit_durable_p95_ns": quantile_summary(durable_values).get("p95"),
        "commit_durable_p99_ns": quantile_summary(durable_values).get("p99"),
        "commit_durable_p999_ns": quantile_summary(durable_values).get("p99_9"),
        "commit_total_p99_ns": quantile_summary(total_values).get("p99"),
        "commit_count": len(batch_events),
        "recovery_open_ns": recovery.get("open_ns"),
        "recovery_integrity_ns": recovery.get("integrity_ns"),
        "recovery_scan_ns": recovery.get("scan_ns"),
        "recovery_storage_ns": (
            (recovery.get("open_ns") or 0)
            + (recovery.get("integrity_ns") or 0)
            + (recovery.get("scan_ns") or 0)
        ),
        "workload_peak_rss_kb": workload_proc_metrics.get("peak_rss_kb"),
        "recovery_peak_rss_kb": rec_metrics.get("peak_rss_kb"),
        "workload_baseline_rss_kb": workload_proc_metrics.get("baseline_rss_kb"),
        "recovery_baseline_rss_kb": rec_metrics.get("baseline_rss_kb"),
        "start_storage_bytes": start_storage.get("storage_bytes") if isinstance(start_storage, dict) else None,
        "storage_bytes": storage_bytes,
        "logical_message_bytes": logical_bytes,
        "write_amp_storage": round(storage_bytes / logical_bytes, 6),
        "io_write_bytes": io_write_bytes,
        "io_write_amp": None if io_write_bytes is None else round(io_write_bytes / logical_bytes, 6),
        "segments": storage.get("segments"),
        "redb_file_bytes": storage.get("redb_file_bytes"),
        "maintenance_compaction_ns": None,
        "maintenance_compacted": None,
        "maintenance_segments_before": None,
        "maintenance_segments_after": None,
        "snapshot_copy_ns": None,
        "snapshot_copy_bytes": None,
        "snapshot_restore_ns": None,
        "recovered_messages": recovery_data.get("recovered_count"),
        "ingest_lookups": len(ingest_timings),
        "probe_lookups": len(probe_timings),
    })
    # Maintenance checks
    maintenance = workload_result.get("maintenance")
    run_end = events[-1] if events and events[-1].get("event") == "run_end" else {}
    if config["maintenance"]:
        if not isinstance(maintenance, dict):
            reasons.append("maintenance requested but missing")
        else:
            if not isinstance(maintenance.get("compaction_supported"), bool):
                reasons.append("maintenance.compaction_supported not bool")
            if config["candidate"] == "wal_derived":
                if maintenance.get("compaction_supported") is not False or maintenance.get("compaction_ns") is not None:
                    reasons.append("WAL compaction must be unsupported/null")
                if maintenance.get("segments_before") is None or maintenance.get("segments_after") is None:
                    reasons.append("WAL segments missing")
                elif config["profile"] == "maintenance" and (maintenance.get("segments_after") or 0) < 2:
                    reasons.append("WAL maintenance profile did not force segment rotation")
            else:
                if maintenance.get("compaction_supported") is not True or maintenance.get("compaction_ns") is None:
                    reasons.append("redb compaction missing")
                elif not is_int(maintenance.get("compaction_ns")) or maintenance.get("compaction_ns") < 0:
                    reasons.append("redb compaction_ns invalid")
                if not isinstance(maintenance.get("compacted"), bool):
                    reasons.append("redb compacted flag invalid")
            for key in ("bytes_before", "bytes_after"):
                if not is_int(maintenance.get(key)) or maintenance.get(key) < 0:
                    reasons.append(f"maintenance.{key} invalid")
            if config["candidate"] == "wal_derived" and (
                maintenance.get("bytes_before") != storage_bytes
                or maintenance.get("bytes_after") != storage_bytes
            ):
                reasons.append("WAL maintenance bytes should equal final storage")
            if config["candidate"] == "redb" and (
                not is_int(maintenance.get("bytes_before"))
                or not is_int(maintenance.get("bytes_after"))
                or maintenance.get("bytes_after") > maintenance.get("bytes_before")
            ):
                reasons.append("redb maintenance bytes must be nonincreasing")
            if run_end.get("maintenance") != maintenance:
                reasons.append("run_end maintenance differs from result")
            metrics.update({
                "maintenance_compaction_ns": maintenance.get("compaction_ns"),
                "maintenance_compacted": maintenance.get("compacted"),
                "maintenance_segments_before": maintenance.get("segments_before"),
                "maintenance_segments_after": maintenance.get("segments_after"),
            })
    elif maintenance is not None:
        reasons.append("maintenance present when not requested")
    if config["snapshot_restore"]:
        snapshot_path = run_dir / "snapshot.json"
        snapshot_out = run_dir / "snapshot_out"
        if not snapshot_path.is_file():
            reasons.append("missing snapshot.json")
        else:
            try:
                snapshot = load_json(snapshot_path)
                copy_ns = require_int(snapshot.get("copy_ns"), "snapshot.copy_ns")
                copy_bytes = require_int(snapshot.get("bytes"), "snapshot.bytes")
                copy_files = require_int(snapshot.get("file_count"), "snapshot.file_count")
                if copy_bytes != storage_bytes:
                    reasons.append(f"snapshot copy bytes {copy_bytes} != storage {storage_bytes}")
                if copy_files != storage.get("file_count"):
                    reasons.append("snapshot copy file count mismatch")
                snap_data, snap_reasons = validate_recovery_dir(
                    snapshot_out, config, config["records"], allow_repair=False
                )
                reasons.extend(f"snapshot: {reason}" for reason in snap_reasons)
                snap_recovered = (snapshot_out / "recovered.jsonl").read_text(encoding="utf-8")
                original_recovered = (run_dir / "recovered.jsonl").read_text(encoding="utf-8")
                if snap_recovered != original_recovered:
                    reasons.append("snapshot recovered records differ from original")
                snap_recovery = snap_data.get("recovery", {})
                snap_storage_ns = (
                    (snap_recovery.get("open_ns") or 0)
                    + (snap_recovery.get("integrity_ns") or 0)
                    + (snap_recovery.get("scan_ns") or 0)
                )
                metrics.update({
                    "snapshot_copy_ns": copy_ns,
                    "snapshot_copy_bytes": copy_bytes,
                    "snapshot_restore_ns": copy_ns + snap_storage_ns,
                })
            except Exception as exc:
                reasons.append(f"snapshot: {exc}")
    else:
        if (run_dir / "snapshot.json").exists():
            reasons.append("snapshot.json present when not requested")
    result["valid"] = not reasons
    result["status"] = "PASS" if not reasons else "FAIL"
    result["metrics"] = metrics
    return result

def reconcile_crash(
    run_dir: Path, config: dict[str, Any], expected_config: dict[str, Any]
) -> dict[str, Any]:
    reasons: list[str] = []
    metrics: dict[str, Any] = {}
    result: dict[str, Any] = {
        "run": config.get("run"),
        "profile": config.get("profile"),
        "candidate": config.get("candidate"),
        "mode": config.get("mode"),
        "seed": config.get("seed"),
        "valid": False,
        "status": "FAIL",
        "reasons": reasons,
        "metrics": metrics,
    }
    reasons.extend(validate_config(config, expected_config))
    if reasons:
        return result
    if config["mode"] != "crash" or config["crash_window"] not in CRASH_WINDOWS:
        reasons.append("invalid crash config")
        return result
    process_path = run_dir / "process.json"
    if not process_path.is_file():
        reasons.append("missing process.json")
        return result
    try:
        process = load_json(process_path)
    except Exception as exc:
        reasons.append(f"process.json: {exc}")
        return result
    crash = process.get("crash")
    if not isinstance(crash, dict):
        reasons.append("missing crash orchestration metadata")
        return result
    if crash.get("window") != config["crash_window"] or crash.get("barrier_batch") != config["crash_barrier_batch"]:
        reasons.append("crash process metadata mismatch")
    if crash.get("barrier_observed") is not True:
        reasons.append("barrier event not observed")
    if crash.get("killed_by_sigkill") is not True:
        reasons.append("crash child not killed by SIGKILL")
    commands = process_commands(process)
    child = commands.get("crash-child")
    if not child or child.get("returncode") != -9:
        reasons.append("crash-child command missing or not SIGKILL (-9)")
    recover_cmd = commands.get("recover")
    if not recover_cmd or recover_cmd.get("returncode") != 0:
        reasons.append("recover command missing or non-zero")
    try:
        stdout_events = load_jsonl(run_dir / "crash_stdout.jsonl")
    except ValueError as exc:
        reasons.append(str(exc))
        stdout_events = []
    barrier_events = [event for event in stdout_events if event.get("event") == "barrier"]
    if len(barrier_events) != 1:
        reasons.append("crash_stdout must contain exactly one barrier event")
    elif (
        barrier_events[0].get("window") != config["crash_window"]
        or barrier_events[0].get("batch") != config["crash_barrier_batch"]
    ):
        reasons.append("crash_stdout barrier event mismatch")
    try:
        ack_path = run_dir / "ack.jsonl"
        ack_lines = load_jsonl(ack_path)
    except ValueError as exc:
        reasons.append(str(exc))
        ack_lines = []
    barrier = config["crash_barrier_batch"]
    window = config["crash_window"]
    expected_ack_batches = list(range(barrier + 1)) if window == "after_ack" else list(range(barrier))
    if [line.get("batch") for line in ack_lines] != expected_ack_batches:
        reasons.append(
            f"ack batches {[line.get('batch') for line in ack_lines]} != {expected_ack_batches}"
        )
    for line in ack_lines:
        try:
            if line.get("schema") != SCHEMA:
                raise ValueError("ack schema mismatch")
            batch = line.get("batch")
            if not is_int(batch):
                raise ValueError("ack batch invalid")
            event_range = batch_range(config, batch)
            if line.get("first_index") != event_range.start or line.get("count") != len(event_range):
                raise ValueError("ack batch range mismatch")
            messages = line.get("messages")
            if not isinstance(messages, list) or len(messages) != len(event_range):
                raise ValueError("ack messages length mismatch")
            for position, message in enumerate(messages):
                plan = message_plan(config, event_range.start + position)
                expected = {
                    "message_id": str(plan["message_id"]),
                    "producer_id": str(plan["producer_id"]),
                    "producer_epoch": plan["producer_epoch"],
                    "sequence": plan["sequence"],
                    "message_offset": plan["message_offset"],
                    "digest": plan["digest"],
                }
                if message != expected:
                    raise ValueError("ack message identity mismatch")
        except ValueError as exc:
            reasons.append(f"ack: {exc}")
            break
    if window == "before_commit":
        expected_recovered = barrier * config["batch_size"]
    elif window == "after_commit_before_ack":
        expected_recovered = (barrier + 1) * config["batch_size"]
    else:
        expected_recovered = (barrier + 1) * config["batch_size"]
    # Use actual final barrier batch range end (for non-divisible profiles).
    if window in ("after_commit_before_ack", "after_ack"):
        expected_recovered = batch_range(config, barrier).stop
    else:
        expected_recovered = batch_range(config, barrier).start
    recovery_data, recovery_reasons = validate_recovery_dir(
        run_dir, config, expected_recovered, allow_repair=(config["candidate"] == "redb")
    )
    reasons.extend(recovery_reasons)
    recovery = recovery_data.get("recovery", {})
    rec_proc_reasons, rec_metrics = validate_proc_pair(
        recovery.get("proc_before"),
        recovery.get("proc_after"),
        recovery.get("io_delta"),
        "crash-recovery",
    )
    reasons.extend(rec_proc_reasons)
    metrics.update({
        "expected_recovered": expected_recovered,
        "recovered_messages": recovery_data.get("recovered_count"),
        "ack_batches": len(ack_lines),
        "recovery_open_ns": recovery.get("open_ns"),
        "recovery_integrity_ns": recovery.get("integrity_ns"),
        "recovery_scan_ns": recovery.get("scan_ns"),
        "recovery_storage_ns": (
            (recovery.get("open_ns") or 0)
            + (recovery.get("integrity_ns") or 0)
            + (recovery.get("scan_ns") or 0)
        ),
        "recovery_peak_rss_kb": rec_metrics.get("peak_rss_kb"),
        "recovery_probe_p99_ns": recovery_data.get("recovery_probe_p99_ns"),
        "storage_bytes": recovery.get("storage", {}).get("storage_bytes") if isinstance(recovery.get("storage"), dict) else None,
        "window": window,
        "barrier_batch": barrier,
    })
    result["valid"] = not reasons
    result["status"] = "PASS" if not reasons else "FAIL"
    result["metrics"] = metrics
    return result

def reconcile_run(
    run_dir: Path,
    profiles: dict[str, Any],
    passport: dict[str, Any],
) -> dict[str, Any]:
    config = load_json(run_dir / "config.json")
    profile = config.get("profile")
    expected = profile_config(
        profiles, profile, config["seed"], config["candidate"], config["run"]
    )
    if config.get("mode") == "crash":
        return reconcile_crash(run_dir, config, expected)
    return reconcile_workload(run_dir, config, expected)

def summarize_metrics(run_results: list[dict[str, Any]]) -> dict[str, Any]:
    by_profile: dict[str, Any] = {}
    for result in run_results:
        profile = result["profile"]
        candidate = result["candidate"]
        block = result.get("block")
        profile_bucket = by_profile.setdefault(profile, {})
        candidate_bucket = profile_bucket.setdefault(candidate, {"blocks": []})
        candidate_bucket["blocks"].append({
            "run": result["run"],
            "block": block,
            "seed": result["seed"],
            "status": result["status"],
            "metrics": result["metrics"],
        })
    for profile in by_profile:
        for candidate in by_profile[profile]:
            candidate_bucket = by_profile[profile][candidate]
            blocks = sorted(
                candidate_bucket["blocks"],
                key=lambda item: item["block"] if item["block"] is not None else 0,
            )
            candidate_bucket["blocks"] = blocks
            all_pass = all(block["status"] == "PASS" for block in blocks)
            candidate_bucket["all_pass"] = all_pass
            scalar_metrics = [
                "probe_lookup_p99_ns", "recovery_probe_p99_ns", "commit_durable_p99_ns",
                "recovery_scan_ns", "recovery_storage_ns", "workload_peak_rss_kb",
                "recovery_peak_rss_kb", "storage_bytes", "write_amp_storage",
                "io_write_bytes", "io_write_amp", "maintenance_compaction_ns",
                "snapshot_copy_ns", "snapshot_restore_ns", "expected_recovered",
                "recovered_messages",
            ]
            aggregate: dict[str, Any] = {}
            for metric in scalar_metrics:
                values = [
                    block["metrics"].get(metric)
                    for block in blocks
                    if block["metrics"].get(metric) is not None
                ]
                if values and all(isinstance(v, (int, float)) for v in values):
                    aggregate[metric] = {
                        "n": len(values),
                        "min": min(values),
                        "max": max(values),
                        "values": values,
                    }
                elif values:
                    aggregate[metric] = {"n": len(values), "values": values}
            candidate_bucket["aggregate"] = aggregate
    return by_profile

def paired_effects(
    summary_profiles: dict[str, Any], profile: str, metric: str
) -> list[dict[str, Any]]:
    if profile not in summary_profiles:
        return []
    wal = {b["block"]: b for b in summary_profiles[profile].get("wal_derived", {}).get("blocks", [])}
    redb = {b["block"]: b for b in summary_profiles[profile].get("redb", {}).get("blocks", [])}
    effects = []
    for block in sorted(set(wal) & set(redb)):
        left = wal[block]["metrics"].get(metric)
        right = redb[block]["metrics"].get(metric)
        effects.append({
            "block": block,
            "wal_derived": left,
            "redb": right,
            "redb_minus_wal_derived": None if left is None or right is None else right - left,
        })
    return effects

def decide(summary_profiles: dict[str, Any]) -> dict[str, Any]:
    reasons: list[str] = []
    qualified = {}
    for candidate in CANDIDATES:
        all_pass = True
        for profile in summary_profiles:
            bucket = summary_profiles[profile].get(candidate)
            if not bucket or not bucket.get("blocks"):
                all_pass = False
                reasons.append(f"{candidate}: missing profile {profile}")
            elif not bucket.get("all_pass"):
                all_pass = False
                reasons.append(f"{candidate}: failed run in profile {profile}")
        qualified[candidate] = all_pass
    primary_effects = paired_effects(summary_profiles, "cardinality-4096", "probe_lookup_p99_ns")
    primary_advantage_all = (
        len(primary_effects) == 5
        and all(effect["redb_minus_wal_derived"] is not None for effect in primary_effects)
        and all(effect["redb_minus_wal_derived"] < 0 for effect in primary_effects)
    )
    regress_metrics = (
        "workload_peak_rss_kb",
        "recovery_peak_rss_kb",
        "io_write_bytes",
        "storage_bytes",
        "recovery_storage_ns",
    )
    consistent_regressions: list[dict[str, Any]] = []
    for profile in summary_profiles:
        for metric in regress_metrics:
            effects = paired_effects(summary_profiles, profile, metric)
            values = [e["redb_minus_wal_derived"] for e in effects]
            if len(values) == 5 and all(value is not None and value > 0 for value in values):
                consistent_regressions.append({
                    "profile": profile,
                    "metric": metric,
                    "effects": effects,
                })
    if qualified.get("redb") and not qualified.get("wal_derived"):
        selected = "redb"
        basis = "only redb qualified"
    elif qualified.get("wal_derived") and not qualified.get("redb"):
        selected = "wal_derived"
        basis = "only wal_derived qualified"
    elif not qualified.get("redb") and not qualified.get("wal_derived"):
        selected = "wal_derived"
        basis = "neither candidate fully qualified; retain simpler reference and record failure"
    else:
        if primary_advantage_all and not consistent_regressions:
            selected = "redb"
            basis = "both qualified; redb has consistent primary dedup lookup-tail advantage and no consistent resource regression"
        else:
            selected = "wal_derived"
            basis = (
                "both qualified; redb lacks a consistent primary dedup lookup-tail advantage "
                "in all five paired blocks or shows consistent resource regression; "
                "ties/inconclusive evidence prefer simpler WAL-derived reference"
            )
    return {
        "rule": "ADR-002 (chapter 17): crash/fault correctness first; compare dedup lookup tail, recovery, bounded memory, fsync/write amplification, compaction/snapshot/restore and migration complexity; never insertion throughput alone; ties prefer simpler WAL-derived reference; RocksDB conditional on acceptable native dependency; hybrid optional",
        "qualified": qualified,
        "primary_metric": "probe_lookup_p99_ns",
        "primary_profile": "cardinality-4096",
        "primary_effects": primary_effects,
        "primary_advantage_all_blocks": primary_advantage_all,
        "consistent_resource_regressions": consistent_regressions,
        "selected": selected,
        "basis": basis,
        "reasons": reasons,
    }

def planned_run_ids(profiles: dict[str, Any], passport: dict[str, Any]) -> list[str]:
    return [run["run_id"] for run in planned_runs(profiles, passport)]

def aggregate_evidence(evidence_dir: Path) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    profiles = load_json(evidence_dir / "profiles.json")
    passport = load_json(evidence_dir / "campaign_passport.json")
    runs = planned_runs(profiles, passport)
    verdicts: list[dict[str, Any]] = []
    for run in runs:
        run_dir = evidence_dir / "runs" / run["run_id"]
        if not run_dir.is_dir():
            raise ValueError(f"missing run directory {run['run_id']}")
        verdict = reconcile_run(run_dir, profiles, passport)
        verdict["block"] = run["block"]
        verdict["order_index"] = run["order_index"]
        verdict["run_id"] = run["run_id"]
        verdicts.append(verdict)
    summary_profiles = summarize_metrics(verdicts)
    decision = decide(summary_profiles)
    counts = {
        "planned": len(runs),
        "attempted": len(verdicts),
        "PASS": sum(1 for v in verdicts if v["status"] == "PASS"),
        "FAIL": sum(1 for v in verdicts if v["status"] != "PASS"),
    }
    summary = {
        "schema": SCHEMA,
        "campaign": passport["campaign"],
        "runs": {
            v["run_id"]: {
                "profile": v["profile"],
                "candidate": v["candidate"],
                "mode": v["mode"],
                "seed": v["seed"],
                "block": v["block"],
                "status": v["status"],
                "metrics": v["metrics"],
            }
            for v in verdicts
        },
        "profiles": summary_profiles,
        "counts": counts,
        "decision": decision,
    }
    return summary, verdicts

def seal_evidence(evidence_dir: Path) -> None:
    manifest_files = []
    for path in sorted(evidence_dir.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(evidence_dir).as_posix()
        if rel in ("manifest.json", "checksums.sha256"):
            continue
        manifest_files.append({
            "path": rel,
            "bytes": path.stat().st_size,
            "sha256": sha256_file(path),
        })
    manifest = {
        "schema": SCHEMA,
        "campaign": "m0.1e-storage",
        "generated_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "files": manifest_files,
    }
    (evidence_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    checksum_lines = []
    for path in sorted(evidence_dir.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(evidence_dir).as_posix()
        if rel == "checksums.sha256":
            continue
        checksum_lines.append(f"{sha256_file(path)}  {rel}")
    (evidence_dir / "checksums.sha256").write_text(
        "\n".join(checksum_lines) + "\n", encoding="utf-8"
    )

def verify_evidence(evidence_dir: Path) -> list[str]:
    reasons: list[str] = []
    checksum_path = evidence_dir / "checksums.sha256"
    manifest_path = evidence_dir / "manifest.json"
    if not checksum_path.is_file():
        return ["missing checksums.sha256"]
    if not manifest_path.is_file():
        return ["missing manifest.json"]
    listed: dict[str, str] = {}
    for lineno, line in enumerate(checksum_path.read_text(encoding="utf-8").splitlines(), 1):
        parts = line.split("  ", 1)
        if len(parts) != 2 or len(parts[0]) != 64:
            reasons.append(f"checksums.sha256:{lineno}: malformed")
            continue
        digest, rel = parts
        if rel in listed:
            reasons.append(f"checksums.sha256:{lineno}: duplicate {rel}")
        listed[rel] = digest
    actual_files = {
        path.relative_to(evidence_dir).as_posix()
        for path in evidence_dir.rglob("*")
        if path.is_file() and path.name != "checksums.sha256"
    }
    if set(listed) != actual_files:
        reasons.append(
            f"checksum file set mismatch missing={sorted(actual_files - set(listed))} "
            f"extra={sorted(set(listed) - actual_files)}"
        )
    for rel, digest in listed.items():
        path = evidence_dir / rel
        if not path.is_file():
            continue
        if sha256_file(path) != digest:
            reasons.append(f"checksum mismatch: {rel}")
    try:
        manifest = load_json(manifest_path)
        manifest_paths = set()
        for entry in manifest.get("files", []):
            rel = entry.get("path")
            manifest_paths.add(rel)
            path = evidence_dir / rel
            if not path.is_file():
                reasons.append(f"manifest missing file {rel}")
                continue
            if path.stat().st_size != entry.get("bytes"):
                reasons.append(f"manifest size mismatch {rel}")
            if sha256_file(path) != entry.get("sha256"):
                reasons.append(f"manifest sha mismatch {rel}")
        expected_manifest_paths = actual_files - {"manifest.json"}
        if manifest_paths != expected_manifest_paths:
            reasons.append("manifest file set mismatch")
    except Exception as exc:
        reasons.append(f"manifest.json: {exc}")
    required = (
        "campaign_passport.json", "profiles.json", "environment.json",
        "commands.json", "not-run.json", "summary.json", "verdicts.json",
        "semantic-delta.json", "REPORT.md",
    )
    for name in required:
        if not (evidence_dir / name).is_file():
            reasons.append(f"missing required evidence file {name}")
    if reasons:
        return reasons
    try:
        profiles = load_json(evidence_dir / "profiles.json")
        passport = load_json(evidence_dir / "campaign_passport.json")
        if sha256_file(evidence_dir / "profiles.json") != passport["pins"]["source_files_sha256"]["benchmarks/m0e-profiles.json"]:
            reasons.append("evidence profiles hash differs from passport pin")
        summary, verdicts = aggregate_evidence(evidence_dir)
        stored_summary = load_json(evidence_dir / "summary.json")
        if canonical_json(summary) != canonical_json(stored_summary):
            reasons.append("stored summary.json differs from raw recomputation")
        stored_verdicts = load_json(evidence_dir / "verdicts.json")
        recomputed_by_id = {v["run_id"]: v for v in verdicts}
        if not isinstance(stored_verdicts, dict) or set(stored_verdicts) != set(recomputed_by_id):
            reasons.append("verdicts.json run key set mismatch")
        else:
            for run_id, verdict in recomputed_by_id.items():
                if canonical_json(stored_verdicts[run_id]) != canonical_json(verdict):
                    reasons.append(f"verdict mismatch: {run_id}")
                    if len(reasons) > 20:
                        break
        stored_run_verdict = {}
        for run in planned_runs(profiles, passport):
            path = evidence_dir / "runs" / run["run_id"] / "verdict.json"
            if not path.is_file():
                reasons.append(f"missing run verdict {run['run_id']}")
                continue
            if canonical_json(load_json(path)) != canonical_json(recomputed_by_id[run["run_id"]]):
                reasons.append(f"run verdict file mismatch {run['run_id']}")
        not_run = load_json(evidence_dir / "not-run.json")
        entries = not_run.get("entries")
        if not isinstance(entries, list) or not entries:
            reasons.append("not-run.json has no entries")
        else:
            if not any(entry.get("candidate") == "rocksdb" and entry.get("status") == "NOT_RUN" for entry in entries):
                reasons.append("not-run.json missing rocksdb conditional entry")
        semantic = load_json(evidence_dir / "semantic-delta.json")
        if semantic.get("schema") != SCHEMA or not isinstance(semantic.get("axes"), list) or not semantic["axes"]:
            reasons.append("semantic-delta.json invalid")
    except Exception as exc:
        reasons.append(f"recompute failed: {exc}")
    return reasons

def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=("verify", "reconcile-run"))
    parser.add_argument("--evidence-dir", type=Path)
    parser.add_argument("--run-dir", type=Path)
    args = parser.parse_args()
    if args.command == "verify":
        if not args.evidence_dir:
            parser.error("verify requires --evidence-dir")
        reasons = verify_evidence(args.evidence_dir)
        if reasons:
            print("M0.1e evidence verification FAILED")
            for reason in reasons[:50]:
                print(" -", reason)
            return 1
        print("M0.1e evidence verification PASS")
        return 0
    if not args.run_dir or not args.evidence_dir:
        parser.error("reconcile-run requires --run-dir --evidence-dir")
    profiles = load_json(args.evidence_dir / "profiles.json")
    passport = load_json(args.evidence_dir / "campaign_passport.json")
    verdict = reconcile_run(args.run_dir, profiles, passport)
    print(json.dumps(verdict, indent=2, sort_keys=True))
    return 0 if verdict["status"] == "PASS" else 1

if __name__ == "__main__":
    raise SystemExit(main())
