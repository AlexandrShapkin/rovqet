#!/usr/bin/env python3
"""Boundary regression tests for the M0.1e storage/dedup oracle."""
from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
import m0_common_workload as m0  # noqa: E402
import m0e_oracle as oracle  # noqa: E402

def write_json(path: Path, value) -> None:
    path.write_text(json.dumps(value, sort_keys=True) + "\n", encoding="utf-8")

def write_jsonl(path: Path, events) -> None:
    with path.open("w", encoding="utf-8") as handle:
        for event in events:
            handle.write(json.dumps(event, sort_keys=True) + "\n")

def base_config(candidate: str = "wal_derived", mode: str = "workload") -> dict:
    return {
        "run": "synthetic-run",
        "profile": "synthetic",
        "candidate": candidate,
        "mode": mode,
        "seed": 42,
        "producers": 4,
        "records": 8,
        "payload_bytes": 32,
        "batch_size": 2,
        "lookup_probes": 4,
        "max_outcomes": 100,
        "max_producers": 100,
        "max_segment_bytes": 65536,
        "maintenance": False,
        "snapshot_restore": False,
        "crash_window": None,
        "crash_barrier_batch": None,
    }

def proc_snapshot(rss: int, peak: int, write_bytes: int = 100) -> dict:
    return {
        "io": {
            "rchar": 1000,
            "wchar": 2000,
            "syscr": 10,
            "syscw": 20,
            "read_bytes": 300,
            "write_bytes": write_bytes,
        },
        "stats": {
            "rss_kb": rss,
            "peak_rss_kb": peak,
            "threads": 1,
            "cpu_user_ticks": 1,
            "cpu_system_ticks": 0,
        },
    }

def io_delta(before: dict, after: dict) -> dict:
    return {
        key: after["io"][key] - before["io"][key]
        for key in ("rchar", "wchar", "syscr", "syscw", "read_bytes", "write_bytes")
    }

def lookup_event(
    phase: str, probe_index: int | None, index: int, probe_kind, source_index,
    ns: int, observed: str, offset, expected: str, expected_offset, ok: bool,
) -> dict:
    return {
        "schema": 1,
        "phase": phase,
        "probe": probe_index,
        "index": index,
        "probe_kind": probe_kind,
        "source_index": source_index,
        "ns": ns,
        "observed": observed,
        "offset": offset,
        "expected": expected,
        "expected_offset": expected_offset,
        "ok": ok,
    }

def write_recovery_outputs(
    out_dir: Path,
    config: dict,
    recovered_count: int,
    storage: dict,
    corrupt: str | None = None,
) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    before = proc_snapshot(800, 900, 100)
    after = proc_snapshot(900, 1100, 200)
    if config["candidate"] == "wal_derived":
        ledger = recovered_count * 2
    else:
        ledger = recovered_count + min(config["producers"], recovered_count)
    recovery = {
        "schema": 1,
        "run": config["run"],
        "profile": config["profile"],
        "candidate": config["candidate"],
        "seed": config["seed"],
        "config": config,
        "open_ns": 10,
        "integrity_ns": 5 if config["candidate"] == "redb" else 0,
        "scan_ns": 20,
        "duration_ns": 100,
        "recovered_messages": recovered_count,
        "recovered_records": recovered_count * 2,
        "ledger_checks": ledger,
        "integrity_repaired": False,
        "lookup_probes": config["lookup_probes"] if recovered_count > 0 else 0,
        "probe_mismatches": 0,
        "storage": storage,
        "proc_before": before,
        "proc_after": after,
        "io_delta": io_delta(before, after),
        "baseline_rss_kb": 800,
        "peak_rss_kb": 1100,
    }
    if corrupt == "integrity_repaired":
        recovery["integrity_repaired"] = True
    write_json(out_dir / "recovery.json", recovery)
    recovered = []
    for index in range(recovered_count):
        plan = oracle.message_plan(config, index)
        recovered.append({
            "offset": plan["message_offset"],
            "message_id": plan["message_id"],
            "producer_id": plan["producer_id"],
            "producer_epoch": plan["producer_epoch"],
            "sequence": plan["sequence"],
            "payload_bytes": plan["payload_bytes"],
            "digest": plan["digest"],
        })
    if corrupt == "recovered_digest" and recovered:
        recovered[0]["digest"] = "0" * 64
    if corrupt == "recovered_order" and len(recovered) >= 2:
        recovered[0], recovered[1] = recovered[1], recovered[0]
    write_jsonl(out_dir / "recovered.jsonl", recovered)
    probe_events = []
    if recovered_count > 0:
        for probe_index in range(config["lookup_probes"]):
            probe = oracle.probe_plan(config, probe_index, recovered_count)
            probe_events.append(lookup_event(
                "recovery_probe", probe_index, probe["source_index"], probe["kind"],
                probe["source_index"], 500, probe["expected"], probe["expected_offset"],
                probe["expected"], probe["expected_offset"], True,
            ))
    write_jsonl(out_dir / "recovery_lookups.jsonl", probe_events)

def write_workload_fixture(
    run_dir: Path,
    config: dict,
    corrupt: str | None = None,
    snapshot: bool = False,
    maintenance_values: dict | None = None,
) -> None:
    run_dir.mkdir(parents=True, exist_ok=True)
    write_json(run_dir / "config.json", config)
    storage = {
        "storage_bytes": 1000,
        "file_count": 2 if config["candidate"] == "wal_derived" else 1,
        "segments": 1 if config["candidate"] == "wal_derived" else None,
        "redb_file_bytes": None if config["candidate"] == "wal_derived" else 1000,
    }
    commands = [
        {"name": "workload", "argv": ["m0e-storage", "workload"], "returncode": 0,
         "duration_ns": 1, "stdout_path": "workload.stdout", "stderr_path": "workload.stderr"},
        {"name": "recover", "argv": ["m0e-storage", "recover"], "returncode": 0,
         "duration_ns": 1, "stdout_path": "recover.stdout", "stderr_path": "recover.stderr"},
    ]
    if snapshot:
        commands.append({
            "name": "snapshot_recover", "argv": ["m0e-storage", "recover"], "returncode": 0,
            "duration_ns": 1, "stdout_path": "snapshot_recover.stdout",
            "stderr_path": "snapshot_recover.stderr",
        })
    write_json(run_dir / "process.json", {
        "schema": 1,
        "run_id": config["run"],
        "profile": config["profile"],
        "candidate": config["candidate"],
        "block": 0,
        "seed": config["seed"],
        "commands": commands,
        "crash": None,
    })
    batches = oracle.batch_count(config)
    events = [{
        "schema": 1, "event": "run_start", "at_local_ns": 1,
        "run": config["run"], "profile": config["profile"],
        "candidate": config["candidate"], "mode": config["mode"], "seed": config["seed"],
        "config": config, "open_ns": 5, "start_storage": storage,
    }]
    prepare_values, durable_values, total_values = [], [], []
    for batch in range(batches):
        batch_range = oracle.batch_range(config, batch)
        prepare = 1000 + batch
        durable = 2000 + batch
        total = 3000 + batch
        prepare_values.append(prepare)
        durable_values.append(durable)
        total_values.append(total)
        events.append({
            "schema": 1, "event": "batch_committed", "at_local_ns": 10 + batch,
            "batch": batch, "first_index": batch_range.start, "count": len(batch_range),
            "offset_start": 2 * batch_range.start, "offset_end": 2 * (batch_range.stop - 1),
            "prepare_ns": prepare, "durable_ns": durable, "total_ns": total,
        })
    maintenance = maintenance_values
    events.append({
        "schema": 1, "event": "run_end", "at_local_ns": 99,
        "batches": batches, "messages": config["records"],
        "probes": config["lookup_probes"], "probe_mismatches": 0,
        "maintenance": maintenance, "storage": storage,
    })
    write_jsonl(run_dir / "events.jsonl", events)
    lookups = []
    for index in range(config["records"]):
        ns = 100 + index
        if corrupt == "negative_lookup" and index == 0:
            ns = -1
        lookups.append(lookup_event(
            "ingest", None, index, None, None, ns, "new_expected", None,
            "new_expected", None, True,
        ))
    for probe_index in range(config["lookup_probes"]):
        probe = oracle.probe_plan(config, probe_index, config["records"])
        observed = probe["expected"]
        if corrupt == "probe_conflict" and probe_index == 0:
            observed = "conflict"
        lookups.append(lookup_event(
            "probe", probe_index, probe["source_index"], probe["kind"],
            probe["source_index"], 500 + probe_index, observed, probe["expected_offset"],
            probe["expected"], probe["expected_offset"], True,
        ))
    write_jsonl(run_dir / "lookups.jsonl", lookups)
    before = proc_snapshot(1000, 1100, 100)
    after = proc_snapshot(1200, 1500, 500)
    write_json(run_dir / "result.json", {
        "schema": 1,
        "run": config["run"],
        "profile": config["profile"],
        "candidate": config["candidate"],
        "mode": config["mode"],
        "seed": config["seed"],
        "config": config,
        "open_ns": 5,
        "duration_ns": 500,
        "batches": batches,
        "messages": config["records"],
        "payload_bytes": config["payload_bytes"],
        "logical_message_bytes": config["records"] * config["payload_bytes"],
        "lookup_probes": config["lookup_probes"],
        "probe_mismatches": 0,
        "maintenance": maintenance,
        "start_storage": storage,
        "storage": storage,
        "batch_prepare_ns_total": sum(prepare_values),
        "batch_durable_ns_total": sum(durable_values),
        "batch_total_ns_total": sum(total_values),
        "proc_before": before,
        "proc_after": after,
        "io_delta": io_delta(before, after),
        "baseline_rss_kb": 1000,
        "peak_rss_kb": 1500,
    })
    write_recovery_outputs(run_dir, config, config["records"], storage, corrupt=corrupt)
    if snapshot:
        snapshot_out = run_dir / "snapshot_out"
        write_recovery_outputs(snapshot_out, config, config["records"], storage, corrupt=corrupt)
        if corrupt == "snapshot_mismatch":
            recovered = oracle.load_jsonl(run_dir / "recovered.jsonl")
            recovered[0]["digest"] = "1" * 64
            write_jsonl(snapshot_out / "recovered.jsonl", recovered)
        write_json(run_dir / "snapshot.json", {
            "schema": 1,
            "copy_ns": 50,
            "bytes": storage["storage_bytes"],
            "file_count": storage["file_count"],
            "source_bytes": storage["storage_bytes"],
            "source_file_count": storage["file_count"],
        })

def write_ack_line(run_dir: Path, config: dict, batch: int) -> dict:
    batch_range = oracle.batch_range(config, batch)
    messages = []
    for index in batch_range:
        plan = oracle.message_plan(config, index)
        messages.append({
            "message_id": str(plan["message_id"]),
            "producer_id": str(plan["producer_id"]),
            "producer_epoch": plan["producer_epoch"],
            "sequence": plan["sequence"],
            "message_offset": plan["message_offset"],
            "digest": plan["digest"],
        })
    return {
        "schema": 1,
        "batch": batch,
        "first_index": batch_range.start,
        "count": len(batch_range),
        "messages": messages,
    }

def write_crash_fixture(
    run_dir: Path,
    config: dict,
    window: str,
    barrier: int = 1,
    corrupt: str | None = None,
) -> None:
    config = dict(config)
    config.update({
        "mode": "crash",
        "crash_window": window,
        "crash_barrier_batch": barrier,
        "records": 8,
        "producers": 4,
        "batch_size": 4,
        "lookup_probes": 4,
    })
    run_dir.mkdir(parents=True, exist_ok=True)
    write_json(run_dir / "config.json", config)
    if window == "before_commit":
        recovered_count = oracle.batch_range(config, barrier).start
        ack_batches = list(range(barrier))
    else:
        recovered_count = oracle.batch_range(config, barrier).stop
        ack_batches = list(range(barrier + 1)) if window == "after_ack" else list(range(barrier))
    if corrupt == "missing_target" and window != "before_commit":
        recovered_count = oracle.batch_range(config, barrier).start
    if corrupt == "extra_before" and window == "before_commit":
        recovered_count = oracle.batch_range(config, barrier).stop
    if corrupt == "ack_extra":
        ack_batches = list(range(barrier + 2))
    if corrupt == "missing_ack" and ack_batches:
        ack_batches = ack_batches[:-1]
    write_jsonl(run_dir / "ack.jsonl", [write_ack_line(run_dir, config, b) for b in ack_batches])
    barrier_event = {"event": "barrier", "window": window, "batch": barrier, "message_count": 4}
    write_jsonl(run_dir / "crash_stdout.jsonl", [
        {"event": "commit_start", "batch": 0, "first_index": 0, "count": 4},
        barrier_event,
    ])
    write_json(run_dir / "process.json", {
        "schema": 1,
        "run_id": config["run"],
        "profile": config["profile"],
        "candidate": config["candidate"],
        "block": 0,
        "seed": config["seed"],
        "commands": [
            {"name": "crash-child", "argv": ["m0e-storage", "crash-child"], "returncode": -9,
             "duration_ns": 1, "stdout_path": "crash_stdout.jsonl", "stderr_path": "crash-child.stderr"},
            {"name": "recover", "argv": ["m0e-storage", "recover"], "returncode": 0,
             "duration_ns": 1, "stdout_path": "recover.stdout", "stderr_path": "recover.stderr"},
        ],
        "crash": {
            "window": window,
            "barrier_batch": barrier,
            "barrier_observed": True,
            "killed_by_sigkill": True,
            "returncode": -9,
            "timed_out": False,
        },
    })
    storage = {
        "storage_bytes": 500,
        "file_count": 2,
        "segments": 1,
        "redb_file_bytes": None,
    }
    write_recovery_outputs(run_dir, config, recovered_count, storage, corrupt=corrupt)

def synthetic_summary(redb_better_probe: bool = False, wal_faster: bool = False) -> dict:
    profiles = {}
    for profile in ("cardinality-4096", "flush-batch-64"):
        profiles[profile] = {}
        for candidate in ("wal_derived", "redb"):
            blocks = []
            for block in range(5):
                probe = 1000 if candidate == "wal_derived" else (500 if redb_better_probe else 1500)
                metrics = {
                    "probe_lookup_p99_ns": probe,
                    "workload_peak_rss_kb": 1000 if candidate == "wal_derived" else 900,
                    "recovery_peak_rss_kb": 1000 if candidate == "wal_derived" else 900,
                    "io_write_bytes": 10000,
                    "storage_bytes": 5000,
                    "recovery_storage_ns": 1000,
                }
                if wal_faster:
                    metrics["probe_lookup_p99_ns"] = 100
                blocks.append({
                    "run": f"{profile}-{candidate}-b{block}", "block": block,
                    "seed": 42, "status": "PASS", "metrics": metrics,
                })
            profiles[profile][candidate] = {"blocks": blocks, "all_pass": True}
    return profiles

class M0eOracleTests(unittest.TestCase):
    def test_planned_runs_order_and_count(self):
        profiles = oracle.load_json(SCRIPT_DIR / "m0e-profiles.json")
        passport = {"expected_runs": 100}
        runs = oracle.planned_runs(profiles, passport)
        self.assertEqual(len(runs), 100)
        self.assertEqual(runs[0]["candidate"], "wal_derived")
        self.assertEqual(runs[1]["candidate"], "redb")
        self.assertEqual(runs[2]["candidate"], "redb")
        self.assertEqual(runs[3]["candidate"], "wal_derived")
        self.assertEqual(len({run["run_id"] for run in runs}), 100)
        self.assertEqual(runs[0]["profile"], "cardinality-64")
        self.assertEqual(runs[-1]["profile"], "crash-after-ack")

    def test_deterministic_trace_and_probe_plan(self):
        config = base_config()
        message = oracle.message_plan(config, 5)
        self.assertEqual(message["producer_index"], 1)
        self.assertEqual(message["producer_id"], 1001)
        self.assertEqual(message["sequence"], 1)
        self.assertEqual(message["message_offset"], 10)
        body = m0.payload(42, 5, 1, 32)
        self.assertEqual(message["digest"], m0.digest(body))
        self.assertEqual(oracle.batch_count(config), 4)
        self.assertEqual(list(oracle.batch_range(config, 3)), [6, 7])
        for probe_index, kind in enumerate(("duplicate", "conflict", "gap", "fenced")):
            probe = oracle.probe_plan(config, probe_index, 8)
            self.assertEqual(probe["kind"], kind)
            if kind == "duplicate":
                self.assertEqual(probe["expected_offset"], 2 * probe["source_index"])
            else:
                self.assertIsNone(probe["expected_offset"])
        with self.assertRaises(ValueError):
            oracle.probe_plan(config, 4, 8)

    def test_quantile_summary_nearest_rank(self):
        summary = oracle.quantile_summary(list(range(1, 1001)))
        self.assertEqual(summary["p50"], 500)
        self.assertEqual(summary["p95"], 950)
        self.assertEqual(summary["p99"], 990)
        self.assertEqual(summary["p99_9"], 999)
        self.assertEqual(oracle.quantile_summary([]), {"n": 0})
        with self.assertRaises(ValueError):
            oracle.quantile_summary([1, -1])

    def test_workload_fixture_passes_and_corruptions_fail(self):
        for candidate in ("wal_derived", "redb"):
            with self.subTest(candidate=candidate):
                with tempfile.TemporaryDirectory() as tmp:
                    run_dir = Path(tmp) / "run"
                    config = base_config(candidate)
                    write_workload_fixture(run_dir, config)
                    verdict = oracle.reconcile_workload(run_dir, config, config)
                    self.assertEqual(verdict["status"], "PASS", verdict["reasons"])
                    self.assertEqual(verdict["metrics"]["probe_lookup_p99_ns"], 503)
        for corruption in (
            "recovered_digest", "recovered_order", "negative_lookup", "probe_conflict",
            "integrity_repaired",
        ):
            with self.subTest(corruption=corruption):
                with tempfile.TemporaryDirectory() as tmp:
                    run_dir = Path(tmp) / "run"
                    config = base_config("redb")
                    write_workload_fixture(run_dir, config, corrupt=corruption)
                    verdict = oracle.reconcile_workload(run_dir, config, config)
                    self.assertEqual(verdict["status"], "FAIL")

    def test_snapshot_and_maintenance_verification(self):
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp) / "run"
            config = base_config("wal_derived")
            config["profile"] = "maintenance"
            config["maintenance"] = True
            config["snapshot_restore"] = True
            maintenance = {
                "compaction_supported": False,
                "compaction_note": "none",
                "compaction_ns": None,
                "compacted": None,
                "bytes_before": 1000,
                "bytes_after": 1000,
                "segments_before": 3,
                "segments_after": 3,
            }
            write_workload_fixture(run_dir, config, snapshot=True, maintenance_values=maintenance)
            verdict = oracle.reconcile_workload(run_dir, config, config)
            self.assertEqual(verdict["status"], "PASS", verdict["reasons"])
            self.assertEqual(verdict["metrics"]["snapshot_copy_ns"], 50)
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp) / "run"
            config = base_config("redb")
            config["maintenance"] = True
            config["snapshot_restore"] = True
            maintenance = {
                "compaction_supported": True,
                "compaction_note": "balanced",
                "compaction_ns": 123,
                "compacted": False,
                "bytes_before": 1000,
                "bytes_after": 1000,
                "segments_before": None,
                "segments_after": None,
            }
            write_workload_fixture(
                run_dir, config, corrupt="snapshot_mismatch",
                snapshot=True, maintenance_values=maintenance,
            )
            verdict = oracle.reconcile_workload(run_dir, config, config)
            self.assertEqual(verdict["status"], "FAIL")

    def test_crash_windows_and_negative_cases(self):
        for window in oracle.CRASH_WINDOWS:
            for candidate in ("wal_derived", "redb"):
                with self.subTest(window=window, candidate=candidate):
                    with tempfile.TemporaryDirectory() as tmp:
                        run_dir = Path(tmp) / "run"
                        write_crash_fixture(run_dir, base_config(candidate), window)
                        config = oracle.load_json(run_dir / "config.json")
                        verdict = oracle.reconcile_crash(run_dir, config, config)
                        self.assertEqual(verdict["status"], "PASS", verdict["reasons"])
        for window, corruption in (
            ("before_commit", "extra_before"),
            ("after_commit_before_ack", "missing_target"),
            ("after_ack", "missing_target"),
            ("after_ack", "ack_extra"),
            ("before_commit", "missing_ack"),
        ):
            with self.subTest(window=window, corruption=corruption):
                with tempfile.TemporaryDirectory() as tmp:
                    run_dir = Path(tmp) / "run"
                    write_crash_fixture(
                        run_dir, base_config(), window, corrupt=corruption
                    )
                    config = oracle.load_json(run_dir / "config.json")
                    verdict = oracle.reconcile_crash(run_dir, config, config)
                    self.assertEqual(verdict["status"], "FAIL")

    def test_decision_rule_ties_prefer_simpled_wal_and_redb_requires_advantage(self):
        decision = oracle.decide(synthetic_summary(redb_better_probe=False))
        self.assertEqual(decision["selected"], "wal_derived")
        decision = oracle.decide(synthetic_summary(redb_better_probe=True))
        self.assertEqual(decision["selected"], "redb")
        summary = synthetic_summary(redb_better_probe=True)
        summary["cardinality-4096"]["redb"]["blocks"][0]["status"] = "FAIL"
        summary["cardinality-4096"]["redb"]["all_pass"] = False
        decision = oracle.decide(summary)
        self.assertEqual(decision["selected"], "wal_derived")

    def test_summarize_metrics_aggregates_every_candidate(self):
        results = []
        for profile in ("p1", "p2"):
            for candidate in ("wal_derived", "redb"):
                for block in range(2):
                    results.append({
                        "run": f"{profile}-{candidate}-b{block}",
                        "profile": profile,
                        "candidate": candidate,
                        "block": block,
                        "seed": 42,
                        "status": "PASS",
                        "metrics": {"probe_lookup_p99_ns": 100 + block},
                    })
        summary = oracle.summarize_metrics(results)
        for profile in ("p1", "p2"):
            for candidate in ("wal_derived", "redb"):
                bucket = summary[profile][candidate]
                self.assertTrue(bucket["all_pass"])
                self.assertEqual(bucket["aggregate"]["probe_lookup_p99_ns"]["values"], [100, 101])

    def test_seal_manifest_and_checksum_detects_tamper(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "a.txt").write_text("alpha\n", encoding="utf-8")
            oracle.seal_evidence(root)
            checksums = (root / "checksums.sha256").read_text(encoding="utf-8")
            self.assertIn("a.txt", checksums)
            self.assertIn("manifest.json", checksums)
            manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
            self.assertEqual([entry["path"] for entry in manifest["files"]], ["a.txt"])
            (root / "a.txt").write_text("tampered\n", encoding="utf-8")
            reasons = oracle.verify_evidence(root)
            self.assertTrue(any("checksum mismatch" in reason for reason in reasons))

if __name__ == "__main__":
    unittest.main()
