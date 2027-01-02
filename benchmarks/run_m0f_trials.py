#!/usr/bin/env python3
"""Frozen M0.1f M0-C trial runner.

Runs the preregistered isolated testkit trials in frozen order, retains raw JSONL
events plus per-run commands/configs, reconciles independently through m0f_oracle,
writes summary/verdicts/report and seals the evidence archive.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(Path(__file__).resolve().parent))
import m0f_oracle as oracle  # noqa: E402

PROFILES_DEFAULT = ROOT / "benchmarks/m0f-profiles.json"
PASSPORT_DEFAULT = ROOT / "benchmarks/m0f-passport.json"
CALIBRATION_DEFAULT = ROOT / "benchmarks/m0f-calibration.json"
BIN_DEFAULT = ROOT / "target/release/m0f-trial"


def sha256_file(path: Path) -> str:
    return oracle.sha256_file(path)


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def git_state() -> dict[str, Any]:
    def run(*args: str) -> str:
        try:
            return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True, timeout=10).stdout.strip()
        except Exception:
            return ""
    return {
        "head": run("rev-parse", "HEAD"),
        "branch": run("rev-parse", "--abbrev-ref", "HEAD"),
        "dirty": bool(run("status", "--porcelain")),
        "status_porcelain": run("status", "--porcelain").splitlines(),
    }


def mount_info(target: Path) -> dict[str, str]:
    target_str = str(target.resolve())
    best = {"mount": "", "fstype": "UNKNOWN", "source": "UNKNOWN"}
    best_len = -1
    try:
        for line in Path("/proc/self/mountinfo").read_text(encoding="utf-8").splitlines():
            pre, _, post = line.partition(" - ")
            left = pre.split()
            right = post.split()
            if len(left) < 5 or len(right) < 2:
                continue
            mount = left[4]
            if target_str == mount or target_str.startswith(mount.rstrip("/") + "/"):
                if len(mount) > best_len:
                    best_len = len(mount)
                    best = {"mount": mount, "fstype": right[0], "source": right[1]}
    except Exception:
        pass
    return best


def host_environment(scratch_root: Path, binary: Path) -> dict[str, Any]:
    memory_kb = None
    try:
        for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
            if line.startswith("MemTotal:"):
                memory_kb = int(line.split()[1])
                break
    except Exception:
        pass
    rustc = ""
    try:
        rustc = subprocess.run(["rustc", "--version"], capture_output=True, text=True, timeout=10).stdout.strip()
    except Exception:
        pass
    try:
        loadavg = Path("/proc/loadavg").read_text(encoding="utf-8").strip()
    except Exception:
        loadavg = None
    return {
        "platform": platform.platform(),
        "python": platform.python_version(),
        "cpu_count": os.cpu_count(),
        "memory_kb": memory_kb,
        "rustc": rustc,
        "loadavg_before": loadavg,
        "scratch": mount_info(scratch_root),
        "clock": "monotonic per-process origin; wall UTC timestamps for archive metadata only; no cross-host clock subtraction",
        "uid": os.getuid(),
        "hostname": platform.node(),
        "binary": {"path": str(binary), "sha256": sha256_file(binary)},
    }


def verify_static(
    passport: dict[str, Any],
    profiles: dict[str, Any],
    calibration: dict[str, Any],
    profiles_path: Path,
    calibration_path: Path,
    binary: Path,
) -> None:
    if passport.get("campaign") != oracle.CAMPAIGN or passport.get("schema") != oracle.SCHEMA:
        raise SystemExit("passport campaign/schema mismatch")
    if passport.get("state") != "FROZEN_BEFORE_COMPARATIVE_MEASUREMENTS":
        raise SystemExit("passport is not in frozen state")
    pins = passport["pins"]
    if sha256_file(profiles_path) != pins["profiles_sha256"]:
        raise SystemExit("frozen profiles hash differs from passport pin")
    if sha256_file(calibration_path) != pins["calibration_sha256"]:
        raise SystemExit("calibration hash differs from passport pin")
    if sha256_file(binary) != pins["m0f_binary_sha256"]:
        raise SystemExit("m0f-trial binary hash differs from passport pin")
    for rel, digest in pins["source_files_sha256"].items():
        path = ROOT / rel
        if not path.is_file():
            raise SystemExit(f"pinned source file missing: {rel}")
        if sha256_file(path) != digest:
            raise SystemExit(f"pinned source file hash differs: {rel}")
    for key, rel in pins.get("frozen_methodology_files", {}).items():
        path = ROOT / rel
        if sha256_file(path) != pins["frozen_methodology_hashes"][key]:
            raise SystemExit(f"frozen methodology hash differs: {rel}")
    if profiles["profile_order"] != passport["profile_order"]:
        raise SystemExit("profile order differs between frozen files")
    runs = oracle.planned_runs(profiles, passport)
    if len(runs) != passport["expected_runs"]:
        raise SystemExit("planned run count differs")
    if profiles["calibration"]["measured_capacity_per_sec"] != calibration["measured_capacity_per_sec"]:
        raise SystemExit("profiles calibration capacity differs from calibration file")
    if profiles["experiment_defaults"]["scheduler"]["service_spin_iters"] != calibration["service_spin_iters"]:
        raise SystemExit("profiles spin iters differ from calibration file")


def build_not_run(environment: dict[str, Any]) -> dict[str, Any]:
    entries = [
        {"id": "H1-separate-generator-multi-host", "status": "NOT_RUN", "reason": "isolated single-host testkit spike only; no H1 separate-generator lab"},
        {"id": "physical-NIC-headroom", "status": "UNKNOWN", "reason": "in-process/loopback trials; physical NIC attribution unavailable"},
        {"id": "hardware-power-loss", "status": "NOT_RUN", "reason": "no power controller or hardware flush-honesty campaign; process/SIGKILL evidence not claimed"},
        {"id": "production-auth-mTLS-JWT-ACL", "status": "NOT_RUN", "reason": "development profile loopback only; production security deferred by MVP"},
        {"id": "q2-per-group-fsync-count", "status": "UNKNOWN", "reason": "OpenRaft adapter does not expose per-group fsync counters; commit latency and stored/write bytes are measured"},
        {"id": "q1-production-shared-wal-migration", "status": "NOT_RUN", "reason": "testkit-only multi-partition shard adapter over the existing single-partition WAL; production grouping seam/migration not ported"},
        {"id": "wal-physical-retention-deletion", "status": "UNSUPPORTED", "reason": "existing WAL exposes no in-place segment deletion/compaction; logical retention isolation checked in testkit metadata only"},
        {"id": "on-wire-broker-CONTROL-path", "status": "NOT_RUN", "reason": "CONTROL probe is an in-process thread-channel wakeup probe, not broker socket CONTROL traffic"},
        {"id": "hot-single-key-placement-balancing", "status": "UNSUPPORTED", "reason": "placement chooses one owner per logical partition; hot single-key load requires per-partition quotas/isolation, not partition split"},
        {"id": "VAL-01-TEST-016-held-out-V1-V5", "status": "NOT_RUN", "reason": "exploratory M0-C only; frozen holdouts and final acceptance untouched"},
    ]
    return {
        "schema": oracle.SCHEMA,
        "campaign": oracle.CAMPAIGN,
        "host": environment["platform"],
        "entries": entries,
    }


def build_semantic_delta() -> dict[str, Any]:
    axes = [
        {"adr": "ADR-003", "axis": "service/send semantics", "classification": "LIMITED", "note": "synthetic bounded service quantum and queue, not broker wire, ACK, TLS or fan-out"},
        {"adr": "ADR-003", "axis": "admission and CONTROL reserve", "classification": "EQUIVALENT", "note": "identical bounded admission check and CONTROL reserve applied to every candidate"},
        {"adr": "ADR-003", "axis": "queue/fairness accounting", "classification": "LIMITED", "note": "raw enqueue/dequeue timestamps and BULK admission/served accounting; wall-clock single host"},
        {"adr": "ADR-004", "axis": "membership authority and fencing", "classification": "EQUIVALENT", "note": "desired placement proposals only; committed snapshots installed/validated through rovqet-control and decisions use owner-aware routing"},
        {"adr": "ADR-004", "axis": "metadata consensus network mutation", "classification": "LIMITED", "note": "in-process membership mutation loop with real snapshot validation/install; not multi-node metadata Raft network campaign"},
        {"adr": "ADR-004", "axis": "hot-key load balancing", "classification": "UNSUPPORTED", "note": "placement assigns a logical partition to one owner; no intra-partition split"},
        {"adr": "ADR-005", "axis": "Q1 local durability", "classification": "LIMITED", "note": "real rovqet-wal append/sync/recovery on ext4 scratch with testkit-only multi-partition adapter; production grouping seam not changed"},
        {"adr": "ADR-005", "axis": "Q2 RF=3 quorum semantics", "classification": "LIMITED", "note": "real rovqet-consensus OpenRaft RF=3 in-process loopback voters; no multi-host failure domain/power loss"},
        {"adr": "ADR-005", "axis": "per-group fsync count", "classification": "UNKNOWN", "note": "not exposed by consensus adapter; commit latency and IO/stored bytes measured"},
        {"adr": "ADR-005", "axis": "retention/tenant isolation", "classification": "LIMITED", "note": "per-partition logical offsets/retention floors verified in testkit metadata; physical WAL segment deletion unsupported"},
        {"adr": "ADR-001/002", "axis": "transport/storage decisions", "classification": "UNKNOWN", "note": "outside M0.1f scope; frozen evidence and ADRs untouched"},
    ]
    return {
        "schema": oracle.SCHEMA,
        "campaign": oracle.CAMPAIGN,
        "classification_legend": ["EQUIVALENT", "LIMITED", "UNSUPPORTED", "UNKNOWN"],
        "axes": axes,
    }


def run_process(command: list[str], cwd: Path, timeout_s: float, stdout_path: Path, stderr_path: Path) -> dict[str, Any]:
    stdout_path.parent.mkdir(parents=True, exist_ok=True)
    start = time.monotonic_ns()
    timed_out = False
    with stdout_path.open("w", encoding="utf-8") as out_f, stderr_path.open("w", encoding="utf-8") as err_f:
        try:
            completed = subprocess.run(command, cwd=cwd, stdout=out_f, stderr=err_f, timeout=timeout_s, check=False)
            returncode = completed.returncode
        except subprocess.TimeoutExpired:
            timed_out = True
            returncode = -1
        except Exception as exc:
            err_f.write(f"runner exception: {exc}\n")
            returncode = -2
    wall_ns = time.monotonic_ns() - start
    return {
        "returncode": returncode,
        "timed_out": timed_out,
        "wall_ns": wall_ns,
        "stdout": stdout_path.name,
        "stderr": stderr_path.name,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--evidence-dir", type=Path, required=True)
    parser.add_argument("--profiles", type=Path, default=PROFILES_DEFAULT)
    parser.add_argument("--passport", type=Path, default=PASSPORT_DEFAULT)
    parser.add_argument("--calibration", type=Path, default=CALIBRATION_DEFAULT)
    parser.add_argument("--binary", type=Path, default=BIN_DEFAULT)
    parser.add_argument("--timeout-s", type=float, default=90.0)
    args = parser.parse_args()
    evidence_dir: Path = args.evidence_dir.resolve()
    if evidence_dir.exists() and any(evidence_dir.iterdir()):
        raise SystemExit(f"refusing to overwrite non-empty evidence directory {evidence_dir}")
    evidence_dir.mkdir(parents=True, exist_ok=True)
    profiles_path = args.profiles.resolve()
    passport_path = args.passport.resolve()
    calibration_path = args.calibration.resolve()
    binary = args.binary.resolve()
    profiles = oracle.load_json(profiles_path)
    passport = oracle.load_json(passport_path)
    calibration = oracle.load_json(calibration_path)
    verify_static(passport, profiles, calibration, profiles_path, calibration_path, binary)
    # Copy frozen inputs verbatim (never re-serialize; packaging hash checks depend on bytes).
    shutil.copyfile(profiles_path, evidence_dir / "profiles.json")
    shutil.copyfile(passport_path, evidence_dir / "campaign_passport.json")
    shutil.copyfile(calibration_path, evidence_dir / "calibration.json")
    scratch_parent = Path("/var/tmp")
    scratch_root = Path(tempfile.mkdtemp(prefix="rovqet-m0f-work-", dir=str(scratch_parent)))
    environment = host_environment(scratch_root, binary)
    environment["campaign_started_utc"] = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    environment["git"] = git_state()
    write_json(evidence_dir / "environment.json", environment)
    write_json(evidence_dir / "not-run.json", build_not_run(environment))
    write_json(evidence_dir / "semantic-delta.json", build_semantic_delta())
    runs = oracle.planned_runs(profiles, passport)
    commands: list[dict[str, Any]] = []
    print(f"m0.1f: {len(runs)} planned runs; scratch={scratch_root}", flush=True)
    completed_runs = 0
    failed_steps = 0
    try:
        for index, run in enumerate(runs):
            run_id = run["run_id"]
            run_dir = evidence_dir / "runs" / run_id
            run_dir.mkdir(parents=True, exist_ok=True)
            config_path = run_dir / "config.json"
            config_path.write_text(json.dumps(run["config"], indent=2, sort_keys=True) + "\n", encoding="utf-8")
            data_dir = scratch_root / run_id
            if data_dir.exists():
                shutil.rmtree(data_dir)
            data_dir.mkdir(parents=True, exist_ok=True)
            steps: list[tuple[str, list[str]]] = []
            experiment = run["experiment"]
            if experiment in ("scheduler", "placement"):
                steps.append((experiment, [str(binary), experiment, "--config", str(config_path), "--out", str(run_dir / "events.jsonl")]))
            elif experiment == "grouping":
                layer = run["settings"]["layer"]
                steps.append((layer, [str(binary), layer, "--config", str(config_path), "--data-dir", str(data_dir), "--out", str(run_dir / "events.jsonl")]))
                if run["settings"]["mode"] == "recovery_retention":
                    steps.append(("q1-recover", [str(binary), "q1-recover", "--config", str(config_path), "--data-dir", str(data_dir), "--out", str(run_dir / "recover.jsonl")]))
            else:
                raise SystemExit(f"unknown experiment {experiment}")
            run_ok = True
            for step_name, command in steps:
                stdout_path = run_dir / f"stdout.{step_name}.txt"
                stderr_path = run_dir / f"stderr.{step_name}.txt"
                result = run_process(command, ROOT, args.timeout_s, stdout_path, stderr_path)
                entry = {
                    "run_id": run_id,
                    "profile": run["profile"],
                    "candidate": run["candidate"],
                    "step": step_name,
                    "command": command,
                    "cwd": str(ROOT),
                    "config_sha256": sha256_file(config_path),
                    "events_sha256_after": sha256_file(run_dir / "events.jsonl") if (run_dir / "events.jsonl").is_file() else None,
                    "scratch_data_dir": str(data_dir),
                    **result,
                }
                commands.append(entry)
                if result["returncode"] != 0:
                    run_ok = False
                    failed_steps += 1
                    break
            shutil.rmtree(data_dir, ignore_errors=True)
            completed_runs += 1
            if (index + 1) % 10 == 0 or index + 1 == len(runs) or not run_ok:
                print(f"m0.1f: {index + 1}/{len(runs)} attempted; last={run_id} ok={run_ok} failed_steps={failed_steps}", flush=True)
    finally:
        write_json(evidence_dir / "commands.json", {"schema": oracle.SCHEMA, "campaign": oracle.CAMPAIGN, "commands": commands})
        environment["campaign_finished_utc"] = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        write_json(evidence_dir / "environment.json", environment)
        summary, verdicts = oracle.aggregate_evidence(evidence_dir, profiles, passport)
        verdicts_by_id = {v["run_id"]: v for v in verdicts}
        for run in runs:
            verdict = verdicts_by_id[run["run_id"]]
            write_json(evidence_dir / "runs" / run["run_id"] / "verdict.json", verdict)
        write_json(evidence_dir / "verdicts.json", verdicts_by_id)
        write_json(evidence_dir / "summary.json", summary)
        (evidence_dir / "REPORT.md").write_text(
            oracle.render_report(summary, verdicts, passport, profiles, environment), encoding="utf-8"
        )
        oracle.seal_evidence(evidence_dir)
        shutil.rmtree(scratch_root, ignore_errors=True)
    counts = summary["counts"]
    print(f"m0.1f: planned={counts['planned']} pass={counts['pass']} fail={counts['fail']} attempted={completed_runs} failed_steps={failed_steps}", flush=True)
    print(f"m0.1f decisions: ADR-003={summary['decisions']['adr_003']['chosen']} ADR-004={summary['decisions']['adr_004']['chosen']} ADR-005-Q1={summary['decisions']['adr_005']['adr_005_q1']['chosen']} ADR-005-Q2={summary['decisions']['adr_005']['adr_005_q2']['chosen']}", flush=True)
    return 0 if counts["fail"] == 0 and failed_steps == 0 else 3


if __name__ == "__main__":
    sys.exit(main())
