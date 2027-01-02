#!/usr/bin/env python3
"""Run the isolated M0.1e storage/dedup spike.

The campaign passport is frozen and verified before any run. Every planned
workload, recovery and crash run uses a fresh process and disposable scratch
directory. All attempts, failures and raw journals are preserved; inaccessible
candidates are explicit NOT_RUN.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import platform
import queue
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
ROOT = SCRIPT_DIR.parent
sys.path.insert(0, str(SCRIPT_DIR))
import m0e_oracle as oracle  # noqa: E402

BIN_DEFAULT = ROOT / "target/release/m0e-storage"
PROFILES_DEFAULT = ROOT / "benchmarks/m0e-profiles.json"
PASSPORT_DEFAULT = ROOT / "benchmarks/m0e-passport.json"
# /tmp is tmpfs on this host; durability/fsync evidence needs the disk-backed ext4
# mount. Scratch lives outside the source tree and is removed by the runner.
SCRATCH_ROOT = Path("/var/tmp/rovqet-m0e-work")

def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()

def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")

def write_jsonl(path: Path, events: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for event in events:
            handle.write(json.dumps(event, sort_keys=True, separators=(",", ":")) + "\n")

def display_path(path: Path) -> str:
    try:
        return str(path.resolve().relative_to(ROOT.resolve()))
    except ValueError:
        return str(path)

def git_state() -> dict[str, Any]:
    def git(*args: str) -> str:
        run = subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True)
        return run.stdout.strip() if run.returncode == 0 else "UNAVAILABLE"
    tracked = git("status", "--short", "--untracked-files=no")
    return {
        "head": git("rev-parse", "HEAD"),
        "branch": git("rev-parse", "--abbrev-ref", "HEAD"),
        "status_short": tracked,
        "dirty": bool(tracked),
        "untracked_count": len(git("ls-files", "--others", "--exclude-standard").splitlines()),
    }

def mount_info(path: Path) -> dict[str, str]:
    target = str(path.resolve())
    best: tuple[int, dict[str, str]] | None = None
    try:
        for line in Path("/proc/mounts").read_text(encoding="utf-8").splitlines():
            parts = line.split()
            if len(parts) < 4:
                continue
            mount_point = parts[1]
            if target == mount_point or target.startswith(mount_point.rstrip("/") + "/"):
                info = {"device": parts[0], "mount_point": mount_point, "fstype": parts[2], "options": parts[3]}
                if best is None or len(mount_point) > best[0]:
                    best = (len(mount_point), info)
    except OSError:
        pass
    return best[1] if best else {"device": "UNKNOWN", "mount_point": "UNKNOWN", "fstype": "UNKNOWN", "options": "UNKNOWN"}

def read_optional(path: str) -> str:
    try:
        return Path(path).read_text(encoding="utf-8", errors="replace").strip()
    except OSError:
        return "UNAVAILABLE"

def host_environment(binary: Path) -> dict[str, Any]:
    cpu_model = "UNKNOWN"
    for line in read_optional("/proc/cpuinfo").splitlines():
        if line.startswith("model name"):
            cpu_model = line.split(":", 1)[1].strip()
            break
    memory_total_kb = None
    for line in read_optional("/proc/meminfo").splitlines():
        if line.startswith("MemTotal:"):
            parts = line.split()
            if len(parts) >= 2 and parts[1].isdigit():
                memory_total_kb = int(parts[1])
            break
    rustc = subprocess.run(["rustc", "--version"], capture_output=True, text=True)
    return {
        "schema": 1,
        "campaign": "m0.1e-storage",
        "captured_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "git": git_state(),
        "platform": platform.platform(),
        "uname": dict(platform.uname()._asdict()),
        "python": sys.version,
        "cpu_count": os.cpu_count(),
        "cpu_model": cpu_model,
        "memory_total_kb": memory_total_kb,
        "loadavg_before": read_optional("/proc/loadavg"),
        "rustc": rustc.stdout.strip() if rustc.returncode == 0 else "UNAVAILABLE",
        "binary": {"path": display_path(binary), "sha256": sha256_file(binary), "bytes": binary.stat().st_size},
        "scratch_root": str(SCRATCH_ROOT),
        "scratch_mount": mount_info(SCRATCH_ROOT),
        "evidence_mount": mount_info(ROOT / "benchmarks/evidence"),
        "governor": read_optional("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"),
        "redb_candidate_version": "5.0.1",
        "redb_dependency_kind": "pure Rust crate (no native/C++ dependency)",
    }

def verify_passport_static(
    passport: dict[str, Any],
    passport_path: Path,
    profiles: dict[str, Any],
    profiles_path: Path,
    binary: Path,
) -> None:
    if passport.get("campaign") != "m0.1e-storage":
        raise RuntimeError("passport campaign mismatch")
    if passport.get("state") != "FROZEN_BEFORE_COMPARATIVE_MEASUREMENTS":
        raise RuntimeError("passport is not frozen before comparative measurements")
    if not isinstance(passport.get("frozen_utc"), str) or not passport["frozen_utc"]:
        raise RuntimeError("passport missing frozen_utc")
    pins = passport.get("pins", {})
    if passports_profiles := pins.get("profiles_sha256"):
        if sha256_file(profiles_path) != passports_profiles:
            raise RuntimeError("profiles SHA-256 differs from frozen passport")
    for rel, expected in pins.get("source_files_sha256", {}).items():
        path = ROOT / rel
        if not path.is_file():
            raise RuntimeError(f"pinned source missing: {rel}")
        actual = sha256_file(path)
        if actual != expected:
            raise RuntimeError(f"pinned source hash mismatch: {rel} ({actual} != {expected})")
    if not binary.is_file():
        raise RuntimeError(f"missing binary {binary}")
    if sha256_file(binary) != pins.get("m0e_binary_sha256"):
        raise RuntimeError("binary SHA-256 differs from frozen passport")
    if pins.get("m0e_binary_path") != display_path(binary):
        raise RuntimeError("binary path differs from frozen passport")
    if pins.get("profiles_sha256") != sha256_file(profiles_path):
        raise RuntimeError("profiles pin missing or mismatched")
    if profiles.get("profile_order") != passport.get("profile_order"):
        raise RuntimeError("profile order differs from frozen passport")
    if profiles.get("candidates") != passport.get("candidates"):
        raise RuntimeError("candidate list differs from frozen passport")
    planned = oracle.planned_runs(profiles, passport)
    if len(planned) != passport.get("expected_runs"):
        raise RuntimeError("planned run count differs from passport")

def run_process(
    argv: list[str],
    stdout_path: Path,
    stderr_path: Path,
    timeout_s: float,
) -> dict[str, Any]:
    started = time.monotonic_ns()
    timed_out = False
    with stdout_path.open("wb") as stdout, stderr_path.open("wb") as stderr:
        try:
            completed = subprocess.run(
                argv,
                cwd=ROOT,
                stdout=stdout,
                stderr=stderr,
                timeout=timeout_s,
                check=False,
            )
            returncode = completed.returncode
        except subprocess.TimeoutExpired:
            timed_out = True
            returncode = None
    return {
        "argv": argv,
        "returncode": returncode,
        "timed_out": timed_out,
        "duration_ns": time.monotonic_ns() - started,
        "stdout_path": display_path(stdout_path),
        "stderr_path": display_path(stderr_path),
    }

def run_crash_child(
    argv: list[str],
    stdout_path: Path,
    stderr_path: Path,
    timeout_s: float,
) -> tuple[dict[str, Any], dict[str, Any]]:
    started = time.monotonic_ns()
    lines: list[str] = []
    barrier_event = None
    barrier_observed = False
    timed_out = False
    with stderr_path.open("wb") as stderr:
        proc = subprocess.Popen(
            argv,
            cwd=ROOT,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=stderr,
            text=True,
            bufsize=1,
        )
        line_queue: queue.Queue[str | None] = queue.Queue()

        def reader() -> None:
            try:
                assert proc.stdout is not None
                for line in proc.stdout:
                    line_queue.put(line)
            finally:
                line_queue.put(None)

        thread = threading.Thread(target=reader, daemon=True)
        thread.start()
        deadline = time.monotonic() + timeout_s
        stream_done = False
        try:
            while not stream_done:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    timed_out = True
                    proc.kill()
                    break
                try:
                    line = line_queue.get(timeout=min(remaining, 0.5))
                except queue.Empty:
                    if proc.poll() is not None:
                        try:
                            line = line_queue.get(timeout=1.0)
                        except queue.Empty:
                            break
                    else:
                        continue
                if line is None:
                    stream_done = True
                    break
                lines.append(line if line.endswith("\n") else line + "\n")
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    event = None
                if isinstance(event, dict) and event.get("event") == "barrier":
                    barrier_observed = True
                    barrier_event = event
                    proc.kill()
                    break
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                timed_out = True
                proc.kill()
                proc.wait(timeout=5)
            drain_until = time.monotonic() + 2.0
            while not stream_done and time.monotonic() < drain_until:
                try:
                    line = line_queue.get(timeout=0.1)
                except queue.Empty:
                    if not thread.is_alive():
                        break
                    continue
                if line is None:
                    stream_done = True
                    break
                lines.append(line if line.endswith("\n") else line + "\n")
            thread.join(timeout=2.0)
        finally:
            if proc.stdin is not None:
                try:
                    proc.stdin.close()
                except OSError:
                    pass
            if proc.stdout is not None:
                proc.stdout.close()
    normalized = [line if line.endswith("\n") else line + "\n" for line in lines if line]
    stdout_path.write_text("".join(normalized), encoding="utf-8")
    command = {
        "argv": argv,
        "returncode": proc.returncode,
        "timed_out": timed_out,
        "duration_ns": time.monotonic_ns() - started,
        "stdout_path": display_path(stdout_path),
        "stderr_path": display_path(stderr_path),
    }
    metadata = {
        "barrier_observed": barrier_observed,
        "barrier_event": barrier_event,
        "killed_by_sigkill": proc.returncode == -9,
        "returncode": proc.returncode,
        "timed_out": timed_out,
    }
    return command, metadata

def copy_storage(source: Path, destination: Path) -> dict[str, Any]:
    started = time.monotonic_ns()
    shutil.copytree(source, destination)
    copy_ns = time.monotonic_ns() - started
    files = [path for path in source.rglob("*") if path.is_file()]
    copied_files = [path for path in destination.rglob("*") if path.is_file()]
    return {
        "schema": 1,
        "copy_ns": copy_ns,
        "bytes": sum(path.stat().st_size for path in copied_files),
        "file_count": len(copied_files),
        "source_bytes": sum(path.stat().st_size for path in files),
        "source_file_count": len(files),
    }

def environment_hints() -> dict[str, Any]:
    def command_exists(name: str) -> bool:
        return shutil.which(name) is not None
    def check_flag(*args: str) -> dict[str, Any]:
        try:
            run = subprocess.run(args, capture_output=True, text=True, timeout=20)
            return {
                "argv": list(args),
                "returncode": run.returncode,
                "stdout": run.stdout.strip()[:300],
                "stderr": run.stderr.strip()[:300],
            }
        except (OSError, subprocess.SubprocessError) as exc:
            return {"argv": list(args), "returncode": None, "error": str(exc)}
    libclang_candidates: list[str] = []
    for directory in (Path("/usr/lib"), Path("/usr/lib64"), Path("/usr/lib/x86_64-linux-gnu")):
        if directory.is_dir():
            libclang_candidates.extend(str(path) for path in sorted(directory.glob("libclang*.so*"))[:10])
            libclang_candidates.extend(str(path) for path in sorted(directory.glob("llvm*/lib/libclang*.so*"))[:10])
    rocksdb_files: list[str] = []
    for directory in (Path("/usr/lib"), Path("/usr/lib64"), Path("/usr/lib/x86_64-linux-gnu")):
        if directory.is_dir():
            rocksdb_files.extend(str(path) for path in sorted(directory.glob("librocksdb*"))[:10])
    return {
        "pkg_config": command_exists("pkg-config"),
        "cmake": command_exists("cmake"),
        "clangxx": command_exists("clang++"),
        "rocksdb_pkg_config": check_flag("pkg-config", "--exists", "rocksdb"),
        "libclang_pkg_config": check_flag("pkg-config", "--exists", "libclang"),
        "libclang_files": libclang_candidates,
        "librocksdb_files": rocksdb_files,
    }

def build_not_run(environment_hints_data: dict[str, Any]) -> dict[str, Any]:
    entries = [
        {
            "id": "rocksdb-candidate",
            "candidate": "rocksdb",
            "status": "NOT_RUN",
            "reason": "RocksDB candidate is conditional on an acceptable native dependency (architecture 17 ADR-002). This host has no system RocksDB package/headers/libs and no libclang for Rust binding generation, and the isolated benchmark adds no native/C++ build dependency; bundled C++ RocksDB was deliberately not built or substituted.",
            "blocker": {
                "rocksdb_pkg_config": environment_hints_data["rocksdb_pkg_config"],
                "libclang_pkg_config": environment_hints_data["libclang_pkg_config"],
                "libclang_files": environment_hints_data["libclang_files"],
                "librocksdb_files": environment_hints_data["librocksdb_files"],
            },
        },
        {
            "id": "wal-redb-hybrid",
            "candidate": "wal_derived+redb",
            "status": "NOT_RUN",
            "reason": "Optional two-tier/hybrid candidate is not mandatory by chapter 17; no candidate demonstrated need before measurements and the frozen campaign tests the WAL-derived reference and pure-Rust redb KV candidate only.",
        },
        {
            "id": "physical-power-cut",
            "candidate": "wal_derived,redb",
            "status": "NOT_RUN",
            "reason": "Hardware power-cut/flush-honesty simulation is unavailable on this single-host VM; campaign uses deterministic process SIGKILL barriers and existing WAL fault tests, not power-loss hardware evidence.",
        },
        {
            "id": "test-011-redb-consumer-terminal",
            "candidate": "redb",
            "status": "NOT_RUN",
            "reason": "redb is an experimental storage candidate only; full Q1 consumer ACK/terminal disposition fixtures (TEST-011) are not ported to redb and are not required unless redb is accepted. Existing WAL-derived reference retains its normal test suite.",
        },
        {
            "id": "h1-multihost-soak",
            "candidate": "all",
            "status": "NOT_RUN",
            "reason": "Single-host exploratory storage spike only; no H1 separate-generator/multi-host qualification, long soak, production security or VAL-01/TEST-016 acceptance.",
        },
    ]
    return {"schema": 1, "campaign": "m0.1e-storage", "entries": entries}

def build_semantic_delta() -> dict[str, Any]:
    return {
        "schema": 1,
        "campaign": "m0.1e-storage",
        "axes": [
            {
                "axis": "crash_recovered_ordering_with_WAL",
                "wal_derived": "explicit WAL barrier + exact deterministic prefix recovery",
                "redb": "ACID Commit Durability::Immediate + exact deterministic prefix recovery",
                "classification": "EQUIVALENT",
                "notes": "Deterministic SIGKILL before commit, after commit before external ACK journal, and after external ACK; hardware power-cut remains NOT_RUN.",
            },
            {
                "axis": "dedup_lookup_semantics",
                "wal_derived": "in-memory bounded outcome map derived from committed WAL; exact duplicate/conflict/gap/fenced probes",
                "redb": "on-disk B-tree outcome/producer tables; exact duplicate/conflict/gap/fenced probes",
                "classification": "EQUIVALENT",
                "notes": "Same deterministic probe set; timing differs by design and is measured. Spike uses SHA-256 + message_id outcome content, not full production B-03 fixture acceptance.",
            },
            {
                "axis": "fsync_and_write_amplification",
                "wal_derived": "message+outcome records, segment+manifest+directory sync per commit batch",
                "redb": "record/dedup/producer table mutations, Commit Durability::Immediate per commit batch",
                "classification": "EQUIVALENT",
                "notes": "Measured from raw batch barriers, stored bytes and /proc/self/io when available; hardware flush honesty NOT_RUN.",
            },
            {
                "axis": "bounded_memory",
                "wal_derived": "bounded producer/outcome HashMap quotas enforced before append/recovery",
                "redb": "bounded on-disk tables plus redb page cache; minimal in-memory producer/outcome state",
                "classification": "EQUIVALENT",
                "notes": "RSS peaks measured per fresh workload/recovery process; not an RSS budget certification.",
            },
            {
                "axis": "compaction_snapshot_restore",
                "wal_derived": "append-only WAL exposes no in-place compaction/deletion API; segment rotation and file-copy snapshot/restore measured",
                "redb": "Database::compact(Balanced) measured; file-copy snapshot/restore measured",
                "classification": "LIMITED",
                "notes": "WAL compaction is UNSUPPORTED by the current crate; comparison does not fabricate deletion/retention semantics.",
            },
            {
                "axis": "migration_complexity",
                "wal_derived": "existing v1 WAL format and actor integration; no new dependency or migration",
                "redb": "new persisted format and crate dependency; migration/dual-order/backup proof required before production replacement",
                "classification": "LIMITED",
                "notes": "Qualitative architecture evidence; redb acceptance requires new format migration/fault fixtures.",
            },
            {
                "axis": "rocksdb_conditional_candidate",
                "wal_derived": "not applicable",
                "redb": "not applicable",
                "classification": "UNSUPPORTED",
                "notes": "Conditional native-dependency candidate NOT_RUN; see not-run.json blocker evidence.",
            },
        ],
    }

def fmt_us(value: Any) -> str:
    return "N/A" if value is None else f"{value / 1000.0:.1f}"

def fmt_ms(value: Any) -> str:
    return "N/A" if value is None else f"{value / 1_000_000.0:.3f}"

def fmt_int(value: Any) -> str:
    return "N/A" if value is None else str(value)

def render_report(
    summary: dict[str, Any],
    environment: dict[str, Any],
    not_run: dict[str, Any],
    semantic: dict[str, Any],
    passport: dict[str, Any],
) -> str:
    decision = summary["decision"]
    lines = [
        "# M0.1e storage and dedup spike report",
        "",
        "**Status:** EXPLORATORY / isolated single-host spike. No production storage or",
        "listener behavior changed; no H1/PERF/VAL-01/TEST-016 acceptance is claimed.",
        f"**Campaign:** `m0.1e-storage` — {summary['counts']['attempted']} planned/attempted runs,",
        f"{summary['counts']['PASS']} PASS, {summary['counts']['FAIL']} FAIL.",
        "",
        "## Frozen inputs and method",
        "",
        "- Frozen methodology: `docs/architecture/17-m0-evaluation-methodology.md` (ADR-002 rule).",
        "- Frozen profiles: `benchmarks/m0e-profiles.json`; passport: `benchmarks/m0e-passport.json`",
        f"  (`{passport.get('state')}`, attempt {passport.get('attempt', 1)}, campaign_version {passport.get('campaign_version', 1)}).",
    ]
    if passport.get("previous_attempt"):
        lines.extend([
            f"- Previous attempt `{passport['previous_attempt']}` is preserved separately as invalid",
            "  packaging evidence (frozen profile bytes were re-serialized in the evidence copy) and",
            "  is never pooled with this corrected attempt; raw measurements and decisions are unchanged.",
        ])
    lines.extend([
        "- Testkit-only binary: `crates/testkit/src/bin/m0e-storage.rs` + `crates/testkit/src/m0e.rs`.",
        "- Candidates executed: `wal_derived` (existing append-only WAL with bounded WAL-derived",
        "  producer/outcome state) and `redb` (pure-Rust embedded KV candidate, redb 5.0.1).",
        "- RocksDB: conditional native-dependency candidate, `NOT_RUN` with recorded blocker;",
        "  optional two-tier hybrid: `NOT_RUN` (not mandatory).",
        "- Workloads: identical deterministic traces across candidates for producer cardinality",
        "  (64/512/4096), flush batch sizes (1/16/64), maintenance/rotation+compaction+",
        "  snapshot/restore, and crash windows (`before_commit`, `after_commit_before_ack`,",
        "  `after_ack`) with a separate external ACK journal and independent Python oracle.",
        "- Every run is a fresh process and disposable disk-backed scratch directory under",
        "  `/var/tmp/rovqet-m0e-work` (ext4; `/tmp` is tmpfs here and unsuitable for fsync evidence);",
        "  five paired blocks use seeds 42–46.",
        "",
        "## Environment",
        "",
        f"- Git HEAD at campaign start: `{environment['git']['head']}` (dirty={environment['git']['dirty']}).",
        f"- Host: {environment['cpu_count']} logical CPUs, {environment['cpu_model']},",
        f"  memory total {environment['memory_total_kb']} kB, platform `{environment['platform']}`.",
        f"- Scratch mount: `{environment['scratch_mount'].get('fstype')}` on `{environment['scratch_mount'].get('device')}`;",
        f"  loadavg before: `{environment['loadavg_before']}`.",
        f"- Binary SHA-256: `{environment['binary']['sha256']}`.",
        "",
        "## Independent measurements (per-run nearest-rank; per-block values)",
        "",
        "No percentile averaging: each block value below comes from that run's raw journal;",
        "ranges list the five block p99/single values. Commit timings include the explicit",
        "durability barrier per batch (WAL `sync()` vs redb durable commit).",
        "",
    ])
    profile_order = list(summary["profiles"].keys())
    for profile in profile_order:
        lines.append(f"### {profile}")
        lines.append("")
        lines.append("| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |")
        lines.append("|---|---|---|---|---|---|---|")
        for candidate in oracle.CANDIDATES:
            bucket = summary["profiles"][profile].get(candidate, {})
            blocks = bucket.get("blocks", [])
            pass_count = sum(1 for block in blocks if block["status"] == "PASS")
            def fmt_list(metric: str, formatter: Any) -> str:
                vals = [block["metrics"].get(metric) for block in blocks]
                return ", ".join(formatter(value) for value in vals) if vals else "N/A"
            peak_vals = [
                f"{fmt_int(block['metrics'].get('workload_peak_rss_kb'))}/{fmt_int(block['metrics'].get('recovery_peak_rss_kb'))}"
                for block in blocks
            ]
            storage_vals = []
            for block in blocks:
                metrics = block["metrics"]
                if metrics.get("storage_bytes") is not None:
                    amp = metrics.get("write_amp_storage")
                    storage_vals.append(
                        f"{metrics['storage_bytes']} B ({amp:.3f}x)" if isinstance(amp, float) else f"{metrics['storage_bytes']} B"
                    )
                else:
                    storage_vals.append("N/A")
            lines.append(
                f"| `{candidate}` | {pass_count}/{len(blocks)} | {fmt_list('probe_lookup_p99_ns', fmt_us)} | "
                f"{fmt_list('commit_durable_p99_ns', fmt_ms)} | {fmt_list('recovery_scan_ns', fmt_ms)} | "
                f"{', '.join(peak_vals)} | {', '.join(storage_vals)} |"
            )
        lines.append("")
    lines.extend([
        "## Maintenance, crash and recovery observations",
        "",
    ])
    if "maintenance" in summary["profiles"]:
        lines.extend([
            "| Candidate | Compaction ms (blocks) | Snapshot copy ms (blocks) | Snapshot restore ms (blocks) | Stored bytes |",
            "|---|---|---|---|---|",
        ])
        for candidate in oracle.CANDIDATES:
            blocks = summary["profiles"]["maintenance"].get(candidate, {}).get("blocks", [])
            def metric_list(metric: str, formatter: Any) -> str:
                values = [block["metrics"].get(metric) for block in blocks]
                return ", ".join(formatter(v) for v in values) if values else "N/A"
            def compaction_text(value: Any) -> str:
                return "UNSUPPORTED" if value is None else fmt_ms(value)
            lines.append(
                f"| `{candidate}` | {metric_list('maintenance_compaction_ns', compaction_text)} | "
                f"{metric_list('snapshot_copy_ns', fmt_ms)} | {metric_list('snapshot_restore_ns', fmt_ms)} | "
                f"{metric_list('storage_bytes', fmt_int)} |"
            )
        lines.append("")
    crash_profiles = [
        profile for profile in summary["profiles"]
        if profile.startswith("crash-")
    ]
    if crash_profiles:
        lines.extend([
            "| Crash window | Candidate | Blocks PASS | Expected/recovered messages | Recovery probe p99 us (blocks) | Recovery scan ms (blocks) |",
            "|---|---|---|---|---|---|",
        ])
        for profile in crash_profiles:
            for candidate in oracle.CANDIDATES:
                blocks = summary["profiles"][profile].get(candidate, {}).get("blocks", [])
                pass_count = sum(1 for block in blocks if block["status"] == "PASS")
                expected = ", ".join(fmt_int(block["metrics"].get("expected_recovered")) for block in blocks)
                recovered = ", ".join(fmt_int(block["metrics"].get("recovered_messages")) for block in blocks)
                probe_p99 = ", ".join(fmt_us(block["metrics"].get("recovery_probe_p99_ns")) for block in blocks)
                scan = ", ".join(fmt_ms(block["metrics"].get("recovery_scan_ns")) for block in blocks)
                lines.append(
                    f"| `{profile}` | `{candidate}` | {pass_count}/{len(blocks)} | {expected} / {recovered} | {probe_p99} | {scan} |"
                )
        lines.append("")
    lines.extend([
        "Per-run details, raw JSONL journals, recovered identities, ACK journals, process",
        "metrics, verdicts and exact per-run commands are under `runs/`; `summary.json` and",
        "`verdicts.json` hold the oracle-recomputed aggregates and verdicts.",
        "",
        "## Decision under frozen ADR-002 rule",
        "",
        f"- Selected: **`{decision['selected']}`**.",
        f"- Basis: {decision['basis']}.",
        "- Primary high-cardinality dedup probe p99 paired effects (redb − wal_derived):",
    ])
    for effect in decision["primary_effects"]:
        lines.append(
            f"  - block {effect['block']}: wal_derived={effect['wal_derived']} ns, "
            f"redb={effect['redb']} ns, delta={effect['redb_minus_wal_derived']} ns"
        )
    regressions = decision["consistent_resource_regressions"]
    lines.append(
        f"- Consistent resource regressions across all five paired blocks: {len(regressions)} "
        f"({', '.join(f'{item['profile']}:{item['metric']}' for item in regressions[:12])}"
        + (", ..." if len(regressions) > 12 else "") + ")."
    )
    lines.extend([
        f"- Qualified candidates: `{decision['qualified']}`.",
        "",
        "## Semantic-delta and limitations",
        "",
        f"- Semantic-delta axes: {len(semantic['axes'])} recorded in `semantic-delta.json`.",
        "- Physical power-cut/flush-honesty, H1/multi-host, soak, redb TEST-011 port and RocksDB",
        "  candidate remain explicit NOT_RUN/UNKNOWN; see `not-run.json`.",
        "- SIGKILL is process crash, not hardware power-loss simulation. Existing WAL fault",
        "  fixtures and focused testkit tests are referenced in the ledger/test evidence.",
        "- Snapshot/restore is measured as closed storage file-copy plus fresh-process recovery.",
        "- redb file size grows on open/close/integrity check; final stored bytes are measured",
        "  after process close and after compact as reported, without fabricating equality.",
        "",
        "## Reproduce and verify",
        "",
        "```sh",
        "cargo build --release -p rovqet-testkit --bin m0e-storage --locked",
        "python3 benchmarks/run_m0e_storage.py \\",
        "  --evidence-dir benchmarks/evidence/m0.1e-storage \\",
        "  --profiles benchmarks/m0e-profiles.json \\",
        "  --passport benchmarks/m0e-passport.json \\",
        "  --binary target/release/m0e-storage",
        "python3 benchmarks/m0e_oracle.py verify --evidence-dir benchmarks/evidence/m0.1e-storage",
        "python3 -m unittest benchmarks.test_m0e_storage -v",
        "cargo test -p rovqet-testkit --lib m0e --locked",
        "```",
        "",
        "All raw evidence files are sealed by `manifest.json` and `checksums.sha256`.",
        "",
    ])
    return "\n".join(lines)

def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--evidence-dir", type=Path, required=True)
    parser.add_argument("--profiles", type=Path, default=PROFILES_DEFAULT)
    parser.add_argument("--passport", type=Path, default=PASSPORT_DEFAULT)
    parser.add_argument("--binary", type=Path, default=BIN_DEFAULT)
    parser.add_argument("--timeout-s", type=float, default=180.0)
    args = parser.parse_args()
    evidence_dir: Path = args.evidence_dir
    if evidence_dir.exists() and any(evidence_dir.iterdir()):
        raise SystemExit(f"evidence directory is not empty: {evidence_dir}")
    profiles = oracle.load_json(args.profiles)
    passport = oracle.load_json(args.passport)
    verify_passport_static(passport, args.passport, profiles, args.profiles, args.binary)
    planned = oracle.planned_runs(profiles, passport)
    environment = host_environment(args.binary)
    hints = environment_hints()
    environment["candidate_environment_hints"] = hints
    not_run = build_not_run(hints)
    semantic = build_semantic_delta()
    evidence_dir.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(args.passport, evidence_dir / "campaign_passport.json")
    shutil.copyfile(args.profiles, evidence_dir / "profiles.json")
    write_json(evidence_dir / "environment.json", environment)
    write_json(evidence_dir / "not-run.json", not_run)
    write_json(evidence_dir / "semantic-delta.json", semantic)
    all_commands: dict[str, list[dict[str, Any]]] = {}
    SCRATCH_ROOT.mkdir(parents=True, exist_ok=True)
    for order, run in enumerate(planned):
        run_id = run["run_id"]
        profile = run["profile"]
        candidate = run["candidate"]
        block = run["block"]
        config = run["config"]
        run_dir = evidence_dir / "runs" / run_id
        run_dir.mkdir(parents=True, exist_ok=False)
        config_path = run_dir / "config.json"
        write_json(config_path, config)
        scratch = SCRATCH_ROOT / run_id
        if scratch.exists():
            shutil.rmtree(scratch)
        data_dir = scratch / "data"
        data_dir.mkdir(parents=True)
        process_commands: list[dict[str, Any]] = []
        crash_meta = None
        try:
            if config["mode"] == "crash":
                ack_journal = run_dir / "ack.jsonl"
                crash_argv = [
                    str(args.binary), "crash-child",
                    "--config", str(config_path),
                    "--data-dir", str(data_dir),
                    "--ack-journal", str(ack_journal),
                ]
                crash_cmd, crash_meta = run_crash_child(
                    crash_argv,
                    run_dir / "crash_stdout.jsonl",
                    run_dir / "crash-child.stderr",
                    args.timeout_s,
                )
                crash_meta["window"] = config["crash_window"]
                crash_meta["barrier_batch"] = config["crash_barrier_batch"]
                process_commands.append({"name": "crash-child", **crash_cmd})
                recover_argv = [
                    str(args.binary), "recover",
                    "--config", str(config_path),
                    "--data-dir", str(data_dir),
                    "--out-dir", str(run_dir),
                ]
                recover_cmd = run_process(
                    recover_argv,
                    run_dir / "recover.stdout",
                    run_dir / "recover.stderr",
                    args.timeout_s,
                )
                process_commands.append({"name": "recover", **recover_cmd})
            else:
                workload_argv = [
                    str(args.binary), "workload",
                    "--config", str(config_path),
                    "--data-dir", str(data_dir),
                    "--out-dir", str(run_dir),
                ]
                workload_cmd = run_process(
                    workload_argv,
                    run_dir / "workload.stdout",
                    run_dir / "workload.stderr",
                    args.timeout_s,
                )
                process_commands.append({"name": "workload", **workload_cmd})
                snapshot_out = None
                if config["snapshot_restore"]:
                    snapshot_dir = scratch / "snapshot"
                    snapshot_info = copy_storage(data_dir, snapshot_dir)
                    write_json(run_dir / "snapshot.json", snapshot_info)
                    snapshot_out = run_dir / "snapshot_out"
                    snapshot_out.mkdir(parents=True, exist_ok=True)
                recover_argv = [
                    str(args.binary), "recover",
                    "--config", str(config_path),
                    "--data-dir", str(data_dir),
                    "--out-dir", str(run_dir),
                ]
                recover_cmd = run_process(
                    recover_argv,
                    run_dir / "recover.stdout",
                    run_dir / "recover.stderr",
                    args.timeout_s,
                )
                process_commands.append({"name": "recover", **recover_cmd})
                if snapshot_out is not None:
                    snapshot_argv = [
                        str(args.binary), "recover",
                        "--config", str(config_path),
                        "--data-dir", str(scratch / "snapshot"),
                        "--out-dir", str(snapshot_out),
                    ]
                    snapshot_cmd = run_process(
                        snapshot_argv,
                        run_dir / "snapshot_recover.stdout",
                        run_dir / "snapshot_recover.stderr",
                        args.timeout_s,
                    )
                    process_commands.append({"name": "snapshot_recover", **snapshot_cmd})
            process = {
                "schema": 1,
                "run_id": run_id,
                "profile": profile,
                "candidate": candidate,
                "block": block,
                "seed": run["seed"],
                "commands": process_commands,
                "crash": crash_meta,
            }
            write_json(run_dir / "process.json", process)
            verdict = oracle.reconcile_run(run_dir, profiles, passport)
            verdict["block"] = block
            verdict["order_index"] = order
            verdict["run_id"] = run_id
            write_json(run_dir / "verdict.json", verdict)
            all_commands[run_id] = process_commands
            print(
                f"[{order + 1}/{len(planned)}] {run_id}: {verdict['status']}"
                + ("" if verdict["status"] == "PASS" else f" ({'; '.join(verdict['reasons'][:3])})"),
                flush=True,
            )
        finally:
            if scratch.exists():
                shutil.rmtree(scratch, ignore_errors=True)
    if SCRATCH_ROOT.is_dir() and not any(SCRATCH_ROOT.iterdir()):
        SCRATCH_ROOT.rmdir()
    write_json(
        evidence_dir / "commands.json",
        {
            "schema": 1,
            "campaign": "m0.1e-storage",
            "invocation": sys.argv,
            "runs": all_commands,
        },
    )
    summary, verdicts = oracle.aggregate_evidence(evidence_dir)
    write_json(evidence_dir / "verdicts.json", {verdict["run_id"]: verdict for verdict in verdicts})
    write_json(evidence_dir / "summary.json", summary)
    environment["loadavg_after"] = read_optional("/proc/loadavg")
    environment["git_after"] = git_state()
    write_json(evidence_dir / "environment.json", environment)
    report = render_report(summary, environment, not_run, semantic, passport)
    (evidence_dir / "REPORT.md").write_text(report, encoding="utf-8")
    oracle.seal_evidence(evidence_dir)
    print(
        f"M0.1e storage campaign complete: {summary['counts']['PASS']}/{summary['counts']['attempted']} PASS; "
        f"selected={summary['decision']['selected']}"
    )
    return 0 if summary["counts"]["FAIL"] == 0 else 1

if __name__ == "__main__":
    raise SystemExit(main())
