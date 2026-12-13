#!/usr/bin/env python3
"""Clean-source offline replay for Core/Q0 and D-01 sides of the final D-02 matrix."""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
from pathlib import Path
import subprocess


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def read_json(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return {}


def git_state(root):
    head = subprocess.run(["git", "-C", str(root), "rev-parse", "HEAD"],
                          capture_output=True, text=True)
    dirty = subprocess.run(
        ["git", "-C", str(root), "status", "--porcelain", "--untracked-files=no",
         "--", "crates", "benchmarks/run_d02.py", "benchmarks/replay_d02_remaining.py",
         "benchmarks/d02-profiles.json"],
        capture_output=True, text=True,
    )
    untracked = subprocess.run(["git", "-C", str(root), "status", "--porcelain"],
                               capture_output=True, text=True)
    return head.stdout.strip(), bool(dirty.stdout.strip()), bool(untracked.stdout.strip())


def lane_rows(summary):
    rows = {}
    for lane, values in summary.get("lanes", {}).items():
        rows[lane] = {
            "offered_measured": values.get("offered_measured"),
            "offered": values.get("offered"),
            "ack_latency": values.get("ack_latency"),
            "e2e_latency": values.get("e2e_latency"),
            "consumer_ack_latency": values.get("consumer_ack_latency"),
            "validity": values.get("validity"),
        }
    return rows


def replay_core(run_dir, testkit, root):
    generator = run_dir / "generator"
    events = generator / "events.jsonl"
    summary = generator / "summary.json"
    if not events.is_file() or not summary.is_file():
        return None
    before = {"events_sha256": sha256(events), "summary_sha256": sha256(summary)}
    result = subprocess.run(
        [str(testkit), "replay", "--run", str(generator)],
        capture_output=True, text=True, timeout=120,
    )
    after = {"events_sha256": sha256(events), "summary_sha256": sha256(summary)}
    if before != after:
        outcome = "UNEXPECTED_DIVERGENCE"
    elif result.returncode == 0:
        outcome = "PASS"
    elif "original run was INVALID" in result.stderr and read_json(run_dir / "run.json").get("status") == "PRESSURE_ONLY":
        outcome = "EXPECTED_INVALID_PRESSURE"
    else:
        outcome = "UNEXPECTED_DIVERGENCE"
    head, dirty, untracked = git_state(root)
    correction = {
        "schema": "rovqet-d02-replay-correction-v1",
        "run": run_dir.name,
        "kind": "q0-core-replay",
        "replay_git_sha": head,
        "replay_source_dirty": dirty,
        "replay_untracked_paths_present": untracked,
        "replay_binary_sha256": sha256(testkit),
        "original_measurement_testkit_sha256": "UNAVAILABLE: not recorded by the original Core runner",
        "raw_hashes_before": before,
        "raw_hashes_after": after,
        "returncode": result.returncode,
        "stdout": result.stdout.strip(),
        "stderr": result.stderr.strip(),
        "outcome": outcome,
        "summary_status": read_json(summary).get("status"),
        "root_run_status": read_json(run_dir / "run.json").get("status"),
        "corrected_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
    }
    (run_dir / "replay-correction.json").write_text(json.dumps(correction, indent=2) + "\n")
    return correction


def replay_d01(run_dir, d01, root):
    events = run_dir / "generator/events.jsonl"
    persisted = run_dir / "persisted.json"
    summary_path = run_dir / "summary.json"
    if not events.is_file() or not summary_path.is_file():
        return None
    preserved = run_dir / "summary.measurement.json"
    if preserved.exists():
        old = read_json(preserved)
    else:
        old = read_json(summary_path)
        preserved.write_text(summary_path.read_text())
    before = {
        "events_sha256": sha256(events),
        "persisted_sha256": sha256(persisted) if persisted.is_file() else None,
        "summary_sha256": sha256(summary_path),
    }
    result = subprocess.run(
        [str(d01), "d01-replay", "--run", str(run_dir)],
        capture_output=True, text=True, timeout=120,
    )
    after = {
        "events_sha256": sha256(events),
        "persisted_sha256": sha256(persisted) if persisted.is_file() else None,
        "summary_sha256": sha256(summary_path),
    }
    new = read_json(summary_path)
    if result.returncode != 0:
        outcome = "UNEXPECTED_DIVERGENCE"
    elif before["events_sha256"] != after["events_sha256"] or before["persisted_sha256"] != after["persisted_sha256"]:
        outcome = "UNEXPECTED_DIVERGENCE"
    elif new.get("valid") is True:
        outcome = "PASS"
    else:
        outcome = "INVALID_FOR_PERFORMANCE"
    head, dirty, untracked = git_state(root)
    source = read_json(run_dir / "run.json")
    correction = {
        "schema": "rovqet-d02-replay-correction-v1",
        "run": run_dir.name,
        "kind": "d01-durable-replay",
        "replay_git_sha": head,
        "replay_source_dirty": dirty,
        "replay_untracked_paths_present": untracked,
        "replay_binary_sha256": sha256(d01),
        "original_measurement_binaries": source.get("binary_hashes"),
        "raw_hashes_before": before,
        "raw_hashes_after": after,
        "returncode": result.returncode,
        "stdout": result.stdout.strip()[-1000:],
        "stderr": result.stderr.strip()[-1000:],
        "outcome": outcome,
        "old_lanes": lane_rows(old),
        "new_lanes": lane_rows(new),
        "corrected_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
    }
    (run_dir / "replay-correction.json").write_text(json.dumps(correction, indent=2) + "\n")
    return correction


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, nargs="+", required=True)
    parser.add_argument("--testkit", type=Path, default=Path("target/release/rovqet-testkit"))
    parser.add_argument("--d01", type=Path, default=Path("target/release/d01"))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    corrections = []
    for results in args.results:
        manifest = read_json(results / "manifest.json")
        for run in manifest.get("runs", []):
            candidates = sorted(results.glob(f"{run['shape']}-r*-{run['side']}"))
            directory = next(
                (candidate for candidate in candidates
                 if read_json(candidate / "d02-side.json").get("seed") == run.get("seed")
                 or read_json(candidate / "run.json").get("seed") == run.get("seed")),
                None,
            )
            if directory is None:
                raise RuntimeError(f"missing source directory for {run}")
            if run.get("backend") in ("nats", "rovqet"):
                correction = replay_core(directory, args.testkit, root)
            elif run.get("backend") == "rovqet-sdk":
                correction = replay_d01(directory, args.d01, root)
            else:
                continue
            if correction:
                corrections.append(correction)
    args.output.write_text(json.dumps(corrections, indent=2) + "\n")
    outcomes = {}
    for correction in corrections:
        outcomes[correction["outcome"]] = outcomes.get(correction["outcome"], 0) + 1
    print(json.dumps({"replayed": len(corrections), "outcomes": outcomes}))
    return 1 if outcomes.get("UNEXPECTED_DIVERGENCE") else 0


if __name__ == "__main__":
    raise SystemExit(main())
