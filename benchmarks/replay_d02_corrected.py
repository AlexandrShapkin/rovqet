#!/usr/bin/env python3
"""Offline corrected D-02 replay over unchanged raw JetStream journals.

The original oracle output is preserved as summary.measurement.json; summary.json is
replaced by the corrected replay. The script refuses to run if the raw journal or
external evidence changes, and requires every durable lane's successful PubAck
histogram count to equal its measured successful offers.
"""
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
    return json.loads(Path(path).read_text())


def git_state(root):
    sha = subprocess.run(["git", "-C", str(root), "rev-parse", "HEAD"],
                         capture_output=True, text=True)
    dirty = subprocess.run(["git", "-C", str(root), "status", "--porcelain",
                            "--untracked-files=no"], capture_output=True, text=True)
    source_dirty = subprocess.run(
        ["git", "-C", str(root), "status", "--porcelain", "--untracked-files=no",
         "--", "crates", "benchmarks/run_d02.py", "benchmarks/replay_d02_corrected.py",
         "benchmarks/merge_d02_evidence.py", "benchmarks/verify_d02_evidence.py",
         "benchmarks/summarize_d02.py", "benchmarks/d02-profiles.json"],
        capture_output=True, text=True,
    )
    untracked = subprocess.run(["git", "-C", str(root), "status", "--porcelain"],
                               capture_output=True, text=True)
    return (sha.stdout.strip(), bool(source_dirty.stdout.strip()),
            bool(untracked.stdout.strip()))


def replay_one(run_dir, generator, root):
    evidence = run_dir / "evidence.json"
    events = run_dir / "generator/events.jsonl"
    if not evidence.is_file() or not events.is_file():
        return None
    old_path = run_dir / "summary.json"
    preserved = run_dir / "summary.measurement.json"
    if preserved.exists():
        old = read_json(preserved)
    else:
        old = read_json(old_path)
        preserved.write_text(old_path.read_text())
    before = {"events_sha256": sha256(events), "evidence_sha256": sha256(evidence)}
    result = subprocess.run(
        [str(generator), "d02-replay", "--run", str(run_dir)],
        capture_output=True, text=True, timeout=120,
    )
    if result.returncode != 0:
        raise RuntimeError(f"{run_dir.name}: replay failed: {result.stderr[-1000:]}")
    after = {"events_sha256": sha256(events), "evidence_sha256": sha256(evidence)}
    if before != after:
        raise RuntimeError(f"{run_dir.name}: raw journal/evidence changed during replay")
    new = read_json(old_path)
    if new.get("valid") is not True:
        raise RuntimeError(f"{run_dir.name}: corrected replay is not valid")
    lanes = {}
    for lane, values in new.get("lanes", {}).items():
        if lane == "q0":
            continue
        offered = int(values.get("offered_measured", 0))
        count = int((values.get("ack_latency") or {}).get("count", 0))
        if count != offered:
            raise RuntimeError(
                f"{run_dir.name} {lane}: corrected PubAck histogram count {count} "
                f"!= measured successful offers {offered}"
            )
        lanes[lane] = {
            "offered_measured": offered,
            "stored": values.get("stored"),
            "old_ack_count": int(((old.get("lanes", {}).get(lane, {}).get("ack_latency") or {}).get("count", 0))),
            "new_ack_count": count,
            "old_ack_p99_ns": ((old.get("lanes", {}).get(lane, {}).get("ack_latency") or {}).get("p99_ns")),
            "new_ack_p99_ns": ((values.get("ack_latency") or {}).get("p99_ns")),
        }
    side = read_json(run_dir / "d02-side.json")
    head, dirty, untracked = git_state(root)
    correction = {
        "schema": "rovqet-d02-replay-correction-v1",
        "run": run_dir.name,
        "source_manifest_git_sha": (read_json(run_dir.parent / "manifest.json").get("git_sha")
                                   if (run_dir.parent / "manifest.json").is_file() else None),
        "replay_git_sha": head,
        "replay_source_dirty": dirty,
        "replay_untracked_paths_present": untracked,
        "replay_binary_sha256": sha256(generator),
        "original_measurement_generator_sha256": side.get("generator_sha256"),
        "raw_hashes_before": before,
        "raw_hashes_after": after,
        "lanes": lanes,
        "corrected_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
    }
    (run_dir / "replay-correction.json").write_text(json.dumps(correction, indent=2) + "\n")
    return correction


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, nargs="+", required=True)
    parser.add_argument("--d02-generator", type=Path,
                        default=Path("target/release/d02"))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    corrections = []
    for results in args.results:
        for run_dir in sorted(results.glob("*-nats")):
            correction = replay_one(run_dir, args.d02_generator, root)
            if correction:
                corrections.append(correction)
    args.output.write_text(json.dumps(corrections, indent=2) + "\n")
    print(json.dumps({"replayed": len(corrections)}))


if __name__ == "__main__":
    main()
