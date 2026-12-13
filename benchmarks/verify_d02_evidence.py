#!/usr/bin/env python3
"""Bounded integrity/rubric checks for the committed D-02 evidence bundle."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def read_json(path):
    return json.loads(Path(path).read_text())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", type=Path,
                        default=Path("benchmarks/evidence/d02-nats-comparison"))
    args = parser.parse_args()
    root = args.evidence
    errors = []
    checksums = {}
    for line in (root / "checksums.sha256").read_text().splitlines():
        if not line.strip():
            continue
        digest, name = line.split(maxsplit=1)
        checksums[name.lstrip("./")] = digest
    for name, expected in checksums.items():
        path = root / name
        if not path.is_file():
            errors.append(f"missing checksum source {name}")
        elif sha256(path) != expected:
            errors.append(f"checksum mismatch {name}")
    manifest = read_json(root / "manifest.json")
    pairs = read_json(root / "pairs.json")
    summaries = read_json(root / "summaries.json")
    isolated = read_json(root / "isolated-vs-mixed.json")
    integrity = read_json(root / "source-integrity.json")
    if len(manifest.get("runs", [])) != len(summaries):
        errors.append("manifest run count != summaries count")
    if len(pairs) != len(manifest.get("pairs", [])):
        errors.append("pairs file count != manifest pairs")
    if len(manifest.get("campaigns", [])) < 2:
        errors.append("merged manifest must identify both campaigns")
    for campaign in manifest.get("campaigns", []):
        if not campaign.get("git_sha") or campaign.get("working_tree_dirty") is None:
            errors.append(f"campaign lacks execution state: {campaign.get('path')}")
    for name, data in summaries.items():
        if not data.get("config"):
            errors.append(f"{name}: missing payload/seed config")
        if name not in integrity or not integrity[name]:
            errors.append(f"{name}: missing source-integrity hashes")
        if "oracle" in data:
            validity = data.get("validity") or {}
            if data.get("status") == "COMPLETE" and validity.get("schedule_valid") is not True:
                errors.append(f"{name}: COMPLETE without valid schedule")
            continue
        lanes = data.get("lanes", {})
        for lane, values in lanes.items():
            if lane == "q0":
                continue
            offered = int(values.get("offered_measured", 0))
            if offered <= 0:
                continue
            total = int(values.get("offered", 0))
            for key, latency_key in (
                ("ack", "publish_ack"),
                ("e2e", "offer_to_receipt"),
                ("consumer_ack", "consumer_ack"),
            ):
                count = int((values.get("latency", {}).get(latency_key) or {}).get("count", 0))
                if count != offered:
                    errors.append(f"{name} {lane}: {key} count {count} != measured {offered}")
            successful = values.get("stored")
            if successful is None:
                successful = values.get("committed_local") or values.get("committed_quorum")
            if int(successful or 0) != total:
                errors.append(f"{name} {lane}: successful terminal {successful} != offered {total}")
            if int(values.get("missing_measured_deliveries", -1)) != 0:
                errors.append(f"{name} {lane}: missing measured deliveries")
    replay = read_json(root / "replay-corrections-all.json")
    coverage = read_json(root / "replay-coverage.json")
    if len(replay) != 48:
        errors.append(f"replay coverage {len(replay)} != 48")
    if coverage.get("total") != len(replay):
        errors.append("replay coverage file count mismatch")
    for entry in replay:
        if entry.get("outcome") not in ("PASS", "EXPECTED_INVALID_PRESSURE", "INVALID_FOR_PERFORMANCE"):
            errors.append(f"unexpected replay outcome {entry.get('run')}: {entry.get('outcome')}")
        if entry.get("replay_source_dirty") is not False:
            errors.append(f"replay source not clean: {entry.get('run')}")
        before = entry.get("raw_hashes_before") or {}
        after = entry.get("raw_hashes_after") or {}
        for key in before:
            if key.endswith("_sha256") and key != "summary_sha256" and before.get(key) != after.get(key):
                errors.append(f"raw hash changed during replay: {entry.get('run')} {key}")
    if not isolated:
        errors.append("empty isolated-vs-mixed")
    for key, value in isolated.items():
        if value.get("isolated_missing") != 0 or value.get("mixed_missing") != 0:
            errors.append(f"{key}: isolated/mixed missing deliveries")
    if errors:
        for error in errors:
            print(f"FAIL: {error}")
        return 1
    print(f"PASS: {len(manifest['runs'])} runs, {len(pairs)} pairs, "
          f"{len(summaries)} summaries, {len(checksums)} checksums")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
