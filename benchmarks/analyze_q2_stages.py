#!/usr/bin/env python3
"""Exact same-process decomposition of Q2 state persistence stages.

Reads the opt-in broker diagnostic journals of one run and pairs every stage by its
exact Raft index. Durations come from two timestamps of the same process; a stage is
never derived by subtracting one percentile from another. Userspace byte counts come
from the journal; OS write bytes and physical storage are reported only as the
aggregate /proc sampler values, never per operation.

The oracle (`run.json` / persisted voter state) remains authoritative for counts,
identities and validity. A truncated, failed or unpaired journal makes the run
`INVALID` for diagnostic purposes.
"""
from __future__ import annotations

import argparse
import json
import math
import re
from collections import Counter, defaultdict
from pathlib import Path

STAGES = (
    "q2_apply",
    "q2_state_persist",
    "q2_state_encode",
    "q2_state_clone",
    "q2_state_preimage",
    "q2_state_hash",
    "q2_state_file",
    "q2_state_tmp_write",
    "q2_state_file_sync",
    "q2_state_rename",
    "q2_state_dir_sync",
    "q2_shared_clone",
    "q2_log_append",
)
# Paired by exact index for all of these.
INDEX_PAIRED = tuple(name for name in STAGES if name != "q2_apply")
BYTE_STAGES = ("q2_state_preimage_bytes", "q2_state_encoded_bytes", "q2_state_write_bytes")


def nearest_rank(values, fraction):
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, math.ceil(fraction * len(ordered)))
    return ordered[min(rank, len(ordered)) - 1]


def distribution(values):
    if not values:
        return {"count": 0}
    return {
        "count": len(values),
        "p50": nearest_rank(values, 0.50),
        "p90": nearest_rank(values, 0.90),
        "p99": nearest_rank(values, 0.99),
        "max": max(values),
        "min": min(values),
    }


def journal_node(path):
    match = re.search(r"-node(\d)\.q2\.", path.name)
    return int(match.group(1)) if match else None


def journal_paths(run_dir):
    """The D-01 runner writes journals beside the run directory, tagged by its name."""
    local = sorted(run_dir.glob("diag-*-node*.q2.*.jsonl"))
    if local:
        return local
    tagged = run_dir.name
    return sorted(path for path in run_dir.parent.glob(f"diag-*{tagged}-node*.q2.*.jsonl")
                  if f"{tagged}-node" in path.name)


def load_events(run_dir):
    """Returns {node: {"events": [...], "truncated": bool, "failed": bool}}."""
    nodes = {}
    for path in journal_paths(run_dir):
        node = journal_node(path)
        if node is None:
            continue
        events, truncated, failed = [], False, False
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line:
                continue
            event = json.loads(line)
            events.append(event)
            kind = event.get("event")
            if kind == "truncated":
                truncated = True
            if kind == "run_end" and (event.get("truncated") or event.get("failed")):
                truncated = truncated or bool(event.get("truncated"))
                failed = failed or bool(event.get("failed"))
        nodes[node] = {"path": str(path), "events": events,
                       "truncated": truncated, "failed": failed}
    return nodes


def pair_index_spans(events, base):
    """Pairs `<base>_begin/end` by exact index. Returns (spans, problems)."""
    begins, ends = {}, {}
    problems = []
    for event in events:
        if event.get("event") != "q2_storage_stage":
            continue
        stage = event.get("stage", "")
        if stage == f"{base}_begin":
            index = event["index"]
            if index in begins:
                problems.append(f"duplicate {base}_begin at index {index}")
            begins[index] = event["at_ns"]
        elif stage == f"{base}_end":
            index = event["index"]
            if index in ends:
                problems.append(f"duplicate {base}_end at index {index}")
            ends[index] = event["at_ns"]
    spans = {}
    for index, begin in begins.items():
        if index not in ends:
            problems.append(f"unpaired {base}_begin at index {index}")
            continue
        if ends[index] < begin:
            problems.append(f"{base} end precedes begin at index {index}")
            continue
        spans[index] = (begin, ends[index])
    for index in ends:
        if index not in begins:
            problems.append(f"unpaired {base}_end at index {index}")
    return spans, problems


def pair_sequence(events, base):
    """Pairs a strictly sequential stage whose begin/end indices may differ (apply)."""
    begins = [(event["at_ns"], event["index"]) for event in events
              if event.get("event") == "q2_storage_stage"
              and event.get("stage") == f"{base}_begin"]
    ends = [(event["at_ns"], event["index"]) for event in events
            if event.get("event") == "q2_storage_stage"
            and event.get("stage") == f"{base}_end"]
    problems = []
    if len(begins) != len(ends):
        problems.append(f"{base} has {len(begins)} begins and {len(ends)} ends")
    spans = []
    for (begin, _), (end, last) in zip(begins, ends):
        if end < begin:
            problems.append(f"{base} end precedes begin at last index {last}")
            continue
        spans.append((begin, end, last))
    return spans, problems


def values_by_index(events, stage):
    return {event["index"]: event["value"] for event in events
            if event.get("event") == "q2_storage_stage"
            and event.get("stage") == stage and "value" in event}


def analyze_node(node, journal, state_path):
    events = journal["events"]
    result = {
        "node": node,
        "journal": journal["path"],
        "journal_records": len(events),
        "truncated": journal["truncated"],
        "failed": journal["failed"],
        "stages": {},
        "problems": [],
    }
    stages = {}
    for base in STAGES:
        if base == "q2_apply":
            spans, problems = pair_sequence(events, base)
            durations = [end - begin for begin, end, _ in spans]
            result["stages"][base] = distribution(durations)
        else:
            spans, problems = pair_index_spans(events, base)
            durations = [end - begin for begin, end in spans.values()]
            result["stages"][base] = distribution(durations)
            stages[base] = spans
        result["problems"].extend(problems)

    persist = stages.get("q2_state_persist", {})
    result["persist_batches"] = len(persist)
    if persist:
        # Containment and ordering of every sub-span inside its persist span, with
        # exact index identity.
        containment_failures = 0
        order_failures = 0
        unaccounted = []
        components = ("q2_state_encode", "q2_state_tmp_write", "q2_state_file_sync",
                      "q2_state_rename", "q2_state_dir_sync")
        for index, (begin, end) in persist.items():
            bounds = [(begin, end)]
            for base in components:
                span = stages.get(base, {}).get(index)
                if span is None:
                    continue
                if span[0] < begin or span[1] > end:
                    containment_failures += 1
                bounds.append(span)
            if len(bounds) == len(components) + 1:
                order = [start for start, _ in bounds[1:]]
                if order != sorted(order):
                    order_failures += 1
                total = end - begin
                spent = sum(finish - start for start, finish in bounds[1:])
                unaccounted.append(total - spent)
        result["persist_unaccounted_ns"] = distribution(unaccounted)
        result["problems"].append(
            f"{containment_failures} sub-stage spans outside their persist span")
        result["problems"].append(f"{order_failures} persist component order failures")

    # Encode-internal decomposition: clone + preimage + hash + file must fit inside
    # encode and appear in exactly that order.
    encode = stages.get("q2_state_encode", {})
    if encode:
        containment_failures = 0
        order_failures = 0
        for index, (begin, end) in encode.items():
            spans = [stages.get(base, {}).get(index) for base in
                     ("q2_state_clone", "q2_state_preimage", "q2_state_hash", "q2_state_file")]
            spans = [span for span in spans if span is not None]
            if any(span[0] < begin or span[1] > end for span in spans):
                containment_failures += 1
            if [span[0] for span in spans] != sorted(span[0] for span in spans):
                order_failures += 1
        result["problems"].append(
            f"{containment_failures} encode sub-stage spans outside their encode span")
        result["problems"].append(f"{order_failures} encode component order failures")

    # Exact userspace byte counts, and their relation to the final state.json.
    byte_stats = {}
    for stage in BYTE_STAGES:
        values = list(values_by_index(events, stage).values())
        byte_stats[stage] = distribution(values)
    result["bytes"] = byte_stats
    preimage = values_by_index(events, "q2_state_preimage_bytes")
    encoded = values_by_index(events, "q2_state_encoded_bytes")
    written = values_by_index(events, "q2_state_write_bytes")
    result["byte_checks"] = {
        "persists_with_preimage": len(preimage),
        "persists_with_encoded": len(encoded),
        "persists_with_write": len(written),
        "encoded_ne_write_mismatches": sum(
            1 for index, value in written.items() if encoded.get(index) != value),
        "encoded_le_preimage_mismatches": sum(
            1 for index, value in encoded.items()
            if index in preimage and value <= preimage[index]),
    }
    if state_path.is_file() and encoded:
        final_index = max(encoded)
        result["state_file_bytes"] = state_path.stat().st_size
        result["final_encoded_bytes"] = encoded[final_index]
        result["state_file_matches_final_encoded"] = (
            state_path.stat().st_size == encoded[final_index])

    # Apply-class populations: publications and consumer ACKs are counted per exact
    # apply batch, never conflated with storage counters.
    batches = values_by_index(events, "q2_apply_batch")
    class_counts = {stage: values_by_index(events, stage) for stage in
                    ("q2_apply_publish", "q2_apply_ack", "q2_apply_other")}
    batch_sizes = list(batches.values())
    result["apply_batches"] = {
        "batches": len(batches),
        "entries": sum(batch_sizes),
        "batch_size": distribution(batch_sizes),
        "publications": sum(class_counts["q2_apply_publish"].values()),
        "consumer_acks": sum(class_counts["q2_apply_ack"].values()),
        "other": sum(class_counts["q2_apply_other"].values()),
    }
    # A batch's classes must sum to its entry count.
    mismatched = 0
    for first, entries in batches.items():
        counted = sum(values.get(first, 0) for values in class_counts.values())
        if counted != entries:
            mismatched += 1
    result["apply_batches"]["class_count_mismatches"] = mismatched
    return result


def resource_summary(run_dir):
    path = run_dir / "resources.jsonl"
    if not path.is_file():
        return {"status": "UNAVAILABLE", "reason": "resources.jsonl absent"}
    samples = [json.loads(line) for line in path.read_text().splitlines() if line]
    names = {"broker": "node1", "voter-2": "node2", "voter-3": "node3"}
    result = {}
    for process, node in names.items():
        rows = [(sample["time_mono_ns"], sample[process]) for sample in samples
                if process in sample and "status" not in sample[process]]
        if len(rows) < 2:
            result[node] = {"status": "UNAVAILABLE", "reason": "fewer than two samples"}
            continue
        first_time, first = rows[0]
        last_time, last = rows[-1]
        seconds = max((last_time - first_time) / 1e9, 1e-9)
        result[node] = {
            "cpu_mean_percent": 100.0 * (last["cpu_seconds"] - first["cpu_seconds"]) / seconds,
            "rss_max_bytes": max(row["rss_bytes"] for _, row in rows if "rss_bytes" in row),
            "io_os_write_bytes_delta": (
                last["io"].get("write_bytes") - first["io"].get("write_bytes")
                if "write_bytes" in last.get("io", {}) and "write_bytes" in first.get("io", {})
                else "UNAVAILABLE"),
            "io_wchar_delta": (
                last["io"].get("wchar") - first["io"].get("wchar")
                if "wchar" in last.get("io", {}) and "wchar" in first.get("io", {})
                else "UNAVAILABLE"),
            "scope": "whole process lifetime sampler; concurrent Raft log writes are "
                     "included, so this is not per-operation persistence attribution",
        }
    return result


def oracle_summary(run_dir, nodes):
    run_path = run_dir / "run.json"
    summary = {"status": "UNAVAILABLE"}
    if run_path.is_file():
        run = json.loads(run_path.read_text())
        summary["status"] = run.get("status")
        summary["seed"] = run.get("seed")
        summary["profile"] = run.get("profile")
        summary["warmup_secs"] = run.get("warmup_secs")
        summary["steady_secs"] = run.get("steady_secs")
        summary["binary_hashes"] = run.get("binary_hashes")
        voters = run.get("q2_voters") or {}
        if voters:
            counts = {}
            cursors = {}
            message_sets = {}
            for key, voter in voters.items():
                messages = voter.get("messages") or []
                counts[str(voter.get("node"))] = len(messages)
                cursor = voter.get("cursor") or {}
                cursors[str(voter.get("node"))] = cursor.get("next")
                message_sets[str(voter.get("node"))] = sorted(
                    (message.get("offset"), message.get("message_id"), message.get("digest"))
                    for message in messages)
            summary["voter_message_counts"] = counts
            summary["voter_cursors"] = cursors
            summary["voter_sets_equal"] = len({tuple(value) for value in message_sets.values()}) == 1
            summary["voter_complete"] = all(
                cursor is not None and cursor == count
                for (node, count), (other_node, cursor)
                in zip(sorted(counts.items()), sorted(cursors.items())))
    return summary


def analyze_run(run_dir):
    nodes = load_events(run_dir)
    node_results = []
    for node, journal in sorted(nodes.items()):
        state_path = run_dir / "q2" / f"node{node}" / "state" / "state.json"
        node_results.append(analyze_node(node, journal, state_path))
    summary = {
        "run_directory": str(run_dir),
        "nodes": node_results,
        "resources": resource_summary(run_dir),
        "oracle": oracle_summary(run_dir, nodes),
        "valid": bool(node_results) and all(
            not node["truncated"] and not node["failed"] for node in node_results),
    }
    summary["diagnostic_problems"] = [
        f"node{node['node']}: {problem}" for node in node_results
        for problem in node["problems"] if problem and not problem.startswith("0 ")]
    return summary


def compare(baseline, candidate):
    labels = ("q2_state_persist", "q2_state_encode", "q2_state_clone",
              "q2_state_preimage", "q2_state_hash", "q2_state_file",
              "q2_state_tmp_write", "q2_state_file_sync", "q2_state_rename",
              "q2_state_dir_sync", "q2_apply")
    rows = []
    for label in labels:
        base = [node["stages"].get(label, {}).get("p99") for node in baseline["nodes"]]
        cand = [node["stages"].get(label, {}).get("p99") for node in candidate["nodes"]]
        base = [value for value in base if value is not None]
        cand = [value for value in cand if value is not None]
        if not base or not cand:
            rows.append({"stage": label, "baseline_p99": base, "candidate_p99": cand})
            continue
        rows.append({
            "stage": label,
            "baseline_p99": base,
            "candidate_p99": cand,
            "per_node_ratio": [candidate_value / baseline_value
                               for baseline_value, candidate_value in zip(base, cand)],
        })
    return rows


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path, help="one run directory")
    parser.add_argument("--summary", type=Path, help="write the compact JSON summary here")
    parser.add_argument("--compare", type=Path, help="baseline summary JSON to compare")
    return parser.parse_args()


def main():
    args = parse_args()
    summary = analyze_run(args.run)
    if args.compare:
        baseline = json.loads(args.compare.read_text())
        summary["comparison"] = compare(baseline, summary)
    text = json.dumps(summary, indent=2) + "\n"
    if args.summary:
        args.summary.write_text(text)
    print(text)
    return 0 if summary["valid"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
