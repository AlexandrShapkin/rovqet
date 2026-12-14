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
    "q2_store_txn",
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
BYTE_STAGES = ("q2_state_preimage_bytes", "q2_state_encoded_bytes", "q2_state_write_bytes", "q2_store_txn_bytes")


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
        if stage in (base, f"{base}_begin"):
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


def pair_request(events, begin_event, end_event):
    """Pairs client-request spans by exact request identity.

    A request id alone is scoped to one publisher connection, so the message identity
    is part of the key when both events carry it.
    """
    begins, ends = {}, {}
    problems = []

    def key(event):
        if "message_id" in event:
            return (event["request_id"], str(event["message_id"]))
        return (event["request_id"], None)

    for event in events:
        if event.get("event") == begin_event:
            identity = key(event)
            if identity in begins:
                problems.append(f"duplicate {begin_event} for identity {identity}")
            begins[identity] = event
        elif event.get("event") == end_event:
            identity = key(event)
            if identity in ends:
                problems.append(f"duplicate {end_event} for identity {identity}")
            ends[identity] = event
    spans = []
    for identity, begin in begins.items():
        end = ends.get(identity)
        if end is None:
            problems.append(f"unpaired {begin_event} for identity {identity}")
            continue
        if end["at_ns"] < begin["at_ns"]:
            problems.append(f"{end_event} precedes {begin_event} for identity {identity}")
            continue
        spans.append((begin, end))
    return spans, problems


def overlap(begin, end, other_begin, other_end):
    return max(0, min(end, other_end) - max(begin, other_begin))


def propose_overlap(events):
    """Same-process proposal spans and their overlap with storage stages.

    Both sides come from this process's monotonic clock, so containment is an exact
    observation. It does not attribute cross-process latency or clock differences.
    """
    proposals, problems = pair_request(events, "q2_propose_begin", "q2_propose_end")
    persist, persist_problems = pair_index_spans(events, "q2_state_persist")
    log_append, log_problems = pair_index_spans(events, "q2_log_append")
    problems.extend(persist_problems + log_problems)
    persist_spans = sorted(persist.values())
    log_spans = sorted(log_append.values())
    durations, persist_overlap, log_overlap, persist_hits, log_hits = [], [], [], 0, 0
    for begin, end in proposals:
        start, finish = begin["at_ns"], end["at_ns"]
        durations.append(finish - start)
        persist_total = sum(overlap(start, finish, span[0], span[1]) for span in persist_spans)
        log_total = sum(overlap(start, finish, span[0], span[1]) for span in log_spans)
        persist_overlap.append(persist_total)
        log_overlap.append(log_total)
        persist_hits += int(persist_total > 0)
        log_hits += int(log_total > 0)
    return {
        "proposals": len(proposals),
        "duration": distribution(durations),
        "proposals_overlapping_persist": persist_hits,
        "proposals_overlapping_log_append": log_hits,
        "persist_overlap": distribution(persist_overlap),
        "log_append_overlap": distribution(log_overlap),
        "problems": problems,
    }


def generator_join(run_dir, events):
    """Identity joins broker proposal durations to generator send->ACK durations.

    Each duration is computed inside its own process from its own monotonic clock; the
    two clocks are never subtracted. The ratio is a derived comparison, not a causal or
    cross-process timestamp claim.
    """
    events_path = run_dir / "generator" / "events.jsonl"
    if not events_path.is_file():
        return {"status": "UNAVAILABLE", "reason": "generator events absent"}
    message_of, sent, acks = {}, {}, {}
    for line in events_path.read_text(encoding="utf-8").splitlines():
        event = json.loads(line)
        if event.get("lane") != "q2":
            continue
        kind = event.get("event")
        if kind == "offer" and "message_id" in event:
            message_of[event["id"]] = event["message_id"]
        elif kind == "sent":
            sent[event["id"]] = event["at_ns"]
        elif kind == "ack" and event.get("outcome") == "committed_quorum":
            acks[event["id"]] = event["at_ns"]
    send_ack = {}
    for identifier, ack_at in acks.items():
        if identifier in sent and identifier in message_of:
            send_ack[str(message_of[identifier])] = ack_at - sent[identifier]
    proposals, _ = pair_request(events, "q2_propose_begin", "q2_propose_end")
    ratios, matched = [], 0
    for begin, end in proposals:
        message = begin.get("message_id")
        if message in send_ack and send_ack[message] > 0:
            matched += 1
            ratios.append((end["at_ns"] - begin["at_ns"]) / send_ack[message])
    return {
        "matched_by_message_id": matched,
        "generator_send_ack": len(send_ack),
        "broker_propose_to_generator_send_ack_ratio": distribution(ratios),
        "scope": "durations from independent monotonic clocks; only the ratio is "
                 "reported, never a cross-process timestamp subtraction",
    }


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
    result["propose"] = propose_overlap(events)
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


def q1_storage_summary(run_dir):
    """Q1 append/sync spans by exact producer identity, when a Q1 lane ran.

    Values are same-process spans only. The optional generator join compares durations
    from independent clocks and never subtracts their timestamps.
    """
    paths = list(run_dir.parent.glob(f"diag-*{run_dir.name}-node1.q1.*.jsonl"))
    if not paths:
        return {"status": "NOT_RUN", "reason": "no Q1 journal for this run"}
    events = []
    truncated = failed = False
    for line in paths[0].read_text(encoding="utf-8").splitlines():
        if not line:
            continue
        event = json.loads(line)
        events.append(event)
        if event.get("event") == "truncated":
            truncated = True
        if event.get("event") == "run_end":
            truncated = truncated or bool(event.get("truncated"))
            failed = failed or bool(event.get("failed"))
    identity = ("producer_id", "producer_epoch", "sequence", "message_id")
    begins = defaultdict(dict)
    spans = defaultdict(dict)
    problems = []
    for event in events:
        if event.get("event") != "q1_durable_stage":
            continue
        stage = event.get("stage", "")
        for base in ("q1_append", "q1_sync"):
            if stage == f"{base}_begin" or stage == f"{base}_end":
                key = tuple(event[field] for field in identity)
                if stage.endswith("_begin"):
                    if key in begins[base]:
                        problems.append(f"duplicate {base}_begin for {key}")
                    begins[base][key] = event["at_ns"]
                else:
                    if key in spans[base]:
                        problems.append(f"duplicate {base}_end for {key}")
                    begin = begins[base].get(key)
                    if begin is None:
                        problems.append(f"unpaired {base}_end for {key}")
                        continue
                    spans[base][key] = event["at_ns"] - begin
    generator = run_dir / "generator" / "events.jsonl"
    send_ack, message_of = {}, {}
    if generator.is_file():
        sent = {}
        for line in generator.read_text(encoding="utf-8").splitlines():
            event = json.loads(line)
            if event.get("lane") != "q1":
                continue
            if event.get("event") == "offer" and "message_id" in event:
                message_of[event["id"]] = str(event["message_id"])
            elif event.get("event") == "sent":
                sent[event["id"]] = event["at_ns"]
            elif event.get("event") == "ack" and event.get("outcome") == "committed_local":
                if event["id"] in sent and event["id"] in message_of:
                    send_ack[message_of[event["id"]]] = event["at_ns"] - sent[event["id"]]
    matched = 0
    ratios = []
    for key, sync in spans["q1_sync"].items():
        message = key[3]
        if message in send_ack and send_ack[message] > 0:
            matched += 1
            ratios.append((spans["q1_append"].get(key, 0) + sync) / send_ack[message])
    return {
        "journal": str(paths[0]),
        "truncated": truncated,
        "failed": failed,
        "messages": len(spans["q1_sync"]),
        "append": distribution(list(spans["q1_append"].values())),
        "sync": distribution(list(spans["q1_sync"].values())),
        "generator_matched": matched,
        "append_plus_sync_to_generator_send_ack_ratio": distribution(ratios),
        "problems": problems,
        "scope": "same-process Q1 worker spans; no WAL server_timestamp latency and no "
                 "cross-process timestamp subtraction",
    }


def analyze_run(run_dir):
    nodes = load_events(run_dir)
    node_results = []
    for node, journal in sorted(nodes.items()):
        state_path = run_dir / "q2" / f"node{node}" / "state" / "state.json"
        node_results.append(analyze_node(node, journal, state_path))
    oracle = oracle_summary(run_dir, nodes)
    diagnostics_valid = bool(node_results) and all(
        not node["truncated"] and not node["failed"] for node in node_results)
    oracle_valid = (oracle.get("status") == "COMPLETE"
                    and oracle.get("voter_complete") is True
                    and oracle.get("voter_sets_equal") is True)
    leader = max(nodes.items(), key=lambda item: len(
        [event for event in item[1]["events"]
         if event.get("event") == "q2_propose_begin"]), default=None)
    generator = (generator_join(run_dir, leader[1]["events"])
                 if leader is not None else {"status": "UNAVAILABLE"})
    summary = {
        "run_directory": str(run_dir),
        "nodes": node_results,
        "resources": resource_summary(run_dir),
        "oracle": oracle,
        "generator_propose_join": generator,
        "q1_storage": q1_storage_summary(run_dir),
        "diagnostics_valid": diagnostics_valid,
        "oracle_valid": oracle_valid,
        "valid": diagnostics_valid and oracle_valid,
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


def pair_runs(side_runs):
    by_name = defaultdict(dict)
    for side, runs in side_runs.items():
        for run in runs:
            by_name[Path(run["run_directory"]).parent.name][side] = run
    comparisons = []
    for name, pair in sorted(by_name.items()):
        if "baseline" not in pair or "candidate" not in pair:
            continue
        baseline, candidate = pair["baseline"], pair["candidate"]
        by_node = {}
        for old, new in zip(baseline["nodes"], candidate["nodes"]):
            stages = {}
            for stage in ("q2_state_persist", "q2_state_encode", "q2_state_file",
                          "q2_state_preimage", "q2_state_hash", "q2_state_file_sync",
                          "q2_state_dir_sync", "q2_apply"):
                stages[stage] = {
                    "baseline": {key: old["stages"][stage].get(key) for key in ("p50", "p99")},
                    "candidate": {key: new["stages"][stage].get(key) for key in ("p50", "p99")},
                }
            by_node[str(old["node"])] = stages
        comparisons.append({
            "run": name,
            "baseline_valid": baseline["valid"],
            "candidate_valid": candidate["valid"],
            "stages": by_node,
        })
    return comparisons


def corpus(root):
    """Analyzes every `<side>/<run>/<profile-run>` directory under one results root."""
    sides = {}
    for side in sorted(path for path in root.iterdir() if path.is_dir()):
        runs = []
        for run in sorted(path for path in side.iterdir() if path.is_dir()):
            inner = [path for path in run.iterdir()
                     if path.is_dir() and (path / "run.json").is_file()]
            for directory in inner:
                runs.append(analyze_run(directory))
        sides[side.name] = runs
    return {"schema": "rovqet-q2-persistence-corpus-v1", "root": str(root),
            "sides": sides, "comparisons": pair_runs(sides)}


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path, nargs="?", help="one run directory")
    parser.add_argument("--summary", type=Path, help="write the compact JSON summary here")
    parser.add_argument("--compare", type=Path, help="baseline summary JSON to compare")
    parser.add_argument("--corpus-root", type=Path,
                        help="results root with baseline/candidate/mixed sides")
    parser.add_argument("--corpus-out", type=Path, help="write the corpus JSON here")
    return parser.parse_args()


def main():
    args = parse_args()
    if args.corpus_root is not None:
        document = corpus(args.corpus_root)
        text = json.dumps(document, indent=2) + "\n"
        if args.corpus_out:
            args.corpus_out.write_text(text)
        print(f"corpus runs: {sum(len(runs) for runs in document['sides'].values())}")
        return 0
    if args.run is None:
        raise SystemExit("a run directory or --corpus-root is required")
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
