#!/usr/bin/env python3
"""Independent raw-event oracle for the isolated M0.1f M0-C trials.

Stdlib-only. Recomputes scheduler, placement and durable-shard grouping metrics and
verdicts from frozen profiles/passport and raw JSONL journals; never trusts adapter
summary counters for correctness or aggregate metrics.
"""
from __future__ import annotations

import argparse
import copy
import datetime as dt
import hashlib
import json
import math
import platform
import sys
from pathlib import Path
from typing import Any

SCHEMA = 1
CAMPAIGN = "m0.1f-m0c"
MASK64 = (1 << 64) - 1
GOLDEN = 0x9E3779B97F4A7C15
CLASS_NAMES = ["control", "interactive", "telemetry", "bulk"]
CLASS_PATTERN = [0, 3, 2, 3, 1, 3, 2, 3, 1, 3, 2, 3, 1, 3, 2, 3, 2, 3, 2, 3]


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def load_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def load_jsonl(path: Path) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as f:
        for lineno, line in enumerate(f, 1):
            line = line.strip()
            if not line:
                continue
            try:
                events.append(json.loads(line))
            except Exception as exc:
                raise ValueError(f"{path}:{lineno}: invalid JSON: {exc}") from exc
    return events


def nearest_rank(values: list[int], percent: int) -> int | None:
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, (percent * len(ordered) + 99) // 100)
    rank = min(rank, len(ordered))
    return int(ordered[rank - 1])


def median(values: list[int]) -> int | None:
    filtered = [v for v in values if isinstance(v, int)]
    if not filtered:
        return None
    ordered = sorted(filtered)
    return int(ordered[len(ordered) // 2])


def quantile_summary(values: list[int]) -> dict[str, Any]:
    if not values:
        return {"count": 0, "min": None, "p50": None, "p95": None, "p99": None, "max": None}
    ordered = sorted(values)
    return {
        "count": len(ordered),
        "min": int(ordered[0]),
        "p50": nearest_rank(ordered, 50),
        "p95": nearest_rank(ordered, 95),
        "p99": nearest_rank(ordered, 99),
        "max": int(ordered[-1]),
    }


# ---------------------------------------------------------------- deterministic model
def mix64(x: int) -> int:
    x = (x + GOLDEN) & MASK64
    value = x
    value = ((value ^ (value >> 30)) * 0xBF58476D1CE4E5B9) & MASK64
    value = ((value ^ (value >> 27)) * 0x94D049BB133111EB) & MASK64
    return (value ^ (value >> 31)) & MASK64


def rotl64(value: int, shift: int) -> int:
    return ((value << shift) | (value >> (64 - shift))) & MASK64


def workload_payload(seed: int, item_id: int, size: int) -> bytes:
    assert size >= 8
    out = bytearray(item_id.to_bytes(8, "big"))
    state = (seed ^ rotl64(item_id, 17)) & MASK64
    while len(out) < size:
        word = mix64(state).to_bytes(8, "big")
        take = min(8, size - len(out))
        out.extend(word[:take])
        state = (state + GOLDEN) & MASK64
    return bytes(out[:size])


def payload_digest(seed: int, item_id: int, size: int) -> str:
    return sha256_bytes(workload_payload(seed, item_id, size))


def class_for(seed: int, item_id: int) -> int:
    return CLASS_PATTERN[(item_id + (seed % 20)) % 20]


def gap_fixed(seed: int, item_id: int) -> int:
    return 32768 + ((mix64(seed ^ ((item_id * 0x9E3779B97F4A7C15) & MASK64) ^ 0x6A09E667) >> 48) & 0xFFFF)


def scheduler_schedules(seed: int, capacity: int, load_percent: int, duration_ns: int) -> list[int]:
    denominator = 65536 * capacity * load_percent
    schedules = []
    cumulative_units = 0
    item_id = 0
    while True:
        scheduled = cumulative_units * 100_000_000_000 // denominator
        if scheduled >= duration_ns:
            break
        schedules.append(scheduled)
        cumulative_units += gap_fixed(seed, item_id)
        item_id += 1
    return schedules


def hash_u64(text: str) -> int:
    return int.from_bytes(hashlib.sha256(text.encode()).digest()[:8], "big")


def partition_key(pid: int) -> str:
    return f"1:9:{pid}"


def rendezvous_order(nodes: list[dict[str, Any]], alive: set[int], key: str) -> list[dict[str, Any]]:
    scored = []
    for node in nodes:
        if node["node"] not in alive:
            continue
        score = hash_u64(f"rvq-rv:{node['node']}:{key}")
        scored.append((score, node))
    scored.sort(key=lambda pair: (-pair[0], pair[1]["node"]))
    return [node for _, node in scored]


def ring_order(nodes: list[dict[str, Any]], alive: set[int], key: str, vnodes: int) -> list[dict[str, Any]]:
    tokens = []
    for node in nodes:
        for v in range(vnodes):
            token = hash_u64(f"rvq-ring:node:{node['node']}:vnode:{v}")
            tokens.append((token, node["node"], v, node))
    tokens.sort(key=lambda item: (item[0], item[1]))
    if not tokens:
        return []
    position = hash_u64(f"rvq-ring-key:{key}")
    start = 0
    for index, token in enumerate(tokens):
        if token[0] >= position:
            start = index
            break
    ordered: list[dict[str, Any]] = []
    seen: set[int] = set()
    for offset in range(len(tokens)):
        _, node_id, _, node = tokens[(start + offset) % len(tokens)]
        if node_id in alive and node_id not in seen:
            seen.add(node_id)
            ordered.append(node)
    return ordered


def owner_and_replicas(candidate: str, nodes: list[dict[str, Any]], alive: set[int], pid: int, replicas: int, vnodes: int) -> tuple[int, list[tuple[int, str]]]:
    key = partition_key(pid)
    if candidate == "rendezvous":
        ordered = rendezvous_order(nodes, alive, key)
    elif candidate == "consistent_ring":
        ordered = ring_order(nodes, alive, key, vnodes)
    else:
        raise ValueError(f"unknown placement candidate {candidate}")
    if not ordered:
        return 0, []
    owner = ordered[0]["node"]
    want = max(1, min(replicas, len(ordered)))
    chosen: list[tuple[int, str]] = []
    used: set[int] = set()
    racks: set[str] = set()
    for node in ordered:
        if len(chosen) >= want:
            break
        if node["rack"] not in racks:
            racks.add(node["rack"])
            chosen.append((node["node"], node["rack"]))
            used.add(node["node"])
    for node in ordered:
        if len(chosen) >= want:
            break
        if node["node"] not in used:
            used.add(node["node"])
            chosen.append((node["node"], node["rack"]))
    return owner, chosen


def desired_owners(candidate: str, nodes: list[dict[str, Any]], alive: set[int], partitions: int, replicas: int, vnodes: int) -> tuple[list[int], list[list[tuple[int, str]]]]:
    owners = []
    replicas_list = []
    for pid in range(partitions):
        owner, reps = owner_and_replicas(candidate, nodes, alive, pid, replicas, vnodes)
        owners.append(owner)
        replicas_list.append(reps)
    return owners, replicas_list


def placement_request_partition(settings: dict[str, Any], seed: int, item_id: int, hot: bool) -> int:
    if hot:
        return settings["hot_partition"] % settings["partitions"]
    value = (seed ^ ((item_id * 0x9E3779B97F4A7C15) & MASK64) ^ 0x51ED270B) & MASK64
    return mix64(value) % settings["partitions"]


def placement_entry_node(settings: dict[str, Any], alive: set[int], seed: int, item_id: int) -> int:
    nodes = [entry["node"] for entry in settings["nodes"] if entry["node"] in alive]
    index = mix64(seed ^ item_id ^ 0xE1) % len(nodes)
    return nodes[index]


def mutation_action(k: int) -> tuple[str, int]:
    target = 5 - ((k // 2) % 4)
    return ("remove" if k % 2 == 0 else "add"), target


def q1_plan(settings: dict[str, Any], seed: int, candidate: str) -> tuple[int, list[list[dict[str, Any]]]]:
    grouping_candidates = {c["name"]: c for c in settings["q1_candidates"]}
    group_size = grouping_candidates[candidate]["partitions_per_shard"]
    p = settings["q1_partitions"]
    next_logical = [0] * p
    next_id = 0
    rounds: list[list[dict[str, Any]]] = []
    if settings["mode"] == "hot_partition":
        for r in range(settings["q1_hot_rounds"]):
            round_messages = []
            for _ in range(settings["q1_hot_per_round"]):
                pid = 0
                item_id = next_id
                next_id += 1
                payload = workload_payload(seed, item_id, settings["payload_bytes"])
                round_messages.append({"id": item_id, "partition": pid, "logical_offset": next_logical[pid], "digest": sha256_bytes(payload), "payload_bytes": len(payload)})
                next_logical[pid] += 1
            for j in range(settings["q1_cold_per_round"]):
                pid = 1 + ((r * settings["q1_cold_per_round"] + j) % (p - 1))
                item_id = next_id
                next_id += 1
                payload = workload_payload(seed, item_id, settings["payload_bytes"])
                round_messages.append({"id": item_id, "partition": pid, "logical_offset": next_logical[pid], "digest": sha256_bytes(payload), "payload_bytes": len(payload)})
                next_logical[pid] += 1
            rounds.append(round_messages)
    else:
        for _ in range(settings["q1_rounds"]):
            round_messages = []
            for pid in range(p):
                item_id = next_id
                next_id += 1
                payload = workload_payload(seed, item_id, settings["payload_bytes"])
                round_messages.append({"id": item_id, "partition": pid, "logical_offset": next_logical[pid], "digest": sha256_bytes(payload), "payload_bytes": len(payload)})
                next_logical[pid] += 1
            rounds.append(round_messages)
    return group_size, rounds


def q2_expected_writes(settings: dict[str, Any], mode: str, group_size: int) -> list[tuple[int, int]]:
    """Returns list of (global_id, partition_id) in publish order."""
    partitions = settings["q2_partitions"]
    writes: list[tuple[int, int]] = []
    if mode == "catchup_snapshot":
        initial = settings["q2_catchup_initial_writes"]
        post = settings["q2_catchup_post_snapshot_writes"]
        per_shard = min(partitions, group_size)
        for index in range(initial):
            writes.append((index, index % per_shard))
        for index in range(post):
            writes.append((initial + index, index % per_shard))
    else:
        count = settings["q2_hot_writes"] if mode == "hot_partition" else settings["q2_uniform_writes"]
        for index in range(count):
            if mode == "hot_partition":
                hot = ((index * settings["q2_hot_fraction_percent"]) % 100) < settings["q2_hot_fraction_percent"]
                if hot:
                    pid = 0
                else:
                    pid = 1 + (index % max(1, partitions - 1))
            else:
                pid = index % partitions
            writes.append((index, pid))
    return writes


def profile_settings(profiles: dict[str, Any], profile_id: str) -> tuple[str, dict[str, Any], dict[str, Any]]:
    profile = profiles["profiles"][profile_id]
    experiment = profile["experiment"]
    defaults = profiles["experiment_defaults"][experiment]
    settings = copy.deepcopy(defaults)
    settings.update(copy.deepcopy(profile.get("settings", {})))
    settings.pop("candidates", None)
    return experiment, profile, settings


def profile_candidates(profiles: dict[str, Any], profile_id: str) -> list[str]:
    profile = profiles["profiles"][profile_id]
    experiment = profile["experiment"]
    defaults = profiles["experiment_defaults"][experiment]
    if experiment == "grouping":
        layer = profile.get("settings", {}).get("layer", defaults.get("layer", "q1"))
        key = "q1_candidates" if layer == "q1" else "q2_candidates"
        return [candidate["name"] for candidate in defaults[key]]
    return list(defaults["candidates"])


def planned_runs(profiles: dict[str, Any], passport: dict[str, Any]) -> list[dict[str, Any]]:
    runs = []
    profile_order = profiles["profile_order"]
    if profile_order != passport["profile_order"]:
        raise ValueError("profile_order differs between profiles and passport")
    seeds = profiles["seeds"]
    blocks = int(profiles["blocks_per_profile"])
    if len(seeds) < blocks:
        raise ValueError("not enough seeds")
    for profile_index, profile_id in enumerate(profile_order):
        experiment, _profile, settings = profile_settings(profiles, profile_id)
        candidates = profile_candidates(profiles, profile_id)
        for block in range(blocks):
            rotation = (profile_index + block) % len(candidates)
            ordered = candidates[rotation:] + candidates[:rotation]
            seed = int(seeds[block])
            for candidate in ordered:
                run_id = f"{profile_id}-b{block}-{candidate}"
                config = {
                    "campaign": CAMPAIGN,
                    "profile": profile_id,
                    "experiment": experiment,
                    "candidate": candidate,
                    "seed": seed,
                    "block": block,
                    "settings": settings,
                }
                runs.append({
                    "run_id": run_id,
                    "profile": profile_id,
                    "experiment": experiment,
                    "candidate": candidate,
                    "seed": seed,
                    "block": block,
                    "settings": settings,
                    "config": config,
                })
    if len(runs) != int(passport["expected_runs"]):
        raise ValueError(f"planned run count {len(runs)} differs from passport {passport['expected_runs']}")
    return runs


# ---------------------------------------------------------------- scheduler reconcile
def reconcile_scheduler(run: dict[str, Any], events: list[dict[str, Any]]) -> dict[str, Any]:
    failures: list[str] = []
    settings = run["settings"]
    candidate = run["candidate"]
    seed = run["seed"]

    def check(condition: bool, message: str) -> None:
        if not condition:
            failures.append(message)

    header = events[0] if events else {}
    check(bool(events) and header.get("event") == "header", "missing header")
    if header:
        check(header.get("experiment") == "scheduler", "header experiment")
        check(header.get("profile") == run["profile"], "header profile")
        check(header.get("candidate") == candidate, "header candidate")
        check(header.get("seed") == seed and header.get("block") == run["block"], "header seed/block")
        check(canonical_json(header.get("settings")) == canonical_json(settings), "header settings differ from frozen config")
    schedules = scheduler_schedules(seed, settings["measured_capacity_per_sec"], settings["load_percent"], settings["duration_ns"])
    expected_offered = len(schedules)
    served_events = [e for e in events if e.get("event") == "served"]
    rejected_events = [e for e in events if e.get("event") == "rejected"]
    overhead_events = [e for e in events if e.get("event") == "overhead"]
    proc_events = [e for e in events if e.get("event") == "proc"]
    summary_events = [e for e in events if e.get("event") == "summary"]
    check(len(overhead_events) == 1, "overhead event count")
    check(len(proc_events) == 1, "proc event count")
    check(len(summary_events) == 1, "summary event count")
    seen_ids: dict[int, str] = {}
    class_served = [0, 0, 0, 0]
    class_admitted = [0, 0, 0, 0]
    class_rejected = [0, 0, 0, 0]
    class_waits: list[list[int]] = [[], [], [], []]
    max_depth = 0
    depth_bad = 0
    timeline: list[tuple[int, int]] = []
    for event in served_events:
        item_id = event.get("id")
        if not isinstance(item_id, int) or item_id < 0 or item_id >= expected_offered:
            failures.append(f"served id out of range: {item_id}")
            continue
        if item_id in seen_ids:
            failures.append(f"duplicate id {item_id}")
            continue
        seen_ids[item_id] = "served"
        class_index = class_for(seed, item_id)
        check(event.get("class") == CLASS_NAMES[class_index], f"served class mismatch id {item_id}")
        check(event.get("enqueue_ns") == schedules[item_id], f"served enqueue schedule mismatch id {item_id}")
        enqueue = event.get("enqueue_ns")
        dequeue = event.get("dequeue_ns")
        wait = event.get("wait_ns")
        if not all(isinstance(v, int) for v in (enqueue, dequeue, wait)):
            failures.append(f"served non-integer timing id {item_id}")
            continue
        check(dequeue >= enqueue, f"negative wait id {item_id}")
        check(wait == dequeue - enqueue, f"wait formula mismatch id {item_id}")
        class_served[class_index] += 1
        class_admitted[class_index] += 1
        class_waits[class_index].append(wait)
        limit = settings["capacity"] if class_index == 0 else settings["capacity"] - settings["control_reserve"]
        depth = event.get("depth_at_enqueue")
        if isinstance(depth, int):
            check(depth < limit, f"admitted depth {depth} not below limit {limit} id {item_id}")
            max_depth = max(max_depth, depth + 1)
        timeline.append((enqueue, 1))
        timeline.append((dequeue, -1))
    for event in rejected_events:
        item_id = event.get("id")
        if not isinstance(item_id, int) or item_id < 0 or item_id >= expected_offered:
            failures.append(f"rejected id out of range: {item_id}")
            continue
        if item_id in seen_ids:
            failures.append(f"duplicate id {item_id}")
            continue
        seen_ids[item_id] = "rejected"
        class_index = class_for(seed, item_id)
        check(event.get("class") == CLASS_NAMES[class_index], f"rejected class mismatch id {item_id}")
        check(event.get("reason") == "queue_full", f"rejected reason id {item_id}")
        check(event.get("attempt_ns") == schedules[item_id], f"rejected attempt schedule mismatch id {item_id}")
        limit = settings["capacity"] if class_index == 0 else settings["capacity"] - settings["control_reserve"]
        check(event.get("limit") == limit, f"rejected limit mismatch id {item_id}")
        depth = event.get("depth_at_enqueue")
        # CONTROL traffic may occupy the reserved part of the bounded queue, so a
        # non-CONTROL rejection observes depth >= its admission limit, not only ==.
        check(isinstance(depth, int) and depth >= limit, f"rejected depth {depth} < limit {limit} id {item_id}")
        class_rejected[class_index] += 1
        if isinstance(event.get("attempt_ns"), int):
            timeline.append((event["attempt_ns"], 1))
            timeline.append((event["attempt_ns"] + 1, -1))
    expected_ids = set(range(expected_offered))
    if set(seen_ids) != expected_ids:
        failures.append(
            f"offered id set mismatch missing={len(expected_ids - set(seen_ids))} extra={len(set(seen_ids) - expected_ids)}"
        )
    # independent queue depth bound from timestamp timeline
    timeline.sort(key=lambda pair: (pair[0], pair[1]))
    occupancy = 0
    peak = 0
    for _, delta in timeline:
        occupancy += delta
        peak = max(peak, occupancy)
    check(peak <= settings["capacity"], f"observed queue depth {peak} exceeds capacity {settings['capacity']}")
    check(occupancy == 0, "queue timeline did not drain to zero")
    # candidate must serve every admitted BULK item and never leave an admitted item behind
    check(class_served == class_admitted, "served differs from admitted counts")
    check(class_served[3] == class_admitted[3], "bulk fair service: admitted bulk not all served")
    overhead = {"ops_per_sample": None, "mean_ns_per_op": None, "p99_sample_ns": None}
    if overhead_events:
        event = overhead_events[0]
        check(event.get("ops_per_sample") == settings["overhead_ops_per_sample"], "overhead ops_per_sample")
        samples = event.get("sample_ns")
        if isinstance(samples, list) and len(samples) == settings["overhead_samples"] and all(isinstance(v, int) and v >= 0 for v in samples):
            ops = int(settings["overhead_ops_per_sample"]) * len(samples)
            total = sum(samples)
            per_op = total / ops if ops else 0.0
            overhead = {
                "ops_per_sample": event["ops_per_sample"],
                "mean_ns_per_op": per_op,
                "p99_sample_ns": nearest_rank(samples, 99),
                "samples": len(samples),
            }
        else:
            failures.append("overhead samples malformed")
    summary = summary_events[0] if summary_events else {}
    check(summary.get("offered") == expected_offered, "summary offered mismatch")
    check(summary.get("served") == len(served_events), "summary served mismatch")
    check(summary.get("rejected") == len(rejected_events), "summary rejected mismatch")
    check(summary.get("admitted") == len(served_events), "summary admitted mismatch")
    check(summary.get("class_served") == class_served, "summary class_served mismatch")
    check(summary.get("class_admitted") == class_admitted, "summary class_admitted mismatch")
    check(summary.get("class_rejected") == class_rejected, "summary class_rejected mismatch")
    check(summary.get("capacity") == settings["capacity"], "summary capacity")
    check(summary.get("control_reserve") == settings["control_reserve"], "summary reserve")
    proc_metrics: dict[str, Any] = {}
    if proc_events:
        event = proc_events[0]
        before = event.get("before", {})
        after = event.get("after", {})
        io_before = before.get("io")
        io_after = after.get("io")
        if isinstance(io_before, dict) and isinstance(io_after, dict):
            deltas = {key: io_after.get(key, 0) - io_before.get(key, 0) for key in ("rchar", "wchar", "syscr", "syscw", "read_bytes", "write_bytes")}
            check(all(value >= 0 for value in deltas.values()), "negative proc io delta")
            proc_metrics["io_delta"] = deltas
        stats_before = before.get("stats", {})
        stats_after = after.get("stats", {})
        for key in ("cpu_user_ticks", "cpu_system_ticks"):
            if isinstance(stats_before.get(key), int) and isinstance(stats_after.get(key), int):
                delta = stats_after[key] - stats_before[key]
                check(delta >= 0, f"negative cpu delta {key}")
                proc_metrics[f"{key}_delta"] = delta
        proc_metrics["peak_rss_kb"] = stats_after.get("peak_rss_kb")
    service_ns = max(1, 1_000_000_000 // int(settings["measured_capacity_per_sec"]))
    control_wait_p99 = nearest_rank(class_waits[0], 99)
    control_latency_p99 = (control_wait_p99 + service_ns) if isinstance(control_wait_p99, int) else None
    metrics = {
        "offered": expected_offered,
        "admitted": len(served_events),
        "rejected": len(rejected_events),
        "served": len(served_events),
        "rejected_by_class": class_rejected,
        "service_quantum_ns": service_ns,
        "wait_p99_ns": {CLASS_NAMES[i]: nearest_rank(class_waits[i], 99) for i in range(4)},
        "wait_p50_ns": {CLASS_NAMES[i]: nearest_rank(class_waits[i], 50) for i in range(4)},
        "wait_max_ns": {CLASS_NAMES[i]: (max(class_waits[i]) if class_waits[i] else None) for i in range(4)},
        "control_p99_ns": control_wait_p99,
        "control_latency_p99_ns": control_latency_p99,
        "bulk_p99_ns": nearest_rank(class_waits[3], 99),
        "all_p99_ns": nearest_rank([w for waits in class_waits for w in waits], 99),
        "bulk_max_wait_ns": max(class_waits[3]) if class_waits[3] else None,
        "depth_max": max_depth,
        "overhead": overhead,
        "proc": proc_metrics,
        "wall_ns": summary.get("wall_ns"),
    }
    return {
        "run_id": run["run_id"],
        "profile": run["profile"],
        "candidate": candidate,
        "block": run["block"],
        "seed": seed,
        "experiment": "scheduler",
        "status": "PASS" if not failures else "FAIL",
        "failures": failures,
        "metrics": metrics,
    }


# ---------------------------------------------------------------- placement reconcile
def reconcile_placement(run: dict[str, Any], events: list[dict[str, Any]]) -> dict[str, Any]:
    failures: list[str] = []
    settings = run["settings"]
    candidate = run["candidate"]
    mode = settings["mode"]

    def check(condition: bool, message: str) -> None:
        if not condition:
            failures.append(message)

    header = events[0] if events else {}
    check(bool(events) and header.get("event") == "header", "missing header")
    if header:
        check(header.get("experiment") == "placement", "header experiment")
        check(header.get("profile") == run["profile"], "header profile")
        check(header.get("candidate") == candidate, "header candidate")
        check(header.get("seed") == run["seed"] and header.get("block") == run["block"], "header seed/block")
        check(canonical_json(header.get("settings")) == canonical_json(settings), "header settings differ")
    partitions = settings["partitions"]
    nodes = settings["nodes"]
    all_alive = {node["node"] for node in nodes}
    replicas = settings["replicas"]
    vnodes = settings["ring_vnodes"]
    initial_owners, initial_reps = desired_owners(candidate, nodes, all_alive, partitions, replicas, vnodes)
    install_events = [e for e in events if e.get("event") == "metadata_install"]
    check(all(e.get("revision") == 1 for e in install_events), "initial install revision")
    check({e.get("node") for e in install_events} == all_alive, "initial install node set")
    partition_events = [e for e in events if e.get("event") == "partition"]
    check(len(partition_events) == partitions, "partition event count")
    owner_counts = {node["node"]: 0 for node in nodes}
    rack_coverage_ok = 0
    metrics: dict[str, Any] = {"mode": mode}
    if mode in ("uniform", "hot_key"):
        for event in partition_events:
            pid = event.get("partition")
            if not isinstance(pid, int) or pid < 0 or pid >= partitions:
                failures.append(f"partition id out of range {pid}")
                continue
            owner, reps = initial_owners[pid], initial_reps[pid]
            check(event.get("owner") == owner, f"owner mismatch partition {pid}")
            check(event.get("epoch") == 1, f"epoch mismatch partition {pid}")
            check(event.get("replicas") == [node for node, _ in reps], f"replicas mismatch partition {pid}")
            check(event.get("racks") == [rack for _, rack in reps], f"racks mismatch partition {pid}")
            owner_counts[owner] = owner_counts.get(owner, 0) + 1
            if len({rack for _, rack in reps}) == min(replicas, len({node["rack"] for node in nodes})):
                rack_coverage_ok += 1
        requests = [e for e in events if e.get("event") == "request"]
        expected_requests = settings["requests"]
        check(len(requests) == expected_requests, "request event count")
        request_node_counts = {node["node"]: 0 for node in nodes}
        hot_requests = 0
        hot_to_owner = 0
        route_ns = []
        hot_mode = mode == "hot_key"
        for event in requests:
            item_id = event.get("id")
            if not isinstance(item_id, int) or item_id < 0 or item_id >= expected_requests:
                failures.append(f"request id out of range {item_id}")
                continue
            hot = hot_mode and (item_id % 100) < settings["hot_fraction_percent"]
            pid = placement_request_partition(settings, run["seed"], item_id, hot)
            entry = placement_entry_node(settings, all_alive, run["seed"], item_id)
            owner = initial_owners[pid]
            expected_decision = "local" if entry == owner else "forward"
            expected_hops = 0 if entry == owner else 1
            check(event.get("hot") == hot, f"hot flag request {item_id}")
            check(event.get("partition") == pid, f"partition request {item_id}")
            check(event.get("entry_node") == entry, f"entry node request {item_id}")
            check(event.get("owner") == owner, f"owner request {item_id}")
            check(event.get("decision") == expected_decision, f"decision request {item_id}")
            check(event.get("target_node") == owner, f"target request {item_id}")
            check(event.get("hops") == expected_hops, f"hops request {item_id}")
            check(event.get("served") is True, f"served request {item_id}")
            if isinstance(event.get("route_ns"), int):
                route_ns.append(event["route_ns"])
            request_node_counts[owner] = request_node_counts.get(owner, 0) + 1
            if hot:
                hot_requests += 1
                if owner == initial_owners[settings["hot_partition"] % partitions]:
                    hot_to_owner += 1
        counts = list(owner_counts.values())
        metrics.update({
            "owner_counts": owner_counts,
            "owner_imbalance": (max(counts) - min(counts)) if counts else None,
            "rack_coverage_percent": 100.0 * rack_coverage_ok / partitions if partitions else 0.0,
            "request_node_counts": request_node_counts,
            "hot_requests": hot_requests,
            "hot_owner_share": (hot_to_owner / hot_requests) if hot_requests else None,
            "route_p99_ns": nearest_rank(route_ns, 99),
            "route_p50_ns": nearest_rank(route_ns, 50),
            "metadata_validate_ns": [e.get("validate_ns") for e in install_events],
            "metadata_install_ns": [e.get("install_ns") for e in install_events],
        })
    elif mode == "metadata_churn":
        rate = max(1, int(settings["mutation_rate_per_sec"]))
        total = max(1, rate * int(settings["duration_ms"]) // 1000)
        mutations = [e for e in events if e.get("event") == "mutation"]
        check(len(mutations) == total, "mutation count")
        alive = set(all_alive)
        owners = list(initial_owners)
        epochs = [1] * partitions
        total_changed = 0
        total_violations = 0
        changed_by_block = 0
        validate_ns_list = []
        install_ns_list = []
        for k in range(total):
            event = mutations[k] if k < len(mutations) else {}
            action, target = mutation_action(k)
            if action == "remove":
                if target not in alive:
                    failures.append(f"planned remove of absent node at {k}")
                alive.discard(target)
            else:
                if target in alive:
                    failures.append(f"planned add of present node at {k}")
                alive.add(target)
            old_owners = owners
            old_epochs = list(epochs)
            new_owners, _ = desired_owners(candidate, nodes, alive, partitions, replicas, vnodes)
            changed = 0
            violations = 0
            removed_before = 0
            new_epochs = list(epochs)
            for pid in range(partitions):
                if action == "remove" and old_owners[pid] == target:
                    removed_before += 1
                if old_owners[pid] != new_owners[pid]:
                    changed += 1
                    new_epochs[pid] += 1
                    if action == "remove":
                        if old_owners[pid] != target and old_owners[pid] in alive:
                            violations += 1
                    elif old_owners[pid] != target and old_owners[pid] in alive and new_owners[pid] != target:
                        violations += 1
            owners = new_owners
            epochs = new_epochs
            total_changed += changed
            total_violations += violations
            changed_by_block += changed
            check(event.get("index") == k, f"mutation index {k}")
            check(event.get("revision") == k + 2, f"mutation revision {k}")
            check(event.get("action") == action and event.get("target_node") == target, f"mutation action {k}")
            check(event.get("alive_nodes") == sorted(alive), f"mutation alive set {k}")
            check(event.get("changed_count") == changed and event.get("epoch_bumped") == changed, f"mutation changed count {k}")
            check(event.get("removed_owned_before") == removed_before, f"mutation removed-owned {k}")
            check(event.get("neighbor_violations") == violations, f"mutation neighbor violations {k}")
            check(violations == 0, f"neighbor isolation violation at {k}")
            check(event.get("installed_nodes") == len(alive), f"mutation installed nodes {k}")
            check(event.get("planned_offset_ns") == k * 1_000_000_000 // rate, f"mutation planned offset {k}")
            actual = event.get("actual_offset_ns")
            if isinstance(actual, int):
                check(actual >= k * 1_000_000_000 // rate, f"mutation pacing early at {k}")
            for flag in ("revision_regression_rejected", "stale_epoch_rejected", "refresh_ok", "loop_bound_rejected"):
                check(event.get(flag) is True, f"mutation {k} guard {flag}")
            check(event.get("refresh_decision") in ("local", "forward"), f"mutation {k} refresh decision")
            validate_ns_list.append(event.get("validate_ns"))
            install_ns_list.append(event.get("install_ns"))
        churn_summary = [e for e in events if e.get("event") == "churn_summary"]
        check(len(churn_summary) == 1, "churn summary count")
        if churn_summary:
            check(churn_summary[0].get("mutations") == total, "churn summary mutations")
            check(churn_summary[0].get("total_changed") == total_changed, "churn summary total_changed")
            check(churn_summary[0].get("total_neighbor_violations") == 0, "churn summary violations")
            check(churn_summary[0].get("final_alive_nodes") == sorted(alive), "churn summary final alive")
        # final partition mapping
        check(len(partition_events) == partitions, "final partition event count")
        for event in partition_events:
            pid = event.get("partition")
            if not isinstance(pid, int) or pid < 0 or pid >= partitions:
                failures.append(f"final partition id out of range {pid}")
                continue
            _, reps = owner_and_replicas(candidate, nodes, alive, pid, replicas, vnodes)
            check(event.get("owner") == owners[pid], f"final owner mismatch {pid}")
            check(event.get("epoch") == epochs[pid], f"final epoch mismatch {pid}")
            check(event.get("replicas") == [node for node, _ in reps], f"final replicas mismatch {pid}")
        metrics.update({
            "mutations": total,
            "total_changed": total_changed,
            "total_neighbor_violations": total_violations,
            "validate_ns_sum": sum(v for v in validate_ns_list if isinstance(v, int)),
            "install_ns_sum": sum(v for v in install_ns_list if isinstance(v, int)),
            "install_p99_ns": nearest_rank([v for v in install_ns_list if isinstance(v, int)], 99),
        })
    elif mode == "stale_map":
        transitions = max(1, int(settings["stale_transitions"]))
        per_transition = settings["stale_requests_per_transition"] if settings["stale_requests_per_transition"] > 0 else max(1, settings["requests"] // transitions)
        alive = set(all_alive)
        owners = list(initial_owners)
        epochs = [1] * partitions
        transition_events = [e for e in events if e.get("event") == "transition"]
        request_events = [e for e in events if e.get("event") == "request"]
        check(len(transition_events) == transitions, "transition event count")
        check(len(request_events) == transitions * per_transition, "stale request count")
        expired = [e for e in events if e.get("event") == "expired_check"]
        check(len(expired) == 1 and expired[0].get("rejected") is True and expired[0].get("decision") == "expired_authority", "expired authority check")
        stale_count = 0
        direct_count = 0
        route_ns = []
        total_requests = 0
        for k in range(transitions):
            action, target = mutation_action(k)
            if action == "remove":
                alive.discard(target)
            else:
                alive.add(target)
            old_epochs = list(epochs)
            new_owners, _ = desired_owners(candidate, nodes, alive, partitions, replicas, vnodes)
            changed_pids = []
            new_epochs = list(epochs)
            for pid in range(partitions):
                if owners[pid] != new_owners[pid]:
                    new_epochs[pid] += 1
                    changed_pids.append(pid)
            owners = new_owners
            epochs = new_epochs
            event = transition_events[k] if k < len(transition_events) else {}
            check(event.get("index") == k and event.get("revision") == k + 2, f"transition fields {k}")
            check(event.get("action") == action and event.get("target_node") == target, f"transition action {k}")
            check(event.get("changed_count") == len(changed_pids), f"transition changed count {k}")
            check(event.get("alive_nodes") == sorted(alive), f"transition alive set {k}")
            check(event.get("revision_regression_rejected") is True and event.get("loop_bound_rejected") is True, f"transition guards {k}")
            for j in range(per_transition):
                item_id = total_requests
                total_requests += 1
                request = request_events[item_id] if item_id < len(request_events) else {}
                client_stale = (j % 2 == 1) and bool(changed_pids)
                if client_stale:
                    pid = changed_pids[(j // 2) % len(changed_pids)]
                    expected = old_epochs[pid]
                else:
                    pid = placement_request_partition(settings, run["seed"], item_id, False)
                    expected = epochs[pid]
                entry = placement_entry_node(settings, alive, run["seed"], item_id)
                owner = owners[pid]
                check(request.get("id") == item_id and request.get("transition") == k, f"request identity {item_id}")
                check(request.get("partition") == pid and request.get("owner") == owner, f"request partition/owner {item_id}")
                check(request.get("epoch") == epochs[pid], f"request epoch {item_id}")
                check(request.get("entry_node") == entry and request.get("expected_epoch") == expected, f"request entry/expected {item_id}")
                check(request.get("client_stale") == client_stale, f"request stale flag {item_id}")
                decisions = request.get("decisions")
                check(isinstance(decisions, list) and decisions, f"request decisions missing {item_id}")
                if isinstance(decisions, list) and decisions:
                    if client_stale:
                        stale_count += 1
                        check(decisions[0] == "stale_epoch", f"stale first decision {item_id}")
                        check(request.get("redirected") is True and request.get("refreshed") is True, f"stale redirect/refresh {item_id}")
                        check(decisions[-1] == "local" and request.get("served") is True, f"stale served {item_id}")
                        check(request.get("calls") == len(decisions) == 2 + int(request.get("hops", 0)), f"stale calls/hops {item_id}")
                    else:
                        direct_count += 1
                        check(request.get("redirected") is False and request.get("refreshed") is False, f"direct redirect {item_id}")
                        check(decisions[-1] == "local" and request.get("served") is True, f"direct served {item_id}")
                        check(request.get("calls") == len(decisions) == 1 + int(request.get("hops", 0)), f"direct calls/hops {item_id}")
                    check(request.get("hops") in (0, 1), f"hops bound {item_id}")
                    check("forward_hop_exceeded" not in decisions, f"request loop rejected {item_id}")
                    check("expired_authority" not in decisions, f"request expired {item_id}")
                if isinstance(request.get("route_ns"), int):
                    route_ns.append(request["route_ns"])
        stale_summary = [e for e in events if e.get("event") == "stale_summary"]
        check(len(stale_summary) == 1, "stale summary count")
        if stale_summary:
            s = stale_summary[0]
            check(s.get("transitions") == transitions and s.get("requests") == transitions * per_transition, "stale summary counts")
            check(s.get("stale_requests") == stale_count and s.get("direct_requests") == direct_count, "stale summary classes")
        check(len(partition_events) == partitions, "final partition event count")
        for event in partition_events:
            pid = event.get("partition")
            if not isinstance(pid, int) or pid < 0 or pid >= partitions:
                failures.append(f"final partition id out of range {pid}")
                continue
            check(event.get("owner") == owners[pid] and event.get("epoch") == epochs[pid], f"final partition mapping {pid}")
        metrics.update({
            "transitions": transitions,
            "requests": transitions * per_transition,
            "stale_requests": stale_count,
            "direct_requests": direct_count,
            "route_p99_ns": nearest_rank(route_ns, 99),
            "route_p50_ns": nearest_rank(route_ns, 50),
        })
    else:
        failures.append(f"unknown placement mode {mode}")
    summary_events = [e for e in events if e.get("event") == "summary"]
    check(len(summary_events) == 1, "summary event count")
    if summary_events:
        check(summary_events[0].get("wall_ns", 0) >= 0, "summary wall")
    return {
        "run_id": run["run_id"],
        "profile": run["profile"],
        "candidate": candidate,
        "block": run["block"],
        "seed": run["seed"],
        "experiment": "placement",
        "status": "PASS" if not failures else "FAIL",
        "failures": failures,
        "metrics": metrics,
    }


# ---------------------------------------------------------------- grouping reconcile
def reconcile_q1(run: dict[str, Any], events: list[dict[str, Any]], recover_events: list[dict[str, Any]] | None) -> tuple[list[str], dict[str, Any]]:
    failures: list[str] = []
    settings = run["settings"]
    candidate = run["candidate"]
    seed = run["seed"]
    mode = settings["mode"]

    def check(condition: bool, message: str) -> None:
        if not condition:
            failures.append(message)

    header = events[0] if events else {}
    check(bool(events) and header.get("event") == "header", "missing header")
    group_size, rounds = q1_plan(settings, seed, candidate)
    groups = settings["q1_partitions"] // group_size + (1 if settings["q1_partitions"] % group_size else 0)
    if header:
        check(header.get("layer") == "q1" and header.get("experiment") == "grouping", "header layer/experiment")
        check(header.get("profile") == run["profile"] and header.get("candidate") == candidate, "header profile/candidate")
        check(header.get("seed") == seed and header.get("block") == run["block"], "header seed/block")
        check(header.get("partitions_per_shard") == group_size and header.get("shard_groups") == groups, "header grouping detail")
        check(canonical_json(header.get("settings")) == canonical_json(settings), "header settings differ")
    expected_messages = [m for round_messages in rounds for m in round_messages]
    expected_by_id = {m["id"]: m for m in expected_messages}
    message_events = [e for e in events if e.get("event") == "message"]
    sync_events = [e for e in events if e.get("event") == "sync"]
    check(len(message_events) == len(expected_messages), "message event count")
    check(len({e.get("id") for e in message_events}) == len(message_events), "duplicate message ids")
    by_group_physical: dict[int, list[int]] = {}
    by_group_sync: dict[tuple[int, int], dict[str, Any]] = {}
    for sync in sync_events:
        key = (sync.get("group"), sync.get("round"))
        check(key not in by_group_sync, f"duplicate sync {key}")
        by_group_sync[key] = sync
        if isinstance(sync.get("sync_start_ns"), int) and isinstance(sync.get("sync_end_ns"), int):
            check(sync["sync_end_ns"] >= sync["sync_start_ns"], f"sync order {key}")
            check(sync.get("sync_ns") == sync["sync_end_ns"] - sync["sync_start_ns"], f"sync formula {key}")
    overall_latencies = []
    hot_latencies = []
    cold_latencies = []
    sync_ns_values = []
    for event in message_events:
        item_id = event.get("id")
        expected = expected_by_id.get(item_id)
        if expected is None:
            failures.append(f"unexpected message id {item_id}")
            continue
        check(event.get("partition") == expected["partition"], f"message partition {item_id}")
        check(event.get("logical_offset") == expected["logical_offset"], f"message logical offset {item_id}")
        check(event.get("payload_digest") == expected["digest"], f"message digest {item_id}")
        check(event.get("payload_bytes") == expected["payload_bytes"], f"message bytes {item_id}")
        group = event.get("shard_group")
        check(group == expected["partition"] // group_size, f"message shard group {item_id}")
        physical = event.get("physical_offset")
        if isinstance(physical, int) and isinstance(group, int):
            list_for_group = by_group_physical.setdefault(group, [])
            check(physical == len(list_for_group), f"physical offset order group {group}")
            list_for_group.append(physical)
            sync = by_group_sync.get((group, event.get("round")))
            check(sync is not None, f"missing sync for message {item_id}")
            if sync is not None:
                check(event.get("commit_ns") == sync.get("sync_end_ns"), f"message commit != sync end {item_id}")
                if isinstance(event.get("enqueue_ns"), int) and isinstance(sync.get("sync_start_ns"), int):
                    check(event["enqueue_ns"] <= sync["sync_start_ns"], f"message enqueued after sync start {item_id}")
        enqueue = event.get("enqueue_ns")
        commit = event.get("commit_ns")
        latency = event.get("latency_ns")
        if all(isinstance(v, int) for v in (enqueue, commit, latency)):
            check(commit >= enqueue and latency == commit - enqueue, f"message latency formula {item_id}")
            overall_latencies.append(latency)
            if mode == "hot_partition":
                (hot_latencies if expected["partition"] == 0 else cold_latencies).append(latency)
    # sync count must equal the touched groups per round
    expected_syncs = set()
    for round_index, round_messages in enumerate(rounds):
        touched = {m["partition"] // group_size for m in round_messages}
        for group in touched:
            expected_syncs.add((group, round_index))
    check(set(by_group_sync) == expected_syncs, f"sync set mismatch expected={len(expected_syncs)} actual={len(by_group_sync)}")
    for sync in sync_events:
        if isinstance(sync.get("sync_ns"), int):
            sync_ns_values.append(sync["sync_ns"])
    if mode == "recovery_retention":
        retention_updates = [e for e in events if e.get("event") == "retention_update"]
        check(len(retention_updates) == 1, "retention update event count")
        if retention_updates:
            e = retention_updates[0]
            check(e.get("partition") == 0 and e.get("floor") == 2 and e.get("isolated") is True, "retention update isolation")
            floors = e.get("floor_array")
            check(isinstance(floors, list) and floors[0] == 2 and all(v == 0 for v in floors[1:]), "retention floors")
    metadata_events = [e for e in events if e.get("event") == "metadata"]
    check(len(metadata_events) == 1, "metadata event count")
    if metadata_events:
        m = metadata_events[0]
        check(m.get("partitions") == settings["q1_partitions"] and m.get("shards") == groups, "metadata partitions/shards")
        check(m.get("partitions_per_shard") == group_size, "metadata partitions per shard")
        check(isinstance(m.get("validate_ns"), int) and m.get("validate_ns") >= 0, "metadata validate_ns")
        check(isinstance(m.get("install_ns"), int) and m.get("install_ns") >= 0, "metadata install_ns")
    recovery_metrics: dict[str, Any] = {}
    if recover_events is not None:
        rheader = recover_events[0] if recover_events else {}
        check(bool(recover_events) and rheader.get("event") == "header" and rheader.get("layer") == "q1-recover", "recover header")
        recovered = [e for e in recover_events if e.get("event") == "recovered"]
        recovery_events = [e for e in recover_events if e.get("event") == "recovery"]
        check(len(recovered) == len(expected_messages), "recovered message count")
        check(len(recovery_events) == groups, "recovery event group count")
        recovered_by_id = {}
        per_partition_seen: dict[int, int] = {}
        for event in recovered:
            item_id = event.get("id")
            expected = expected_by_id.get(item_id)
            if expected is None:
                failures.append(f"unexpected recovered id {item_id}")
                continue
            if item_id in recovered_by_id:
                failures.append(f"duplicate recovered id {item_id}")
                continue
            recovered_by_id[item_id] = event
            check(event.get("partition") == expected["partition"], f"recovered partition {item_id}")
            check(event.get("logical_offset") == expected["logical_offset"], f"recovered logical offset {item_id}")
            check(event.get("payload_digest") == expected["digest"], f"recovered digest {item_id}")
            check(event.get("payload_bytes") == expected["payload_bytes"], f"recovered bytes {item_id}")
            check(event.get("shard_group") == expected["partition"] // group_size, f"recovered group {item_id}")
            pid = expected["partition"]
            check(event.get("logical_offset") == per_partition_seen.get(pid, 0), f"recovered per-partition order {item_id}")
            per_partition_seen[pid] = per_partition_seen.get(pid, 0) + 1
        check(set(recovered_by_id) == set(expected_by_id), "recovered id set mismatch")
        retention_checks = [e for e in recover_events if e.get("event") == "retention_check"]
        check(len(retention_checks) == 1 and retention_checks[0].get("isolated") is True, "recover retention check")
        if retention_checks:
            expected_floor = 2 if mode == "recovery_retention" else 0
            check(retention_checks[0].get("floor") == expected_floor, "recover retention floor")
        open_ns = [e.get("open_ns") for e in recovery_events if isinstance(e.get("open_ns"), int)]
        scan_ns = [e.get("scan_ns") for e in recovery_events if isinstance(e.get("scan_ns"), int)]
        check(sum(e.get("records", 0) for e in recovery_events) == len(expected_messages), "recovery total records")
        recovery_metrics = {
            "recovered": len(recovered),
            "open_ns": quantile_summary(open_ns),
            "scan_ns": quantile_summary(scan_ns),
            "scan_total_ns": sum(scan_ns),
            "open_total_ns": sum(open_ns),
        }
    proc_events = [e for e in events if e.get("event") == "proc"]
    proc_metrics = {}
    if proc_events:
        before = proc_events[0].get("before", {})
        after = proc_events[0].get("after", {})
        ib, ia = before.get("io"), after.get("io")
        if isinstance(ib, dict) and isinstance(ia, dict):
            deltas = {k: ia.get(k, 0) - ib.get(k, 0) for k in ("rchar", "wchar", "syscr", "syscw", "read_bytes", "write_bytes")}
            check(all(v >= 0 for v in deltas.values()), "q1 negative io delta")
            proc_metrics["io_delta"] = deltas
        sb, sa = before.get("stats", {}), after.get("stats", {})
        for key in ("cpu_user_ticks", "cpu_system_ticks"):
            if isinstance(sb.get(key), int) and isinstance(sa.get(key), int):
                delta = sa[key] - sb[key]
                check(delta >= 0, f"q1 negative cpu {key}")
                proc_metrics[f"{key}_delta"] = delta
        proc_metrics["peak_rss_kb"] = sa.get("peak_rss_kb")
        proc_metrics["rss_before_kb"] = sb.get("rss_kb")
        proc_metrics["rss_after_kb"] = sa.get("rss_kb")
    summary_events = [e for e in events if e.get("event") == "summary"]
    check(len(summary_events) == 1, "q1 summary event count")
    summary = summary_events[0] if summary_events else {}
    if summary:
        check(summary.get("messages") == len(expected_messages), "summary messages")
        check(summary.get("shard_groups") == groups and summary.get("partitions_per_shard") == group_size, "summary grouping")
        check(summary.get("logical_bytes") == len(expected_messages) * settings["payload_bytes"], "summary logical bytes")
        check(summary.get("stored_bytes", 0) > 0 and summary.get("file_count", 0) > 0, "summary stored bytes")
        if summary.get("logical_bytes"):
            expected_amp = summary["stored_bytes"] * 1000 // summary["logical_bytes"]
            check(summary.get("write_amp_milli") == expected_amp, "summary write_amp_milli")
        if mode == "hot_partition":
            hot_expected = sum(1 for m in expected_messages if m["partition"] == 0)
            check(summary.get("hot_messages") == hot_expected, "summary hot messages")
            check(summary.get("cold_messages") == len(expected_messages) - hot_expected, "summary cold messages")
    control_probes = [e for e in events if e.get("event") == "control_probe"]
    probe_metrics = {}
    if control_probes:
        samples = control_probes[0].get("samples_ns")
        if isinstance(samples, list):
            check(len(samples) > 0, "empty control probe")
            probe_metrics = quantile_summary(samples)
        else:
            failures.append("malformed control probe")
    metrics = {
        "groups": groups,
        "partitions_per_shard": group_size,
        "messages": len(expected_messages),
        "fsync_count": len(sync_events),
        "sync_ns": quantile_summary(sync_ns_values),
        "sync_total_ns": sum(sync_ns_values),
        "overall_latency_ns": quantile_summary(overall_latencies),
        "hot_latency_ns": quantile_summary(hot_latencies),
        "cold_latency_ns": quantile_summary(cold_latencies),
        "stored_bytes": summary.get("stored_bytes"),
        "file_count": summary.get("file_count"),
        "write_amp_milli": summary.get("write_amp_milli"),
        "metadata_validate_ns": metadata_events[0].get("validate_ns") if metadata_events else None,
        "metadata_install_ns": metadata_events[0].get("install_ns") if metadata_events else None,
        "proc": proc_metrics,
        "control_probe_ns": probe_metrics,
        "wall_ns": summary.get("wall_ns"),
        "recovery": recovery_metrics,
    }
    if mode == "hot_partition":
        cold_p99 = metrics["cold_latency_ns"]["p99"]
        hot_p99 = metrics["hot_latency_ns"]["p99"]
        metrics["cold_p99_ns"] = cold_p99
        metrics["hot_p99_ns"] = hot_p99
    else:
        metrics["cold_p99_ns"] = metrics["overall_latency_ns"]["p99"]
        metrics["hot_p99_ns"] = None
    return failures, metrics


def reconcile_q2(run: dict[str, Any], events: list[dict[str, Any]]) -> tuple[list[str], dict[str, Any]]:
    failures: list[str] = []
    settings = run["settings"]
    candidate = run["candidate"]
    seed = run["seed"]
    mode = settings["mode"]

    def check(condition: bool, message: str) -> None:
        if not condition:
            failures.append(message)

    header = events[0] if events else {}
    check(bool(events) and header.get("event") == "header", "missing header")
    group_size = {c["name"]: c["partitions_per_shard"] for c in settings["q2_candidates"]}[candidate]
    partitions = settings["q2_partitions"]
    groups = partitions // group_size + (1 if partitions % group_size else 0)
    rf = settings["rf"]
    if header:
        check(header.get("layer") == "q2" and header.get("experiment") == "grouping", "header layer/experiment")
        check(header.get("profile") == run["profile"] and header.get("candidate") == candidate, "header profile/candidate")
        check(header.get("seed") == seed and header.get("block") == run["block"], "header seed/block")
        check(header.get("partitions_per_shard") == group_size and header.get("shard_groups") == groups, "header grouping detail")
        check(header.get("replication_factor") == rf, "header rf")
        check(canonical_json(header.get("settings")) == canonical_json(settings), "header settings differ")
    group_starts = [e for e in events if e.get("event") == "group_start"]
    check(len(group_starts) == groups, "group_start count")
    leaders: dict[int, int] = {}
    for group in range(groups):
        matches = [e for e in group_starts if e.get("group") == group]
        if len(matches) != 1 or not isinstance(matches[0].get("leader"), int):
            failures.append(f"group_start missing/invalid for group {group}")
            continue
        check(matches[0].get("voters") == rf, f"group_start voters {group}")
        leaders[group] = matches[0]["leader"]
    groups_started = [e for e in events if e.get("event") == "groups_started"]
    check(len(groups_started) == 1, "groups_started event count")
    if groups_started:
        gs = groups_started[0]
        check(gs.get("groups") == groups and gs.get("rf") == rf and gs.get("voters") == groups * rf, "groups_started counts")
        check(gs.get("elapsed_ns", 0) >= 0, "groups_started elapsed")
    publishes = [e for e in events if e.get("event") == "publish"]
    expected_writes = q2_expected_writes(settings, mode, group_size)
    check(len(publishes) == len(expected_writes), f"publish count expected {len(expected_writes)} actual {len(publishes)}")
    sequences_expected: dict[int, int] = {}
    publish_latencies = []
    hot_latencies = []
    cold_latencies = []
    expected_ids = [item_id for item_id, _ in expected_writes]
    publish_by_id = {e.get("id"): e for e in publishes if isinstance(e.get("id"), int)}
    check(len(publish_by_id) == len(publishes), "duplicate publish ids")
    for item_id, pid in expected_writes:
        event = publish_by_id.get(item_id)
        if event is None:
            failures.append(f"missing publish {item_id}")
            continue
        sequence = sequences_expected.get(pid, 0)
        sequences_expected[pid] = sequence + 1
        expected_group = pid // group_size
        check(event.get("partition") == pid, f"publish partition {item_id}")
        check(event.get("shard_group") == expected_group, f"publish group {item_id}")
        check(event.get("sequence") == sequence, f"publish sequence {item_id}")
        check(event.get("logical_offset") == sequence and event.get("duplicate") is False, f"publish offset/duplicate {item_id}")
        check(event.get("message_id") == str(item_id + 1), f"publish message id {item_id}")
        check(event.get("payload_digest") == payload_digest(seed, item_id, settings["payload_bytes"]), f"publish digest {item_id}")
        check(event.get("payload_bytes") == settings["payload_bytes"], f"publish payload bytes {item_id}")
        check(event.get("verified") is True, f"publish verified flag {item_id}")
        check(event.get("leader") == leaders.get(expected_group), f"publish leader {item_id}")
        commit_ns = event.get("commit_ns")
        if isinstance(commit_ns, int):
            check(commit_ns >= 0, f"publish commit ns {item_id}")
            publish_latencies.append(commit_ns)
            if mode == "hot_partition":
                (hot_latencies if pid == 0 else cold_latencies).append(commit_ns)
    catchup_metrics: dict[str, Any] = {}
    if mode == "catchup_snapshot":
        catchup = [e for e in events if e.get("event") == "catchup"]
        check(len(catchup) == 1, "catchup event count")
        if catchup:
            c = catchup[0]
            check(c.get("group") == 0, "catchup group")
            check(c.get("initial_writes") == settings["q2_catchup_initial_writes"], "catchup initial writes")
            check(c.get("post_snapshot_writes") == settings["q2_catchup_post_snapshot_writes"], "catchup post writes")
            check(c.get("caught_up") is True, "catchup caught_up")
            check(isinstance(c.get("leader_applied_index"), int) and c["leader_applied_index"] >= len(expected_writes), "catchup leader applied index")
            check(isinstance(c.get("follower_applied_index"), int) and c["follower_applied_index"] >= c.get("leader_applied_index", 0), "catchup follower applied")
            check(isinstance(c.get("follower_revision"), int) and c["follower_revision"] >= c.get("leader_revision", 0), "catchup follower revision")
            check(isinstance(c.get("trigger_snapshot_ns"), int) and c["trigger_snapshot_ns"] >= 0, "catchup snapshot ns")
            check(isinstance(c.get("follower_shutdown_ns"), int) and c["follower_shutdown_ns"] >= 0, "catchup shutdown ns")
            check(isinstance(c.get("catchup_ns"), int) and c["catchup_ns"] >= 0, "catchup ns")
            check(c.get("follower") != c.get("leader"), "catchup follower equals leader")
            catchup_metrics = {
                "caught_up": c.get("caught_up"),
                "trigger_snapshot_ns": c.get("trigger_snapshot_ns"),
                "follower_shutdown_ns": c.get("follower_shutdown_ns"),
                "follower_recovery_start_ns": c.get("follower_recovery_start_ns"),
                "catchup_ns": c.get("catchup_ns"),
                "leader_applied_index": c.get("leader_applied_index"),
                "follower_applied_index": c.get("follower_applied_index"),
                "follower_revision": c.get("follower_revision"),
                "follower_snapshot": c.get("follower_snapshot"),
                "follower_purged": c.get("follower_purged"),
            }
    # Compose expected committed state per partition.
    expected_counts: dict[int, int] = {}
    for _, pid in expected_writes:
        expected_counts[pid] = expected_counts.get(pid, 0) + 1
    expected_groups = {pid // group_size for pid in expected_counts}
    voter_events = [e for e in events if e.get("event") == "voter_state"]
    check(len(voter_events) == groups * rf, f"voter_state count expected {groups * rf} actual {len(voter_events)}")
    state_by_group: dict[int, list[dict[str, Any]]] = {}
    for event in voter_events:
        group = event.get("group")
        if isinstance(group, int):
            state_by_group.setdefault(group, []).append(event)
    for group in range(groups):
        entries = state_by_group.get(group, [])
        check(len(entries) == rf, f"voter_state missing for group {group}")
        if not entries:
            continue
        revisions = {e.get("revision") for e in entries}
        check(len(revisions) == 1, f"voter revisions differ group {group}")
        canonical_states = []
        for event in entries:
            partitions_list = event.get("partitions", [])
            pid_map = {}
            for p in partitions_list:
                pid = p.get("partition")
                pid_map[pid] = (p.get("applied_count"), p.get("next_logical_offset"), p.get("message_count"), p.get("last_metadata_epoch"), p.get("chain_digest"))
            canonical_states.append(canonical_json(pid_map))
            expected_pids = {pid for pid in expected_counts if pid // group_size == group}
            check(set(pid_map) == expected_pids, f"voter_state partitions group {group}")
            for pid, count in expected_counts.items():
                if pid // group_size != group:
                    continue
                entry = pid_map.get(pid)
                if entry is not None:
                    check(entry[0] == count and entry[1] == count and entry[2] == count and entry[3] == 1, f"voter_state counts group {group} pid {pid}")
        check(len(set(canonical_states)) == 1, f"voter states differ group {group}")
        if group not in expected_groups:
            check(all(e.get("revision") == 0 for e in entries), f"idle group revision nonzero {group}")
    metadata_events = [e for e in events if e.get("event") == "metadata"]
    check(len(metadata_events) == 1, "metadata event count")
    if metadata_events:
        m = metadata_events[0]
        check(m.get("partitions") == partitions and m.get("shards") == groups and m.get("partitions_per_shard") == group_size, "metadata grouping detail")
    summary_events = [e for e in events if e.get("event") == "summary"]
    check(len(summary_events) == 1, "q2 summary event count")
    summary = summary_events[0] if summary_events else {}
    if summary:
        check(summary.get("published") == len(expected_writes), "summary published")
        check(summary.get("shard_groups") == groups and summary.get("partitions_per_shard") == group_size, "summary grouping")
        check(summary.get("rf") == rf and summary.get("voters") == groups * rf, "summary rf/voters")
        check(summary.get("logical_bytes") == len(expected_writes) * settings["payload_bytes"], "summary logical bytes")
        check(summary.get("stored_bytes", 0) > 0 and summary.get("file_count", 0) > 0, "summary stored bytes")
        if summary.get("logical_bytes"):
            check(summary.get("write_amp_milli") == summary["stored_bytes"] * 1000 // summary["logical_bytes"], "summary write amp")
        check(summary.get("shutdown_count") == groups * rf, "summary shutdown count")
        if mode == "catchup_snapshot":
            check(summary.get("initial_writes") == settings["q2_catchup_initial_writes"], "summary initial writes")
            check(summary.get("post_snapshot_writes") == settings["q2_catchup_post_snapshot_writes"], "summary post writes")
    proc_events = [e for e in events if e.get("event") == "proc"]
    proc_metrics = {}
    startup_metrics = {}
    if proc_events:
        before = proc_events[0].get("before", {})
        after = proc_events[0].get("after", {})
        ib, ia = before.get("io"), after.get("io")
        if isinstance(ib, dict) and isinstance(ia, dict):
            deltas = {k: ia.get(k, 0) - ib.get(k, 0) for k in ("rchar", "wchar", "syscr", "syscw", "read_bytes", "write_bytes")}
            check(all(v >= 0 for v in deltas.values()), "q2 negative io delta")
            proc_metrics["io_delta"] = deltas
        sb, sa = before.get("stats", {}), after.get("stats", {})
        for key in ("cpu_user_ticks", "cpu_system_ticks"):
            if isinstance(sb.get(key), int) and isinstance(sa.get(key), int):
                delta = sa[key] - sb[key]
                check(delta >= 0, f"q2 negative cpu {key}")
                proc_metrics[f"{key}_delta"] = delta
        proc_metrics["peak_rss_kb"] = sa.get("peak_rss_kb")
        proc_metrics["rss_before_kb"] = sb.get("rss_kb")
        proc_metrics["rss_after_kb"] = sa.get("rss_kb")
        if groups_started:
            started_stats = groups_started[0].get("proc", {}).get("stats", {})
            if isinstance(sb.get("rss_kb"), int) and isinstance(started_stats.get("rss_kb"), int):
                startup_metrics["startup_rss_delta_kb"] = started_stats["rss_kb"] - sb["rss_kb"]
            if isinstance(sb.get("threads"), int) and isinstance(started_stats.get("threads"), int):
                startup_metrics["startup_threads_delta"] = started_stats["threads"] - sb["threads"]
    control_probes = [e for e in events if e.get("event") == "control_probe"]
    probe_metrics = {}
    if control_probes:
        samples = control_probes[0].get("samples_ns")
        if isinstance(samples, list):
            check(len(samples) > 0, "empty control probe")
            probe_metrics = quantile_summary(samples)
        else:
            failures.append("malformed control probe")
    metrics = {
        "groups": groups,
        "partitions_per_shard": group_size,
        "rf": rf,
        "voters": groups * rf,
        "published": len(expected_writes),
        "commit_ns": quantile_summary(publish_latencies),
        "hot_latency_ns": quantile_summary(hot_latencies),
        "cold_latency_ns": quantile_summary(cold_latencies),
        "cold_p99_ns": quantile_summary(cold_latencies)["p99"] if mode == "hot_partition" else quantile_summary(publish_latencies)["p99"],
        "stored_bytes": summary.get("stored_bytes"),
        "file_count": summary.get("file_count"),
        "write_amp_milli": summary.get("write_amp_milli"),
        "metadata_validate_ns": metadata_events[0].get("validate_ns") if metadata_events else None,
        "metadata_install_ns": metadata_events[0].get("install_ns") if metadata_events else None,
        "proc": proc_metrics,
        "startup": startup_metrics,
        "control_probe_ns": probe_metrics,
        "wall_ns": summary.get("wall_ns"),
        "catchup": catchup_metrics,
        "group_start_elapsed_ns": groups_started[0].get("elapsed_ns") if groups_started else None,
    }
    return failures, metrics


def reconcile_grouping(run: dict[str, Any], run_dir: Path) -> dict[str, Any]:
    mode = run["settings"]["mode"]
    layer = run["settings"]["layer"]
    events_path = run_dir / "events.jsonl"
    if not events_path.is_file():
        return {"run_id": run["run_id"], "profile": run["profile"], "candidate": run["candidate"], "block": run["block"], "seed": run["seed"], "experiment": "grouping", "status": "FAIL", "failures": ["missing events.jsonl"], "metrics": {}}
    events = load_jsonl(events_path)
    if layer == "q1":
        recover_events = None
        if mode == "recovery_retention":
            recover_path = run_dir / "recover.jsonl"
            if recover_path.is_file():
                recover_events = load_jsonl(recover_path)
            else:
                recover_events = []
        failures, metrics = reconcile_q1(run, events, recover_events)
    else:
        failures, metrics = reconcile_q2(run, events)
    return {
        "run_id": run["run_id"],
        "profile": run["profile"],
        "candidate": run["candidate"],
        "block": run["block"],
        "seed": run["seed"],
        "experiment": "grouping",
        "status": "PASS" if not failures else "FAIL",
        "failures": failures,
        "metrics": metrics,
    }


def reconcile_run(evidence_dir: Path, run: dict[str, Any]) -> dict[str, Any]:
    run_dir = evidence_dir / "runs" / run["run_id"]
    experiment = run["experiment"]
    events_path = run_dir / "events.jsonl"
    if experiment == "scheduler":
        if not events_path.is_file():
            return {"run_id": run["run_id"], "profile": run["profile"], "candidate": run["candidate"], "block": run["block"], "seed": run["seed"], "experiment": experiment, "status": "FAIL", "failures": ["missing events.jsonl"], "metrics": {}}
        return reconcile_scheduler(run, load_jsonl(events_path))
    if experiment == "placement":
        if not events_path.is_file():
            return {"run_id": run["run_id"], "profile": run["profile"], "candidate": run["candidate"], "block": run["block"], "seed": run["seed"], "experiment": experiment, "status": "FAIL", "failures": ["missing events.jsonl"], "metrics": {}}
        return reconcile_placement(run, load_jsonl(events_path))
    if experiment == "grouping":
        return reconcile_grouping(run, run_dir)
    return {"run_id": run["run_id"], "profile": run["profile"], "candidate": run["candidate"], "block": run["block"], "seed": run["seed"], "experiment": experiment, "status": "FAIL", "failures": [f"unknown experiment {experiment}"], "metrics": {}}


# ---------------------------------------------------------------- decisions and summary
def _candidate_profiles(verdicts: list[dict[str, Any]], experiment: str) -> dict[str, dict[str, list[dict[str, Any]]]]:
    result: dict[str, dict[str, list[dict[str, Any]]]] = {}
    for verdict in verdicts:
        if verdict.get("experiment") != experiment:
            continue
        result.setdefault(verdict["candidate"], {}).setdefault(verdict["profile"], []).append(verdict)
    for candidate_profiles in result.values():
        for blocks in candidate_profiles.values():
            blocks.sort(key=lambda item: item["block"])
    return result


def decide_scheduler(candidates: dict[str, dict[str, list[dict[str, Any]]]]) -> dict[str, Any]:
    profile_names = ["sched-30", "sched-50", "sched-70", "sched-80", "sched-90", "sched-100", "sched-110"]
    qualified = {}
    gate = {}
    blocks = 5
    for candidate in ("wrr_existing", "drr_aged", "fair_queue", "edf_aged"):
        entries = candidates.get(candidate, {})
        qualified[candidate] = all(
            len(entries.get(profile, [])) == blocks and all(v["status"] == "PASS" for v in entries.get(profile, []))
            for profile in profile_names
        )
        control_80 = {v["block"]: v["metrics"].get("control_latency_p99_ns") for v in entries.get("sched-80", [])}
        control_30 = {v["block"]: v["metrics"].get("control_latency_p99_ns") for v in entries.get("sched-30", [])}
        checks = {}
        for block in range(blocks):
            p30 = control_30.get(block)
            p80 = control_80.get(block)
            ok = isinstance(p30, int) and isinstance(p80, int) and p30 > 0 and p80 <= 2 * p30
            checks[str(block)] = {"control_latency_p99_30_ns": p30, "control_latency_p99_80_ns": p80, "pass": ok}
        gate[candidate] = {"per_block": checks, "pass": all(v["pass"] for v in checks.values())}
    # paired comparisons against existing at sched-80
    def paired(candidate: str, field_getter) -> bool:
        existing = candidates.get("wrr_existing", {}).get("sched-80", [])
        candidate_blocks = candidates.get(candidate, {}).get("sched-80", [])
        if len(existing) != blocks or len(candidate_blocks) != blocks:
            return False
        existing_by_block = {v["block"]: v for v in existing}
        for verdict in candidate_blocks:
            other = existing_by_block.get(verdict["block"])
            if other is None:
                return False
            if not field_getter(verdict, other):
                return False
        return True
    lower_overhead = lambda a, b: a["metrics"]["overhead"]["mean_ns_per_op"] < b["metrics"]["overhead"]["mean_ns_per_op"]
    lower_control = lambda a, b: a["metrics"]["control_latency_p99_ns"] < b["metrics"]["control_latency_p99_ns"]
    no_bulk_regression = lambda a, b: (
        a["metrics"]["bulk_max_wait_ns"] is not None
        and b["metrics"]["bulk_max_wait_ns"] is not None
        and a["metrics"]["bulk_max_wait_ns"] <= b["metrics"]["bulk_max_wait_ns"]
        and a["metrics"]["bulk_p99_ns"] <= b["metrics"]["bulk_p99_ns"]
    )
    def overload_control_no_regression(candidate: str) -> bool:
        existing_profiles = candidates.get("wrr_existing", {})
        candidate_profiles = candidates.get(candidate, {})
        for profile in ("sched-100", "sched-110"):
            existing = existing_profiles.get(profile, [])
            cand = candidate_profiles.get(profile, [])
            if len(existing) != blocks or len(cand) != blocks:
                return False
            existing_by_block = {v["block"]: v for v in existing}
            for verdict in cand:
                other = existing_by_block.get(verdict["block"])
                if other is None:
                    return False
                a = verdict["metrics"].get("control_latency_p99_ns")
                b = other["metrics"].get("control_latency_p99_ns")
                if not (isinstance(a, int) and isinstance(b, int) and a <= b):
                    return False
        return True

    better = {}
    for candidate in ("drr_aged", "fair_queue", "edf_aged"):
        better[candidate] = {
            "qualified": qualified[candidate],
            "passes_perf_p1_gate": gate[candidate]["pass"],
            "lower_overhead_all_blocks": paired(candidate, lower_overhead),
            "lower_control_p99_all_blocks": paired(candidate, lower_control),
            "no_bulk_regression_all_blocks": paired(candidate, no_bulk_regression),
            "overload_control_no_regression_all_blocks": overload_control_no_regression(candidate),
        }
        better[candidate]["advantage"] = (
            better[candidate]["qualified"]
            and better[candidate]["passes_perf_p1_gate"]
            and better[candidate]["lower_overhead_all_blocks"]
            and better[candidate]["lower_control_p99_all_blocks"]
            and better[candidate]["no_bulk_regression_all_blocks"]
            and better[candidate]["overload_control_no_regression_all_blocks"]
        )
    adv = [c for c in ("drr_aged", "fair_queue", "edf_aged") if better[c]["advantage"]]
    if "wrr_existing" in adv:
        adv.remove("wrr_existing")
    if adv:
        chosen = adv[0]
        reason = "alternative showed paired advantage over existing WRR without admission-semantics change"
    elif qualified.get("wrr_existing") and gate.get("wrr_existing", {}).get("pass"):
        chosen = "wrr_existing"
        reason = "existing bounded weighted round-robin retained (ties/mixed/alternative regressions)"
    else:
        passing = [c for c in ("wrr_existing", "drr_aged", "fair_queue", "edf_aged") if qualified.get(c) and gate.get(c, {}).get("pass")]
        if passing:
            def worst_control(candidate: str) -> int:
                return max((v["metrics"].get("control_p99_ns") or 0) for v in candidates.get(candidate, {}).get("sched-80", []))
            chosen = sorted(passing, key=lambda c: (worst_control(c), c))[0]
            reason = "existing failed gate; lowest worst-block CONTROL p99 among passing qualified candidates"
        else:
            chosen = "wrr_existing"
            reason = "no candidate passed the predeclared exploratory PERF-P1 gate; existing reference retained without gate certification"
    return {
        "chosen": chosen,
        "reason": reason,
        "qualified": qualified,
        "perf_p1_gate": gate,
        "alternatives": better,
        "admission_semantics_invariant": all(
            v["metrics"].get("served") == v["metrics"].get("admitted")
            for candidate in candidates.values()
            for profile in candidate.values()
            for v in profile
        ),
    }


def decide_placement(candidates: dict[str, dict[str, list[dict[str, Any]]]]) -> dict[str, Any]:
    profile_names = ["placement-uniform", "placement-hot-key", "metadata-churn-1", "metadata-churn-10", "metadata-churn-100", "stale-map-forwarding"]
    qualified = {}
    for candidate, profiles in candidates.items():
        qualified[candidate] = all(
            len(profiles.get(profile, [])) == 5 and all(v["status"] == "PASS" for v in profiles.get(profile, []))
            for profile in profile_names
        )
    def by_block(candidate: str, profile: str) -> dict[int, dict[str, Any]]:
        return {v["block"]: v for v in candidates.get(candidate, {}).get(profile, [])}
    churn_strict = True
    imbalance_no_regression = True
    for block in range(5):
        total: dict[str, int] = {}
        for candidate in ("rendezvous", "consistent_ring"):
            value = 0
            for profile in ("metadata-churn-1", "metadata-churn-10", "metadata-churn-100"):
                verdict = by_block(candidate, profile).get(block)
                value += int(verdict["metrics"].get("total_changed", 0)) if verdict else 0
            total[candidate] = value
        if not (total["rendezvous"] >= 0 and total["consistent_ring"] < total["rendezvous"]):
            churn_strict = False
        r = by_block("rendezvous", "placement-uniform").get(block)
        c = by_block("consistent_ring", "placement-uniform").get(block)
        if not (r and c and c["metrics"].get("owner_imbalance") is not None and r["metrics"].get("owner_imbalance") is not None and c["metrics"]["owner_imbalance"] <= r["metrics"]["owner_imbalance"]):
            imbalance_no_regression = False
    advantage = qualified.get("consistent_ring", False) and qualified.get("rendezvous", False) and churn_strict and imbalance_no_regression
    chosen = "consistent_ring" if advantage else "rendezvous"
    reason = "consistent_ring showed lower cumulative churn in all five paired blocks without owner-imbalance regression" if advantage else "rendezvous retained by simplest stable placement rule (ties/mixed, no consistent paired advantage, hard invariants must pass)"
    if not qualified.get("rendezvous", False) and qualified.get("consistent_ring", False):
        chosen = "consistent_ring"
        reason = "rendezvous failed hard invariants; consistent_ring qualified"
    return {
        "chosen": chosen,
        "reason": reason,
        "qualified": qualified,
        "consistent_ring_strict_churn_advantage_all_blocks": churn_strict,
        "consistent_ring_no_owner_imbalance_regression_all_blocks": imbalance_no_regression,
        "hard_invariants": "no dual ownership (validated single-owner snapshots), no stale ownership loops (<=1 forward + <=1 refresh), revision regression rejected, expired lease fails closed, neighbor isolation violations zero, replicas cover failure domains",
    }


def decide_grouping(candidates: dict[str, dict[str, list[dict[str, Any]]]]) -> dict[str, Any]:
    q1_profiles = ["q1-uniform", "q1-hot-partition", "q1-recovery-retention"]
    q2_profiles = ["q2-uniform", "q2-hot-partition", "q2-catchup-snapshot"]
    def qualified(prefix: str) -> dict[str, bool]:
        result = {}
        for candidate in [c for c in ("q1-g1", "q1-g4", "q1-g16", "q2-g1", "q2-g2", "q2-g4") if c.startswith(prefix)]:
            profiles = candidates.get(candidate, {})
            result[candidate] = all(
                len(profiles.get(profile, [])) == 5 and all(v["status"] == "PASS" for v in profiles.get(profile, []))
                for profile in (q1_profiles if prefix == "q1" else q2_profiles)
            )
        return result
    q1_qual = qualified("q1")
    q2_qual = qualified("q2")
    def by_block(candidate: str, profile: str) -> dict[int, dict[str, Any]]:
        return {v["block"]: v for v in candidates.get(candidate, {}).get(profile, [])}
    def block_metric(candidate: str, profile: str, block: int, path: list[str]) -> Any:
        verdict = by_block(candidate, profile).get(block)
        value: Any = verdict["metrics"] if verdict else None
        for key in path:
            if not isinstance(value, dict):
                return None
            value = value.get(key)
        return value
    # Q1 pairwise exploratory isolation budget (2x baseline cold p99/recovery in every block)
    q1_frontier = {}
    for candidate in ("q1-g1", "q1-g4", "q1-g16"):
        blocks = candidates.get(candidate, {})
        cold = [block_metric(candidate, "q1-hot-partition", b, ["cold_p99_ns"]) for b in range(5)]
        recovery = [
            (block_metric(candidate, "q1-recovery-retention", b, ["recovery", "open_total_ns"]) or 0)
            + (block_metric(candidate, "q1-recovery-retention", b, ["recovery", "scan_total_ns"]) or 0)
            for b in range(5)
        ]
        fsync = [block_metric(candidate, "q1-uniform", b, ["fsync_count"]) for b in range(5)]
        stored = [block_metric(candidate, "q1-uniform", b, ["stored_bytes"]) for b in range(5)]
        q1_frontier[candidate] = {
            "qualified": q1_qual.get(candidate, False),
            "partitions_per_shard": blocks.get("q1-uniform", [{}])[0].get("metrics", {}).get("partitions_per_shard") if blocks.get("q1-uniform") else None,
            "groups": [block_metric(candidate, "q1-uniform", b, ["groups"]) for b in range(5)],
            "fsync_count_per_block": fsync,
            "cold_p99_ns_per_block": cold,
            "recovery_total_ns_per_block": recovery,
            "recovery_scan_p99_ns_per_block": [block_metric(candidate, "q1-recovery-retention", b, ["recovery", "scan_ns", "p99"]) for b in range(5)],
            "stored_bytes_per_block": stored,
            "write_amp_milli_per_block": [block_metric(candidate, "q1-uniform", b, ["write_amp_milli"]) for b in range(5)],
            "metadata_install_ns_per_block": [block_metric(candidate, "q1-uniform", b, ["metadata_install_ns"]) for b in range(5)],
            "control_probe_p99_ns_per_block": [block_metric(candidate, "q1-uniform", b, ["control_probe_ns", "p99"]) for b in range(5)],
        }
    q1_selected = "q1-g1"
    q1_reason = "isolated per-partition WAL baseline retained"
    if q1_qual.get("q1-g1"):
        for candidate in ("q1-g16", "q1-g4"):
            if not q1_qual.get(candidate):
                continue
            base_cold = median([block_metric("q1-g1", "q1-hot-partition", b, ["cold_p99_ns"]) for b in range(5)])
            cand_cold = median([block_metric(candidate, "q1-hot-partition", b, ["cold_p99_ns"]) for b in range(5)])
            base_rec = median([((block_metric("q1-g1", "q1-recovery-retention", b, ["recovery", "open_total_ns"]) or 0) + (block_metric("q1-g1", "q1-recovery-retention", b, ["recovery", "scan_total_ns"]) or 0)) for b in range(5)])
            cand_rec = median([((block_metric(candidate, "q1-recovery-retention", b, ["recovery", "open_total_ns"]) or 0) + (block_metric(candidate, "q1-recovery-retention", b, ["recovery", "scan_total_ns"]) or 0)) for b in range(5)])
            ok = all(isinstance(v, int) for v in (base_cold, cand_cold, base_rec, cand_rec))
            if ok and (cand_cold > 2 * base_cold or cand_rec > 2 * base_rec):
                ok = False
            if ok:
                for block in range(5):
                    base_fsync = block_metric("q1-g1", "q1-uniform", block, ["fsync_count"])
                    cand_fsync = block_metric(candidate, "q1-uniform", block, ["fsync_count"])
                    if not isinstance(base_fsync, int) or not isinstance(cand_fsync, int) or cand_fsync > base_fsync:
                        ok = False
                        break
            if ok:
                q1_selected = candidate
                q1_reason = "largest grouping meeting exploratory 2x median-of-five-blocks cold-neighbor p99 and total recovery-time budget with no higher fsync count in every paired block (all per-block values reported)"
                break
    # Q2 pairwise
    q2_frontier = {}
    for candidate in ("q2-g1", "q2-g2", "q2-g4"):
        blocks = candidates.get(candidate, {})
        cold = [block_metric(candidate, "q2-hot-partition", b, ["cold_p99_ns"]) for b in range(5)]
        catchup = [block_metric(candidate, "q2-catchup-snapshot", b, ["catchup", "catchup_ns"]) for b in range(5)]
        stored = [block_metric(candidate, "q2-uniform", b, ["stored_bytes"]) for b in range(5)]
        startup_rss = [block_metric(candidate, "q2-uniform", b, ["startup", "startup_rss_delta_kb"]) for b in range(5)]
        startup_threads = [block_metric(candidate, "q2-uniform", b, ["startup", "startup_threads_delta"]) for b in range(5)]
        q2_frontier[candidate] = {
            "qualified": q2_qual.get(candidate, False),
            "partitions_per_shard": blocks.get("q2-uniform", [{}])[0].get("metrics", {}).get("partitions_per_shard") if blocks.get("q2-uniform") else None,
            "groups_per_block": [block_metric(candidate, "q2-uniform", b, ["groups"]) for b in range(5)],
            "voters_per_block": [block_metric(candidate, "q2-uniform", b, ["voters"]) for b in range(5)],
            "cold_p99_ns_per_block": cold,
            "catchup_ns_per_block": catchup,
            "stored_bytes_per_block": stored,
            "write_amp_milli_per_block": [block_metric(candidate, "q2-uniform", b, ["write_amp_milli"]) for b in range(5)],
            "commit_p99_ns_per_block": [block_metric(candidate, "q2-uniform", b, ["commit_ns", "p99"]) for b in range(5)],
            "metadata_install_ns_per_block": [block_metric(candidate, "q2-uniform", b, ["metadata_install_ns"]) for b in range(5)],
            "startup_rss_delta_kb_per_block": startup_rss,
            "startup_threads_delta_per_block": startup_threads,
            "control_probe_p99_ns_per_block": [block_metric(candidate, "q2-uniform", b, ["control_probe_ns", "p99"]) for b in range(5)],
        }
    q2_selected = "q2-g1"
    q2_reason = "isolated per-partition Raft shard baseline retained"
    if q2_qual.get("q2-g1"):
        for candidate in ("q2-g4", "q2-g2"):
            if not q2_qual.get(candidate):
                continue
            base_cold = median([block_metric("q2-g1", "q2-hot-partition", b, ["cold_p99_ns"]) for b in range(5)])
            cand_cold = median([block_metric(candidate, "q2-hot-partition", b, ["cold_p99_ns"]) for b in range(5)])
            base_catchup = median([block_metric("q2-g1", "q2-catchup-snapshot", b, ["catchup", "catchup_ns"]) for b in range(5)])
            cand_catchup = median([block_metric(candidate, "q2-catchup-snapshot", b, ["catchup", "catchup_ns"]) for b in range(5)])
            base_rss = median([block_metric("q2-g1", "q2-uniform", b, ["startup", "startup_rss_delta_kb"]) for b in range(5)])
            cand_rss = median([block_metric(candidate, "q2-uniform", b, ["startup", "startup_rss_delta_kb"]) for b in range(5)])
            base_threads = median([block_metric("q2-g1", "q2-uniform", b, ["startup", "startup_threads_delta"]) for b in range(5)])
            cand_threads = median([block_metric(candidate, "q2-uniform", b, ["startup", "startup_threads_delta"]) for b in range(5)])
            ok = all(isinstance(v, int) for v in (base_cold, cand_cold, base_catchup, cand_catchup))
            if ok and (cand_cold > 2 * base_cold or cand_catchup > 2 * base_catchup):
                ok = False
            if ok and isinstance(base_rss, int) and isinstance(cand_rss, int) and cand_rss > base_rss:
                ok = False
            if ok and isinstance(base_threads, int) and isinstance(cand_threads, int) and cand_threads > base_threads:
                ok = False
            if ok:
                q2_selected = candidate
                q2_reason = "largest Q2 aggregation lowering shard/voter overhead while meeting exploratory 2x median-of-five-blocks cold/catch-up isolation budget and no startup RSS/thread median regression (all per-block values reported)"
                break
    return {
        "adr_005_q1": {"chosen": q1_selected, "reason": q1_reason, "qualified": q1_qual, "pareto_frontier": q1_frontier},
        "adr_005_q2": {"chosen": q2_selected, "reason": q2_reason, "qualified": q2_qual, "pareto_frontier": q2_frontier},
        "q1_never_pays_raft": True,
    }


def aggregate_evidence(evidence_dir: Path, profiles: dict[str, Any] | None = None, passport: dict[str, Any] | None = None) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    if profiles is None:
        profiles = load_json(evidence_dir / "profiles.json")
    if passport is None:
        passport = load_json(evidence_dir / "campaign_passport.json")
    runs = planned_runs(profiles, passport)
    verdicts = []
    for run in runs:
        verdict = reconcile_run(evidence_dir, run)
        verdicts.append(verdict)
    counts = {
        "planned": len(runs),
        "pass": sum(1 for v in verdicts if v["status"] == "PASS"),
        "fail": sum(1 for v in verdicts if v["status"] != "PASS"),
    }
    summaries: dict[str, dict[str, dict[str, Any]]] = {"scheduler": {}, "placement": {}, "grouping": {}}
    for verdict in verdicts:
        experiment = verdict["experiment"]
        candidate = verdict["candidate"]
        profile = verdict["profile"]
        bucket = summaries[experiment].setdefault(candidate, {}).setdefault(profile, {"blocks": [], "p99": {}, "statuses": {}})
        bucket["blocks"].append({
            "block": verdict["block"],
            "seed": verdict["seed"],
            "status": verdict["status"],
            "failures": verdict["failures"],
            "metrics": verdict["metrics"],
        })
    for experiment, candidates in summaries.items():
        for candidate, profiles_map in candidates.items():
            for profile, bucket in profiles_map.items():
                bucket["blocks"].sort(key=lambda item: item["block"])
                bucket["statuses"] = {str(item["block"]): item["status"] for item in bucket["blocks"]}
    sched_candidates = _candidate_profiles(verdicts, "scheduler")
    place_candidates = _candidate_profiles(verdicts, "placement")
    grouping_candidates = _candidate_profiles(verdicts, "grouping")
    decisions = {
        "adr_003": decide_scheduler(sched_candidates),
        "adr_004": decide_placement(place_candidates),
        "adr_005": decide_grouping(grouping_candidates),
    }
    summary = {
        "schema": SCHEMA,
        "campaign": CAMPAIGN,
        "counts": counts,
        "profiles": summaries,
        "decisions": decisions,
    }
    return summary, verdicts


# ---------------------------------------------------------------- sealing / verify / report
def seal_evidence(evidence_dir: Path) -> None:
    manifest_files = []
    for path in sorted(evidence_dir.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(evidence_dir).as_posix()
        if rel in ("manifest.json", "checksums.sha256"):
            continue
        manifest_files.append({"path": rel, "bytes": path.stat().st_size, "sha256": sha256_file(path)})
    manifest = {
        "schema": SCHEMA,
        "campaign": CAMPAIGN,
        "generated_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "files": manifest_files,
    }
    (evidence_dir / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    checksum_lines = []
    for path in sorted(evidence_dir.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(evidence_dir).as_posix()
        if rel == "checksums.sha256":
            continue
        checksum_lines.append(f"{sha256_file(path)}  {rel}")
    (evidence_dir / "checksums.sha256").write_text("\n".join(checksum_lines) + "\n", encoding="utf-8")


def render_report(summary: dict[str, Any], verdicts: list[dict[str, Any]], passport: dict[str, Any], profiles: dict[str, Any], environment: dict[str, Any] | None = None) -> str:
    counts = summary["counts"]
    decisions = summary["decisions"]
    lines = [
        "# M0.1f M0-C placement, grouping and scheduler trials report",
        "",
        "**Status:** EXPLORATORY / isolated single-host testkit spike. No production scheduler,",
        "placement, shard-grouping, listener or storage behavior changed; no H1/PERF-P1 final,",
        "VAL-01/TEST-016, production identity or held-out V1–V5 capacity validation is claimed.",
        f"**Campaign:** `{CAMPAIGN}` — {counts['planned']} planned runs, {counts['pass']} PASS, {counts['fail']} FAIL.",
        "",
        f"**Attempt:** {passport.get('attempt', 1)} (campaign_version {passport.get('campaign_version', 1)})." + (f" Previous attempt preserved separately: `{passport.get('previous_attempt')}`; prior attempts are never pooled." if passport.get("previous_attempt") else "") + (f" Correction: {passport.get('correction_from_previous')}" if passport.get("correction_from_previous") else ""),
        "",
        "## Frozen inputs and method",
        "",
        "- Frozen methodology: `docs/architecture/17-m0-evaluation-methodology.md` (ADR-003/004/005 rules).",
        "- Frozen profiles: `benchmarks/m0f-profiles.json`; passport: `benchmarks/m0f-passport.json`",
        "  (`FROZEN_BEFORE_COMPARATIVE_MEASUREMENTS`).",
        "- Pre-freeze scheduler capacity calibration: `benchmarks/m0f-calibration.json` (raw calibration",
        "  output copied into this archive).",
        "- Isolated binary: `crates/testkit/src/bin/m0f-trial.rs` + `crates/testkit/src/m0f/`.",
        "- Five paired blocks per profile (seeds 42–46), fresh process/scratch per run; every planned",
        "  run attempted in frozen order; raw per-run events retained; adapter summary counters are not",
        "  trusted for correctness or aggregate metrics.",
        "- Q1 uses real `rovqet-wal` append/sync/recovery with a testkit-only multi-partition physical",
        "  shard adapter; Q2 uses real `rovqet-consensus` OpenRaft RF=3 groups with loopback transport.",
        "- Placement candidates propose desired owners only; actual snapshots are validated/installed",
        "  through `rovqet-control` and routing uses the real owner-aware `decide` seam.",
        "",
        "## Environment",
        "",
    ]
    if environment:
        lines.extend([
            f"- Git HEAD at campaign start: `{environment.get('git', {}).get('head')}` (dirty={environment.get('git', {}).get('dirty')}).",
            f"- Host: {environment.get('platform')}, {environment.get('cpu_count')} logical CPUs, memory {environment.get('memory_kb')} kB.",
            f"- Scratch mount: {environment.get('scratch', {}).get('fstype')} on {environment.get('scratch', {}).get('source')}.",
            f"- Binary SHA-256: `{passport['pins']['m0f_binary_sha256']}`.",
            "",
        ])
    else:
        lines.append("- See `environment.json` for host, clock, source/binary hashes and scratch mount details.")
        lines.append("")
    lines.extend([
        "## Decision outcomes (frozen rules; exploratory)",
        "",
        f"- **ADR-003 scheduler:** chosen **`{decisions['adr_003']['chosen']}`** — {decisions['adr_003']['reason']}.",
        f"  - Qualification: {json.dumps(decisions['adr_003']['qualified'], sort_keys=True)}",
        f"  - PERF-P1 80%/30% CONTROL p99 gate: " + "; ".join(f"`{c}`={'PASS' if g['pass'] else 'FAIL'}" for c, g in decisions['adr_003']['perf_p1_gate'].items()) + ".",
        f"  - Alternatives paired evidence: {json.dumps(decisions['adr_003']['alternatives'], sort_keys=True)}",
        f"- **ADR-004 placement:** chosen **`{decisions['adr_004']['chosen']}`** — {decisions['adr_004']['reason']}.",
        f"  - Qualification: {json.dumps(decisions['adr_004']['qualified'], sort_keys=True)}",
        f"  - Consistent-ring strict churn advantage all blocks: {decisions['adr_004']['consistent_ring_strict_churn_advantage_all_blocks']}; owner-imbalance no-regression all blocks: {decisions['adr_004']['consistent_ring_no_owner_imbalance_regression_all_blocks']}.",
        f"- **ADR-005 Q1 local WAL grouping:** chosen **`{decisions['adr_005']['adr_005_q1']['chosen']}`** — {decisions['adr_005']['adr_005_q1']['reason']}.",
        f"  - Qualified: {json.dumps(decisions['adr_005']['adr_005_q1']['qualified'], sort_keys=True)}",
        f"- **ADR-005 Q2 Raft-shard grouping:** chosen **`{decisions['adr_005']['adr_005_q2']['chosen']}`** — {decisions['adr_005']['adr_005_q2']['reason']}.",
        f"  - Qualified: {json.dumps(decisions['adr_005']['adr_005_q2']['qualified'], sort_keys=True)}",
        "  - Q1 never pays Raft/quorum cost by construction (local WAL only).",
        "",
        "## Raw independent measurements (per-run nearest-rank; per-block values retained)",
        "",
        "Full per-block values, raw event journals, process/IO/CPU/RSS samples, calibration and",
        "not-run/semantic-delta tables are in `summary.json`, `verdicts.json`, `runs/` and the",
        "frozen inputs in this archive. No percentile averaging is used; values below are",
        "representative block ranges from the recomputed raw journals.",
        "",
    ])
    prof = summary["profiles"]
    # compact per-experiment tables
    lines.extend(["### Scheduler (CONTROL service latency and BULK wait p99 ranges across blocks; overhead mean ns/op range)", "", "| Candidate | Profile | Status | CONTROL service latency p99 ns | BULK wait p99 ns | Overhead ns/op |", "|---|---|---|---|---|---|"])
    for candidate, profiles_map in sorted(prof["scheduler"].items()):
        for profile_id in profiles["profile_order"]:
            bucket = profiles_map.get(profile_id)
            if not bucket:
                continue
            blocks = bucket["blocks"]
            status = f"{sum(1 for b in blocks if b['status']=='PASS')}/{len(blocks)}"
            def rng(values: list[Any]) -> str:
                vals = [v for v in values if isinstance(v, (int, float))]
                return f"{min(vals)}..{max(vals)}" if vals else "N/A"
            control = rng([b["metrics"].get("control_latency_p99_ns") for b in blocks])
            bulk = rng([b["metrics"].get("bulk_p99_ns") for b in blocks])
            overhead = rng([b["metrics"].get("overhead", {}).get("mean_ns_per_op") for b in blocks])
            lines.append(f"| `{candidate}` | `{profile_id}` | {status} | {control} | {bulk} | {overhead} |")
    lines.extend(["", "### Placement (block ranges)", "", "| Candidate | Profile | Status | Key measured values |", "|---|---|---|---|"])
    for candidate, profiles_map in sorted(prof["placement"].items()):
        for profile_id in profiles["profile_order"]:
            bucket = profiles_map.get(profile_id)
            if not bucket:
                continue
            blocks = bucket["blocks"]
            status = f"{sum(1 for b in blocks if b['status']=='PASS')}/{len(blocks)}"
            key = ""
            if "metadata-churn" in profile_id:
                key = f"total_changed={sum(int(b['metrics'].get('total_changed', 0)) for b in blocks)}; install_p99_ns={[b['metrics'].get('install_p99_ns') for b in blocks]}"
            elif profile_id == "stale-map-forwarding":
                key = f"stale_requests={[b['metrics'].get('stale_requests') for b in blocks]}; route_p99_ns={[b['metrics'].get('route_p99_ns') for b in blocks]}"
            else:
                key = f"owner_imbalance={[b['metrics'].get('owner_imbalance') for b in blocks]}; rack_coverage={[b['metrics'].get('rack_coverage_percent') for b in blocks]}; route_p99_ns={[b['metrics'].get('route_p99_ns') for b in blocks]}"
            lines.append(f"| `{candidate}` | `{profile_id}` | {status} | {key} |")
    lines.extend(["", "### Durable grouping (block ranges / arrays)", "", "| Candidate | Profile | Status | Key measured values |", "|---|---|---|---|"])
    for candidate, profiles_map in sorted(prof["grouping"].items()):
        for profile_id in profiles["profile_order"]:
            bucket = profiles_map.get(profile_id)
            if not bucket:
                continue
            blocks = bucket["blocks"]
            status = f"{sum(1 for b in blocks if b['status']=='PASS')}/{len(blocks)}"
            if profile_id.startswith("q1"):
                key = (
                    f"groups={blocks[0]['metrics'].get('groups')}; fsync_count={[b['metrics'].get('fsync_count') for b in blocks]}; "
                    f"overall_p99_ns={[b['metrics'].get('overall_latency_ns', {}).get('p99') for b in blocks]}; cold_p99_ns={[b['metrics'].get('cold_p99_ns') for b in blocks]}; "
                    f"write_amp_milli={[b['metrics'].get('write_amp_milli') for b in blocks]}; recovery_total_ns={[((b['metrics'].get('recovery', {}).get('open_total_ns') or 0) + (b['metrics'].get('recovery', {}).get('scan_total_ns') or 0)) for b in blocks]}"
                )
            else:
                key = (
                    f"groups={blocks[0]['metrics'].get('groups')}; voters={blocks[0]['metrics'].get('voters')}; "
                    f"commit_p99_ns={[b['metrics'].get('commit_ns', {}).get('p99') for b in blocks]}; cold_p99_ns={[b['metrics'].get('cold_p99_ns') for b in blocks]}; "
                    f"catchup_ns={[b['metrics'].get('catchup', {}).get('catchup_ns') for b in blocks]}; write_amp_milli={[b['metrics'].get('write_amp_milli') for b in blocks]}"
                )
            lines.append(f"| `{candidate}` | `{profile_id}` | {status} | {key} |")
    lines.extend([
        "",
        "## Pareto/frontier evidence",
        "",
        "Q1: " + json.dumps(decisions["adr_005"]["adr_005_q1"]["pareto_frontier"], sort_keys=True),
        "",
        "Q2: " + json.dumps(decisions["adr_005"]["adr_005_q2"]["pareto_frontier"], sort_keys=True),
        "",
        "## Limitations and explicit NOT_RUN / UNKNOWN",
        "",
        "- Single-host in-process isolated testkit spike; generator/adapter share the host and no",
        "  separate-generator H1 lab or physical NIC attribution is claimed (NIC headroom UNKNOWN).",
        "- Scheduler trials use a synthetic bounded mixed-class service quantum, not broker wire",
        "  traffic; PERF-P1 gate is an exploratory proxy at 80%/30% of measured calibration capacity.",
        "- Placement simulation validates/installs real metadata snapshots and routes through the",
        "  real decision seam, but membership mutations are in-process loops, not a multi-node",
        "  metadata Raft network campaign; hot single-key balancing is not provided by placement",
        "  (per-partition quotas/isolation remain required).",
        "- Q2 trials run RF=3 in-process loopback voters; physical multi-host failure domains,",
        "  real network partitions, hardware power loss and production mTLS/auth are NOT_RUN.",
        "  Q2 per-group fsync call count is not instrumented in the consensus adapter (UNKNOWN);",
        "  measured commit tail latency, stored/write bytes and recovery/catch-up timing are reported.",
        "- Q1 grouping uses a testkit-only multi-partition physical-shard adapter over the existing",
        "  single-partition WAL format; production WAL/durable grouping migration is NOT_RUN, WAL",
        "  in-place deletion/compaction is UNSUPPORTED, retention metadata sidecar is testkit-only.",
        "- CONTROL probe is an in-process thread-channel scheduling/wakeup probe, not the on-wire",
        "  broker CONTROL data path.",
        "- H1/multi-host, soak, production JWT/ACL/mTLS, TEST-012/TEST-013 full fault suites,",
        "  VAL-01/TEST-016 acceptance and held-out capacity-model validation points V1–V5 are",
        "  NOT_RUN; frozen thresholds, methodology and holdout definitions untouched.",
        "- ADR decisions are provisional exploratory recommendations; M5 rechecks grouping thresholds,",
        "  scheduler behavior and placement convergence on H1 with production auth/multi-host load.",
        "",
        "## Reproduce and verify",
        "",
        "```sh",
        "cargo build --release -p rovqet-testkit --bin m0f-trial --locked",
        "python3 benchmarks/run_m0f_trials.py --evidence-dir benchmarks/evidence/m0.1f-m0c \\",
        "  --profiles benchmarks/m0f-profiles.json --passport benchmarks/m0f-passport.json \\",
        "  --binary target/release/m0f-trial",
        "python3 benchmarks/m0f_oracle.py verify --evidence-dir benchmarks/evidence/m0.1f-m0c",
        "python3 -m unittest benchmarks.test_m0f_trials -v",
        "cargo test -p rovqet-testkit --lib m0f --locked",
        "```",
        "",
    ])
    return "\n".join(lines)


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
    actual_files = {path.relative_to(evidence_dir).as_posix() for path in evidence_dir.rglob("*") if path.is_file() and path.name != "checksums.sha256"}
    if set(listed) != actual_files:
        reasons.append(f"checksum file set mismatch missing={sorted(actual_files - set(listed))} extra={sorted(set(listed) - actual_files)}")
    for rel, digest in listed.items():
        path = evidence_dir / rel
        if path.is_file() and sha256_file(path) != digest:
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
        "campaign_passport.json", "profiles.json", "calibration.json", "environment.json",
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
        pins = passport["pins"]["source_files_sha256"]
        if sha256_file(evidence_dir / "profiles.json") != pins["benchmarks/m0f-profiles.json"]:
            reasons.append("evidence profiles hash differs from passport pin")
        if sha256_file(evidence_dir / "calibration.json") != passport["pins"]["calibration_sha256"]:
            reasons.append("evidence calibration hash differs from passport pin")
        summary, verdicts = aggregate_evidence(evidence_dir, profiles, passport)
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
        if args.evidence_dir is None:
            parser.error("verify requires --evidence-dir")
        reasons = verify_evidence(args.evidence_dir)
        if reasons:
            print(f"VERIFY FAIL ({len(reasons)} reasons)")
            for reason in reasons:
                print(f"- {reason}")
            return 1
        print("VERIFY PASS")
        return 0
    if args.run_dir is None:
        parser.error("reconcile-run requires --run-dir")
    raise SystemExit("reconcile-run is used through the runner; see run_m0f_trials.py")


if __name__ == "__main__":
    sys.exit(main())
