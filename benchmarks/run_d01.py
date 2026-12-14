#!/usr/bin/env python3
"""D-01 mixed-QoS exploratory runner.

The runner owns broker topology and external evidence collection. The real SDK
generator only writes class-specific JSONL events; replay re-derives counts and
cross-checks persisted Q1 WAL, Q2 voter states and durable cursors.

This is loopback plaintext research, not a production/H1/PERF/VAL-01 qualification.
No percentile is averaged across runs or lanes.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import threading
import time

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("run_q0", Path(__file__).with_name("run_q0.py"))
Q0 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(Q0)
sys.path.insert(0, str(ROOT / "scripts"))
import test_q2_publish as q2_harness  # noqa: E402

D01 = "rovqet-d01-v1"
PROFILE_FILE = Path(__file__).with_name("d01-profiles.json")


def free_port(used):
    for _ in range(1000):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        if port not in used:
            used.add(port)
            return port
    raise RuntimeError("no free loopback port")


class Broker:
    """One broker process with a bounded readiness wait and complete stderr."""

    def __init__(self, name, command, env=None):
        self.name = name
        self.command = command
        self.env = env or dict(os.environ)
        self.process = None
        self.lines = []
        self.condition = threading.Condition()
        self.ready = None
        self.reader = None

    def start(self):
        self.process = subprocess.Popen(
            self.command,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            env=self.env,
        )
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()
        return self

    def _read(self):
        assert self.process is not None and self.process.stderr is not None
        for line in self.process.stderr:
            line = line.rstrip()
            with self.condition:
                self.lines.append(line)
                self.condition.notify_all()
            if "listening on " in line and self.ready is None:
                self.ready = line.rsplit(" ", 1)[1]
        self.process.stderr.close()

    def wait_ready(self, timeout=30):
        deadline = time.monotonic() + timeout
        with self.condition:
            while self.ready is None:
                if self.process.poll() is not None:
                    raise RuntimeError(
                        f"{self.name} exited before readiness: " + " | ".join(self.lines[-8:])
                    )
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError(
                        f"{self.name} readiness timeout: " + " | ".join(self.lines[-8:])
                    )
                self.condition.wait(min(0.1, remaining))
            return self.ready

    def wait_for(self, marker, timeout=45):
        deadline = time.monotonic() + timeout
        with self.condition:
            while True:
                if any(marker in line for line in self.lines):
                    return
                if self.process.poll() is not None:
                    raise RuntimeError(
                        f"{self.name} exited before {marker!r}: " + " | ".join(self.lines[-8:])
                    )
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError(
                        f"{self.name} never printed {marker!r}: " + " | ".join(self.lines[-8:])
                    )
                self.condition.wait(min(0.1, remaining))

    def stop(self, timeout=20):
        if self.process is None or self.process.poll() is not None:
            return None if self.process is None else self.process.returncode
        self.process.send_signal(signal.SIGINT)
        try:
            self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=10)
        if self.reader:
            self.reader.join(timeout=5)
        return self.process.returncode

    def kill(self):
        if self.process is not None and self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=10)
        if self.reader:
            self.reader.join(timeout=5)


def run_bounded(command, env, timeout):
    try:
        result = subprocess.run(command, env=env, capture_output=True, text=True, timeout=timeout)
        return {
            "stdout": result.stdout,
            "stderr": result.stderr,
            "returncode": result.returncode,
            "timed_out": False,
            "timeout_seconds": timeout,
        }
    except subprocess.TimeoutExpired as error:
        def text(value):
            return value.decode() if isinstance(value, bytes) else (value or "")
        return {
            "stdout": text(error.stdout),
            "stderr": text(error.stderr),
            "returncode": None,
            "timed_out": True,
            "timeout_seconds": timeout,
        }


def sha256_file(path):
    try:
        digest = hashlib.sha256()
        with Path(path).open("rb") as source:
            for block in iter(lambda: source.read(1024 * 1024), b""):
                digest.update(block)
        return digest.hexdigest()
    except OSError:
        return "UNAVAILABLE"


def binary_hashes(paths):
    return {name: sha256_file(path) for name, path in paths.items()}


def validate_resource_evidence(run_dir):
    path = Path(run_dir) / "resources.jsonl"
    if not path.is_file() or path.stat().st_size == 0:
        return {"valid": False, "reason": "missing or empty resources.jsonl"}
    rows = []
    try:
        for line in path.read_text().splitlines():
            if line.strip():
                rows.append(json.loads(line))
    except (OSError, ValueError) as error:
        return {"valid": False, "reason": f"resource JSONL invalid: {error}"}
    if not rows:
        return {"valid": False, "reason": "resource JSONL has no samples"}
    def live(name):
        return any(
            isinstance(row.get(name), dict)
            and all(isinstance(row[name].get(key), (int, float)) and row[name][key] >= 0
                    for key in ("rss_bytes", "cpu_seconds", "fd_count"))
            for row in rows
        )
    missing = [] if live("broker") else ["broker"]
    if not any(live(name) for name in ("generator", "idle-generator")):
        missing.append("generator/idle-generator")
    if missing:
        return {"valid": False, "reason": f"no live samples for {missing}", "samples": len(rows)}
    return {"valid": True, "samples": len(rows)}


def lane_rate(profile, lane):
    return int(profile.get(lane, {}).get("rate", 0))


def lane_total(profile, lane, warmup_secs, steady_secs):
    rate = lane_rate(profile, lane)
    if rate <= 0:
        return 0
    return math.ceil(warmup_secs * rate) + math.ceil(steady_secs * rate)


def q1_flags(profile, q1_dir):
    q1 = profile.get("q1", {})
    return [
        "--q1-data-dir", str(q1_dir),
        "--q1-topic", str(q1.get("topic", "durable")),
        "--q1-tenant-id", str(q1.get("tenant_id", 1)),
        "--q1-topic-id", str(q1.get("topic_id", 3)),
        "--q1-partition-id", str(q1.get("partition_id", 0)),
        "--q1-incarnation", str(q1.get("incarnation", 42)),
        "--q1-owner-epoch", str(q1.get("ownership_epoch", 7)),
        "--q1-initialize-new-log", "true",
    ]


def q2_node_flags(profile, node, ports, q2_dir, metadata):
    q2 = profile.get("q2", {})
    cluster_peers = []
    for member in (1, 2, 3):
        if member != node:
            cluster_peers += ["--cluster-peer", f"{member}=127.0.0.1:{ports[member]['cluster']}"]
    q2_peers = []
    for member in (1, 2, 3):
        q2_peers += ["--q2-peer", f"{member}=127.0.0.1:{ports[member]['q2']}"]
    return [
        "--cluster-id", "4242",
        "--node-id", str(node),
        "--cluster-listen", f"127.0.0.1:{ports[node]['cluster']}",
        *cluster_peers,
        "--cluster-metadata", str(metadata),
        "--q2-data-dir", str(q2_dir),
        "--q2-topic", str(q2.get("topic", "durable-q2")),
        "--q2-tenant-id", str(q2.get("tenant_id", 1)),
        "--q2-topic-id", str(q2.get("topic_id", 4)),
        "--q2-partition-id", str(q2.get("partition_id", 0)),
        "--q2-shard-id", "7",
        "--q2-incarnation", str(q2.get("incarnation", 42)),
        "--q2-raft-listen", f"127.0.0.1:{ports[node]['q2']}",
        *q2_peers,
        "--q2-bootstrap", "true" if node == 1 else "false",
        *(
            ["--q2-state-backend", os.environ["ROVQET_Q2_STATE_BACKEND"]]
            if os.environ.get("ROVQET_Q2_STATE_BACKEND")
            else []
        ),
    ]


def metadata_fixture(profile, ports):
    topics = []
    partitions = []
    if lane_rate(profile, "q1") > 0:
        q1 = profile.get("q1", {})
        q1_topic_id = int(q1.get("topic_id", 3))
        topics.append({"topic_id": q1_topic_id, "durable_class": 1, "policy_revision": 1})
        partitions.append({
            "tenant_id": int(q1.get("tenant_id", 1)),
            "topic_id": q1_topic_id,
            "partition_id": int(q1.get("partition_id", 0)),
            "owner": 1,
            "ownership_epoch": int(q1.get("ownership_epoch", 7)),
            "lease_valid_for_ms": 600_000,
            "desired_replicas": 1,
            "shard_id": 8,
            "required_policy_revision": 1,
        })
    q2 = profile.get("q2", {})
    q2_topic_id = int(q2.get("topic_id", 4))
    topics.append({"topic_id": q2_topic_id, "durable_class": 2, "policy_revision": 1})
    partitions.append({
        "tenant_id": int(q2.get("tenant_id", 1)),
        "topic_id": q2_topic_id,
        "partition_id": int(q2.get("partition_id", 0)),
        "owner": 1,
        "ownership_epoch": int(q2.get("ownership_epoch", 5)),
        "lease_valid_for_ms": 600_000,
        "desired_replicas": 3,
        "shard_id": 7,
        "required_policy_revision": 1,
    })
    return {
        "cluster_id": 4242,
        "revision": 1,
        "issued_at_ms": 1,
        "revalidate_after_ms": 600_000,
        "acl_revision": 1,
        "policy_revision": 1,
        "capability_revision": 1,
        "nodes": [
            {"node": member, "address": f"127.0.0.1:{ports[member]['cluster']}"}
            for member in (1, 2, 3)
        ],
        "topics": topics,
        "partitions": partitions,
    }


def diag_flags(args, suffix, output=None):
    journal = getattr(args, "diag_journal", None)
    if journal is None:
        return []
    prefix = str(journal)
    if output is not None:
        prefix = f"{prefix}-{Path(output).name}"
    return ["--diag-journal", f"{prefix}-{suffix}"]


def generator_command(profile, endpoint, seed, output, warmup_secs, steady_secs, drain_ms):
    command = [
        "--endpoint", endpoint,
        "--output", str(output),
        "--seed", str(seed),
        "--warmup-secs", str(warmup_secs),
        "--steady-secs", str(steady_secs),
        "--drain-ms", str(drain_ms),
        "--max-inflight", str(profile.get("max_inflight", 128)),
    ]
    q0 = profile.get("q0", {})
    if lane_rate(profile, "q0") > 0:
        command += [
            "--q0-topic", str(q0.get("topic", "demo")),
            "--q0-publishers", str(q0.get("publishers", 1)),
            "--q0-subscribers", str(q0.get("subscribers", 1)),
            "--q0-rate", str(q0.get("rate", 0)),
            "--q0-payload-bytes", str(q0.get("payload_bytes", 256)),
            "--q0-allow-pressure", "true" if profile.get("q0_allow_pressure") else "false",
        ]
    for lane in ("q1", "q2"):
        if lane_rate(profile, lane) <= 0:
            continue
        cfg = profile[lane]
        command += [
            f"--{lane}-topic", str(cfg.get("topic", "durable" if lane == "q1" else "durable-q2")),
            f"--{lane}-publishers", str(cfg.get("publishers", 1)),
            f"--{lane}-rate", str(cfg.get("rate", 0)),
            f"--{lane}-payload-bytes", str(cfg.get("payload_bytes", 256)),
            f"--{lane}-tenant-id", str(cfg.get("tenant_id", 1)),
            f"--{lane}-topic-id", str(cfg.get("topic_id", 3 if lane == "q1" else 4)),
            f"--{lane}-partition-id", str(cfg.get("partition_id", 0)),
            f"--{lane}-incarnation", str(cfg.get("incarnation", 42)),
            f"--{lane}-ownership-epoch", str(cfg.get("ownership_epoch", 7 if lane == "q1" else 5)),
            f"--{lane}-producer-base", str(cfg.get("producer_base", 100_000 if lane == "q1" else 200_000)),
            f"--{lane}-producer-epoch", str(cfg.get("producer_epoch", 0)),
            f"--{lane}-group-id", str(cfg.get("group_id", 9001 if lane == "q1" else 9002)),
            f"--{lane}-max-messages", str(cfg.get("max_messages", 64)),
            f"--{lane}-max-bytes", str(cfg.get("max_bytes", 65536)),
        ]
    if lane_rate(profile, "q2") > 0:
        command += ["--q2-voters", "3", "--q2-healthy", "true"]
    return command


def collect_q1(read_q1, endpoint, q1):
    env = dict(os.environ, ROVQET_ADDR=endpoint)
    records = []
    offset = 0
    for _ in range(4096):
        result = run_bounded([
            str(read_q1),
            str(q1.get("topic", "durable")),
            str(q1.get("tenant_id", 1)),
            str(q1.get("topic_id", 3)),
            str(q1.get("partition_id", 0)),
            str(q1.get("incarnation", 42)),
            str(offset), "64", "65536", "0",
        ], env, 30)
        if result["timed_out"] or result["returncode"] != 0:
            raise RuntimeError(f"read_q1 failed: {result}")
        end = None
        for line in result["stdout"].splitlines():
            parts = line.split()
            if not parts:
                continue
            if parts[0] == "READ_RECORD" and len(parts) == 5:
                records.append({
                    "offset": int(parts[2]),
                    "message_id": int(parts[3]),
                    "digest": hashlib.sha256(bytes.fromhex(parts[4])).hexdigest(),
                })
            elif parts[0] == "READ_END" and len(parts) == 6:
                end = {"incarnation": int(parts[1]), "next": int(parts[2]),
                       "has_more": parts[3] == "1", "status": int(parts[4]),
                       "encoded_bytes": int(parts[5])}
        if end is None:
            raise RuntimeError("read_q1 returned no validated READ_END")
        if not end["has_more"]:
            break
        if end["next"] == offset:
            raise RuntimeError("read_q1 continuation did not advance")
        offset = end["next"]
    return records


def last_cursor(events_path, lane):
    generation = None
    next_offset = None
    with open(events_path, encoding="utf-8") as events:
        for line in events:
            record = json.loads(line)
            if record.get("event") == "cursor_observed" and record.get("lane") == lane:
                generation = record["generation"]
                next_offset = record["next"]
    return generation, next_offset


def collect_q2(profile, node_dirs, group_id, total, timeout=15):
    q2 = profile.get("q2", {})
    tenant = int(q2.get("tenant_id", 1))
    topic = int(q2.get("topic_id", 4))
    partition = int(q2.get("partition_id", 0))
    key = f"{tenant}:{topic}:{partition}"
    deadline = time.monotonic() + timeout
    voters = {}
    while True:
        voters = {}
        complete = True
        for node, directory in node_dirs.items():
            path = directory / "state" / "state.json"
            if not path.exists():
                complete = False
                voters[node] = {"node": node, "messages": [], "cursor": None,
                                "status": "UNAVAILABLE: state.json absent"}
                continue
            document = json.loads(path.read_text(encoding="utf-8"))
            if document.get("format") == "q2-fresh-sqlite":
                state = q2_harness._sqlite_state(directory) or {}
            else:
                state = document.get("state", {})
            part = (state.get("partitions") or {}).get(key)
            if part is None:
                complete = False
                voters[node] = {"node": node, "messages": [], "cursor": None,
                                "status": "UNAVAILABLE: partition absent"}
                continue
            messages = [
                {
                    "offset": message.get("logical_offset"),
                    "message_id": message.get("message_id"),
                    "digest": bytes(message.get("payload_digest") or []).hex(),
                }
                for message in (part.get("messages") or [])
            ]
            groups = part.get("groups") or {}
            group = groups.get(str(group_id))
            cursor = None
            if group is not None:
                cursor = {
                    "group_id": group_id,
                    "generation": group.get("generation"),
                    "next": group.get("cursor"),
                }
            voters[node] = {"node": node, "messages": messages, "cursor": cursor}
            if len(messages) != total or cursor is None or cursor["next"] != total:
                complete = False
        if complete or time.monotonic() >= deadline:
            return voters
        time.sleep(0.05)


def q1_manifest_records(q1_dir):
    """Durable WAL record count from the frozen v1 MANIFEST, not a message count."""
    path = Path(q1_dir) / "MANIFEST"
    try:
        manifest = path.read_bytes()
        if manifest[:8] != b"RQWM\x00\x01\x00\x00":
            return None
        return int.from_bytes(manifest[69:77], "big")
    except (OSError, ValueError):
        return None


def q1_segments(q1_dir):
    directory = Path(q1_dir)
    if not directory.is_dir():
        return {"status": "UNAVAILABLE", "reason": "Q1 directory absent"}
    segments = sorted(directory.glob("segment-*.wal"))
    manifest = directory / "MANIFEST"
    return {
        "segment_count": len(segments),
        "segment_bytes": sum(path.stat().st_size for path in segments),
        "manifest_bytes": manifest.stat().st_size if manifest.is_file() else None,
        "files": [path.name for path in segments],
    }


def start_common_broker(binary, profile, directory, extra=(), max_connections=1024):
    command = [
        str(binary), "--listen", "127.0.0.1:0", "--max-connections",
        str(max_connections), "--metrics-interval-ms", "250", *extra,
    ]
    if max_connections > 1024:
        command += ["--connection-budget-bytes", str(max_connections * 1_380_352)]
    broker = Broker("broker-1", command).start()
    endpoint = broker.wait_ready()
    return broker, endpoint


def run_one(name, profile, seed, output, args, warmup_secs, steady_secs, drain_ms):
    output.mkdir(parents=True, exist_ok=False)
    run = {
        "schema": D01,
        "profile": name,
        "profile_config": profile,
        "seed": seed,
        "environment": Q0.environment(),
        "binary_hashes": binary_hashes({
            "broker": args.broker,
            "generator": args.generator,
            "read_q1": args.read_q1,
            "q1_cursor": args.q1_cursor,
            "idle_generator": args.idle_generator,
        }),
        "cpu_scope": "mean/peak sampled process lifetime including setup and drain; not a steady-state CPU claim",
        "q1_replay_scope": "live SDK READ from the current owner's file-backed Q1 WAL; not offline post-crash recovery",
        "evidence_class": profile.get("evidence_class", "exploratory"),
        **Q0.git_info(),
        "warmup_secs": warmup_secs,
        "steady_secs": steady_secs,
        "drain_ms": drain_ms,
        "status": "INCOMPLETE",
    }
    brokers = {}
    sampler = Q0.ResourceSampler(output / "resources.jsonl", args.sample_interval)
    sampler_started = False
    generator = None
    idle_process = None
    try:
        q1_dir = output / "q1"
        q1_dir.mkdir()
        q2_root = output / "q2"
        q2_root.mkdir()
        node_dirs = {node: q2_root / f"node{node}" for node in (1, 2, 3)}
        for directory in node_dirs.values():
            directory.mkdir()

        if profile.get("compose"):
            run.update(
                status="NOT_RUN",
                reason="P6 is a documented composition, not a single process tree",
                compose=profile["compose"],
                next_action=(
                    "run benchmarks/run_q0.py --profiles D-idle-10000 first, then this "
                    "runner with --profiles P1 as a separate process tree; do not merge "
                    "the idle and active observations into one capacity claim"
                ),
            )
            (output / "run.json").write_text(json.dumps(run, indent=2) + "\n")
            return run
        if profile.get("status") == "NOT_RUN":
            run.update(status="NOT_RUN", reason=profile.get("reason", "declared NOT_RUN"))
            (output / "run.json").write_text(json.dumps(run, indent=2) + "\n")
            return run

        if profile.get("topology") == "three-broker" or lane_rate(profile, "q2") > 0:
            used = set()
            ports = {node: {"client": free_port(used), "cluster": free_port(used),
                            "q2": free_port(used)} for node in (1, 2, 3)}
            metadata = output / "metadata.json"
            metadata.write_text(json.dumps(metadata_fixture(profile, ports), indent=2) + "\n")
            env = dict(os.environ)
            node_dirs = {}
            for node in (2, 3):
                command = [
                    str(args.broker), "--listen", f"127.0.0.1:{ports[node]['client']}",
                    "--max-connections", "1024", "--metrics-interval-ms", "250",
                    *q2_node_flags(profile, node, ports, q2_root / f"node{node}", metadata),
                    *diag_flags(args, f"node{node}", output),
                ]
                broker = Broker(f"node-{node}", command, env).start()
                brokers[node] = broker
                node_dirs[node] = q2_root / f"node{node}"
            node1_extra = q2_node_flags(profile, 1, ports, q2_root / "node1", metadata)
            if lane_rate(profile, "q1") > 0:
                node1_extra += q1_flags(profile, q1_dir)
            node1_extra += diag_flags(args, "node1", output)
            node1 = Broker("node-1", [
                str(args.broker), "--listen", f"127.0.0.1:{ports[1]['client']}",
                "--max-connections", "1024", "--metrics-interval-ms", "250", *node1_extra,
            ], env).start()
            brokers[1] = node1
            node1.wait_ready()
            endpoint = f"127.0.0.1:{ports[1]['client']}"
            for node in (2, 3):
                brokers[node].wait_ready()
            node1.wait_for("Q2 authority: epoch=", timeout=45)
            if lane_rate(profile, "q1") > 0:
                node1.wait_for("Q1 authority: epoch=", timeout=45)
            # A Q2 group may know its committed authority before an election has
            # produced a leader. Settle the startup election before the workload clock
            # starts; this is topology setup, not a measurement window.
            time.sleep(1.0)
            node_dirs[1] = q2_root / "node1"
            run["brokers"] = {str(node): broker.command for node, broker in brokers.items()}
        else:
            extra = []
            if lane_rate(profile, "q1") > 0:
                extra += q1_flags(profile, q1_dir)
            extra += diag_flags(args, "node1", output)
            idle_connections = int(profile.get("idle_connections", 0))
            max_connections = max(1024, idle_connections + 64) if idle_connections else 1024
            broker, endpoint = start_common_broker(
                args.broker, profile, output, extra, max_connections=max_connections
            )
            brokers[1] = broker
            run["brokers"] = {"1": broker.command}

        run["endpoint"] = endpoint
        run["topology"] = (
            "three-broker" if profile.get("topology") == "three-broker"
            or lane_rate(profile, "q2") > 0 else "single-broker"
        )
        run["active_lanes"] = [
            lane for lane in ("q0", "q1", "q2") if lane_rate(profile, lane) > 0
        ]
        for node, broker in brokers.items():
            sampler.set_process("broker" if node == 1 else f"voter-{node}", broker.process.pid)
        sampler.start()
        sampler_started = True

        idle_connections = int(profile.get("idle_connections", 0))
        if idle_connections:
            idle_output = output / "idle"
            idle_output.mkdir()
            idle_secs = float(profile.get("idle_secs", 5.0))
            idle_command = [
                str(args.idle_generator),
                "--endpoint", endpoint,
                "--idle-connections", str(idle_connections),
                "--duration-secs", str(idle_secs),
                "--output", str(idle_output),
            ]
            run["idle_command"] = idle_command
            idle_process = subprocess.Popen(
                idle_command, env=dict(os.environ, ROVQET_ADDR=endpoint),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            sampler.set_process("idle-generator", idle_process.pid)
            if any(lane_rate(profile, lane) > 0 for lane in ("q0", "q1", "q2")):
                time.sleep(1.0)  # let the focused idle set become established

        generator_output = output / "generator"
        active = any(lane_rate(profile, lane) > 0 for lane in ("q0", "q1", "q2"))
        if active:
            command = [
                str(args.generator), "d01-load",
                *generator_command(profile, endpoint, seed, generator_output,
                                   warmup_secs, steady_secs, drain_ms),
            ]
            journal = getattr(args, "diag_journal", None)
            if journal is not None:
                command += ["--diag-journal", str(generator_output / "diagnostics.jsonl")]
            run["generator_command"] = command
            generator_output.mkdir()
            generator = subprocess.Popen(
                command, env=dict(os.environ, ROVQET_ADDR=endpoint),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            sampler.set_process("generator", generator.pid)
            try:
                stdout, stderr = generator.communicate(timeout=args.timeout)
            except subprocess.TimeoutExpired:
                generator.kill()
                stdout, stderr = generator.communicate(timeout=10)
                run.update(status="INVALID", generator_timeout=True)
            run["generator_stdout"] = stdout
            run["generator_stderr"] = stderr
            run["generator_exit"] = generator.returncode
            if generator.returncode != 0:
                run["status"] = "INVALID"
        else:
            run["generator_skipped"] = "idle-only profile; no active lane selected"
        if idle_process is not None:
            try:
                idle_stdout, idle_stderr = idle_process.communicate(
                    timeout=float(profile.get("idle_secs", 5.0)) + args.timeout
                )
            except subprocess.TimeoutExpired:
                idle_process.kill()
                idle_stdout, idle_stderr = idle_process.communicate(timeout=10)
                run.update(status="INVALID", idle_timeout=True)
            run["idle_stdout"] = idle_stdout
            run["idle_stderr"] = idle_stderr
            run["idle_exit"] = idle_process.returncode
            if idle_process.returncode != 0:
                run["status"] = "INVALID"
            idle_summary = output / "idle" / "summary.json"
            if idle_summary.exists():
                run["idle_result"] = json.loads(idle_summary.read_text())

        persisted = {}
        if lane_rate(profile, "q1") > 0 and generator.returncode == 0:
            try:
                records = collect_q1(args.read_q1, endpoint, profile.get("q1", {}))
                generation, _ = last_cursor(generator_output / "events.jsonl", "q1")
                cursor = None
                if generation is not None:
                    cursor_result = run_bounded([
                        str(args.q1_cursor),
                        str(profile["q1"].get("topic", "durable")),
                        str(profile["q1"].get("tenant_id", 1)),
                        str(profile["q1"].get("topic_id", 3)),
                        str(profile["q1"].get("partition_id", 0)),
                        str(profile["q1"].get("incarnation", 42)),
                        str(profile["q1"].get("group_id", 9001)),
                        str(generation),
                    ], dict(os.environ, ROVQET_ADDR=endpoint), 20)
                    run["q1_cursor_command_result"] = cursor_result
                    if cursor_result["returncode"] == 0:
                        cursor = json.loads(cursor_result["stdout"].strip().splitlines()[-1])
                persisted["q1"] = {
                    "records": records,
                    "cursor": (
                        {
                            "group_id": profile["q1"].get("group_id", 9001),
                            "generation": cursor.get("generation"),
                            "next": cursor.get("next"),
                        }
                        if cursor is not None
                        else None
                    ),
                    "wal_records": q1_manifest_records(q1_dir),
                }
            except Exception as error:
                run["q1_evidence_error"] = f"{type(error).__name__}: {error}"
                run["status"] = "INVALID"
        if lane_rate(profile, "q2") > 0:
            group_id = int(profile["q2"].get("group_id", 9002))
            total = lane_total(profile, "q2", warmup_secs, steady_secs)
            voters = collect_q2(profile, node_dirs, group_id, total)
            persisted["q2"] = {"voters": list(voters.values())}
            run["q2_voters"] = voters
        (output / "persisted.json").write_text(json.dumps(persisted, indent=2) + "\n")

        if sampler_started:
            sampler.stop()
        run["resources"] = Q0.summarize_resources(output / "resources.jsonl")
        run["resource_evidence"] = validate_resource_evidence(output)
        if not run["resource_evidence"]["valid"]:
            run["status"] = "INVALID"

        if active:
            replay = run_bounded(
                [str(args.generator), "d01-replay", "--run", str(output)],
                dict(os.environ), 60,
            )
            run["replay"] = replay
            if replay["timed_out"] or replay["returncode"] != 0:
                run["status"] = "INVALID"
            else:
                summary_path = output / "summary.json"
                if summary_path.exists():
                    run["generator_result"] = json.loads(summary_path.read_text())
                    run["warmup"] = {
                        lane: {
                            "offered_warmup": values.get("offered_warmup"),
                            "delivered_warmup": values.get("delivered_warmup"),
                            "missing_warmup_deliveries": values.get("missing_warmup_deliveries"),
                        }
                        for lane, values in run["generator_result"].get("lanes", {}).items()
                    }
                    (generator_output / "summary.json").write_text(summary_path.read_text())
                    if run["generator_result"].get("valid") is not True:
                        run["status"] = "INVALID"
                if run.get("status") != "INVALID":
                    run["status"] = "COMPLETE"
        elif run.get("status") != "INVALID" and run.get("idle_exit") == 0:
            run["status"] = "COMPLETE"

        run["filesystems"] = {
            "output": Q0.filesystem_info(output),
            "q1": Q0.filesystem_info(q1_dir) if lane_rate(profile, "q1") > 0 else None,
            "q2": {
                str(node): Q0.filesystem_info(directory)
                for node, directory in node_dirs.items()
            } if lane_rate(profile, "q2") > 0 else None,
        }
        run["q1_segments"] = q1_segments(q1_dir) if lane_rate(profile, "q1") > 0 else None
        run["metric_limits"] = {
            "exclusive_kernel_socket_memory": "UNAVAILABLE",
            "fsync_latency": "UNAVAILABLE",
            "raft_replication_latency": "UNAVAILABLE",
            "replication_wire_bytes": "UNAVAILABLE: not directly observed",
            "note": "Q1-Q0 and Q2-Q1 latency differences are not attributed solely to fsync or replication.",
        }
    except Exception as error:
        run["status"] = "INVALID"
        run["error"] = f"{type(error).__name__}: {error}"
    finally:
        if sampler_started:
            try:
                sampler.stop()
            except Exception as error:
                run.setdefault("errors", []).append(f"sampler: {error}")
                run["status"] = "INVALID"
        if generator is not None and generator.poll() is None:
            generator.kill()
            generator.wait(timeout=10)
        if idle_process is not None and idle_process.poll() is None:
            idle_process.kill()
            idle_process.wait(timeout=10)
        process_exits = []
        for node, broker in brokers.items():
            code = broker.stop()
            process_exits.append({
                "node": str(node),
                "pid": broker.process.pid if broker.process is not None else None,
                "command": broker.command,
                "signal": "SIGINT",
                "returncode": code,
            })
        run["process_exits"] = process_exits
        run["finished_utc"] = dt.datetime.now(dt.timezone.utc).isoformat()
        (output / "run.json").write_text(json.dumps(run, indent=2) + "\n")
    return run


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profiles", default="P1,P2,P3,P4")
    parser.add_argument("--profile-file", type=Path, default=PROFILE_FILE)
    parser.add_argument("--repetitions", type=int)
    parser.add_argument("--seed", type=int)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--broker", type=Path, default=ROOT / "target/release/rovqet")
    parser.add_argument("--generator", type=Path, default=ROOT / "target/release/d01")
    parser.add_argument("--read-q1", type=Path, default=ROOT / "target/release/examples/read_q1")
    parser.add_argument("--q1-cursor", type=Path, default=ROOT / "target/release/examples/q1_cursor")
    parser.add_argument("--idle-generator", type=Path, default=ROOT / "target/release/rovqet-testkit")
    parser.add_argument("--warmup-secs", type=float)
    parser.add_argument("--steady-secs", type=float)
    parser.add_argument("--drain-ms", type=int)
    parser.add_argument("--sample-interval", type=float, default=0.1)
    parser.add_argument("--timeout", type=float, default=60)
    parser.add_argument("--diag-journal", type=Path,
                        help="opt-in diagnostic prefix; default off")
    return parser.parse_args()


def main():
    args = parse_args()
    document = json.loads(args.profile_file.read_text())
    profiles = document["profiles"]
    chosen = args.profiles.split(",")
    if any(name not in profiles for name in chosen):
        raise SystemExit("unknown profile")
    if args.output.exists():
        raise SystemExit("output directory must be new; existing evidence is never overwritten")
    repetitions = args.repetitions if args.repetitions is not None else document.get("repetitions", 1)
    seed = args.seed if args.seed is not None else document.get("seed", 42)
    warmup_secs = args.warmup_secs if args.warmup_secs is not None else document.get("warmup_secs", 1.0)
    steady_secs = args.steady_secs if args.steady_secs is not None else document.get("steady_secs", 3.0)
    if args.drain_ms is not None:
        drain_override = args.drain_ms
    else:
        drain_override = None
    if repetitions < 1 or not 0.01 <= args.sample_interval <= 5 or not 0 < args.timeout <= 600:
        raise SystemExit("invalid repetitions, sample interval or timeout")
    args.output.mkdir(parents=True)
    manifest = {
        "schema": D01,
        **Q0.git_info(),
        "environment": Q0.environment(),
        "profile_file": str(args.profile_file.resolve()),
        "binary_hashes": binary_hashes({
            "broker": args.broker,
            "generator": args.generator,
            "read_q1": args.read_q1,
            "q1_cursor": args.q1_cursor,
            "idle_generator": args.idle_generator,
        }),
        "cpu_scope": "mean/peak sampled process lifetime including setup and drain; not a steady-state CPU claim",
        "q1_replay_scope": "live SDK READ from the current owner's file-backed Q1 WAL; not offline post-crash recovery",
        "runs": [],
        "notes": [
            "Exploratory loopback plaintext D-01, not H1/PERF/VAL-01 qualification",
            "No percentile is averaged across runs or lanes",
            "Loopback and /proc/net counters are network-namespace aggregates",
            "fsync/replication latency and replication wire bytes are UNAVAILABLE",
        ],
    }
    for name in chosen:
        profile = profiles[name]
        profile_warmup = (
            args.warmup_secs if args.warmup_secs is not None
            else profile.get("warmup_secs", warmup_secs)
        )
        profile_steady = (
            args.steady_secs if args.steady_secs is not None
            else profile.get("steady_secs", steady_secs)
        )
        for repeat in range(repetitions):
            drain_ms = drain_override if drain_override is not None else profile.get("drain_ms", document.get("drain_ms", 3000))
            result = run_one(name, profile, seed + repeat, args.output / f"{name}-r{repeat + 1}",
                             args, profile_warmup, profile_steady, drain_ms)
            manifest["runs"].append({
                "directory": f"{name}-r{repeat + 1}",
                "profile": name,
                "seed": seed + repeat,
                "status": result["status"],
            })
            (args.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
            print(f"{name} r{repeat + 1}: {result['status']}", flush=True)
    return 1 if any(run["status"] == "INVALID" for run in manifest["runs"]) else 0


if __name__ == "__main__":
    sys.exit(main())
