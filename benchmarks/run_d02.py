#!/usr/bin/env python3
"""D-02 initial harness: matched Core and JetStream smoke/shape runner.

The runner owns NATS process topology, external stream/consumer checks and the
post-SIGKILL restart observation. It reuses the proven run_q0 runner for Core and the
D-01 runner for the Rovqet durable side. The new d02 adapter only generates the NATS
JetStream side and emits raw JSONL; a separate replay derives the oracle.

This file intentionally does not execute the main N1-N5 matrix by default. Pass an
explicit subset and bounded windows for initial harness/smoke work.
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
import urllib.request

ROOT = Path(__file__).resolve().parents[1]


def module(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(filename))
    loaded = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(loaded)
    return loaded


Q0 = module("run_q0", "run_q0.py")
D01 = module("run_d01", "run_d01.py")
INSTALL = module("install_nats", "install_nats.py")

SCHEMA = "rovqet-d02-v1"
PROFILE_FILE = Path(__file__).with_name("d02-profiles.json")
D01_PROFILE_FILE = Path(__file__).with_name("d01-profiles.json")
PERSISTENT_FSTYPES = {"ext2", "ext3", "ext4", "xfs", "btrfs", "zfs", "f2fs", "jfs", "reiserfs"}
MEMORY_FSTYPES = {"tmpfs", "ramfs", "overlay", "overlayfs", "squashfs"}


def utc_now():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def sha256_file(path):
    return D01.sha256_file(path)


def run_bounded(command, timeout, env=None):
    try:
        result = subprocess.run(command, capture_output=True, text=True, timeout=timeout,
                                env=env or dict(os.environ))
        return {"command": [str(value) for value in command], "returncode": result.returncode,
                "stdout": result.stdout, "stderr": result.stderr, "timed_out": False}
    except subprocess.TimeoutExpired as error:
        def text(value):
            return value.decode() if isinstance(value, bytes) else (value or "")
        return {"command": [str(value) for value in command], "returncode": None,
                "stdout": text(error.stdout), "stderr": text(error.stderr), "timed_out": True}
    except OSError as error:
        return {"command": [str(value) for value in command], "returncode": None,
                "stdout": "", "stderr": f"UNAVAILABLE: {error}", "timed_out": False}


def mount_type(path):
    try:
        result = subprocess.run(["findmnt", "-no", "FSTYPE", "--target", str(path)],
                                capture_output=True, text=True, timeout=5)
        if result.returncode == 0 and result.stdout.strip():
            return result.stdout.strip()
    except (OSError, subprocess.SubprocessError):
        pass
    return "UNAVAILABLE"


def mount_is_persistent(path):
    fstype = mount_type(path)
    return fstype in PERSISTENT_FSTYPES, fstype


def require_persistent(path, label):
    ok, fstype = mount_is_persistent(path)
    if not ok:
        raise RuntimeError(
            f"{label} at {path} is on {fstype}; a tmpfs/ramfs/overlay/unknown mount cannot "
            "support a persistent store claim"
        )
    return fstype


def binary_info(binary):
    result = {
        "path": str(binary),
        "sha256": sha256_file(binary),
        "version": "UNAVAILABLE",
        "build_info": "UNAVAILABLE",
    }
    if not binary.is_file():
        result["status"] = "UNAVAILABLE: binary absent"
        return result
    version = run_bounded([str(binary), "--version"], 10)
    if version["returncode"] == 0:
        result["version"] = version["stdout"].strip()
    else:
        result["version_error"] = version["stderr"].strip()
    build = run_bounded(["go", "version", "-m", str(binary)], 10)
    if build["returncode"] == 0:
        result["build_info"] = build["stdout"].strip()
    result["size_bytes"] = binary.stat().st_size
    return result


def verify_pinned(binary, verify_network=False):
    info = binary_info(binary)
    if info["version"] != "nats-server: v2.11.10":
        raise ValueError(f"expected pinned nats-server v2.11.10, observed {info['version']!r}")
    if info["sha256"] != INSTALL.BINARY_SHA256:
        raise ValueError(
            f"pinned extracted binary SHA-256 mismatch: {info['sha256']} != {INSTALL.BINARY_SHA256}"
        )
    provenance = {
        "binary": info,
        "release_url": INSTALL.URL,
        "release_archive_sha256": INSTALL.SHA256,
        "source_url": INSTALL.SOURCE_URL,
        "source_archive_sha256": INSTALL.SOURCE_SHA256,
    }
    if verify_network:
        provenance["remote_verification"] = INSTALL.verify_release_and_source()
    else:
        provenance["remote_verification"] = "NOT_RECHECKED: --verify-release not selected"
    return provenance


def free_port(used):
    for _ in range(1000):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        if port not in used:
            used.add(port)
            return port
    raise RuntimeError("no free loopback port")


class NatsProcess:
    """One NATS server with a bounded readiness wait and complete stderr capture."""

    def __init__(self, name, command, log_path):
        self.name = name
        self.command = [str(value) for value in command]
        self.log_path = Path(log_path)
        self.process = None
        self.lines = []
        self.condition = threading.Condition()
        self.reader = None

    def start(self):
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self.log_file = self.log_path.open("x")
        self.process = subprocess.Popen(
            self.command, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
            text=True, bufsize=1,
        )
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()
        return self

    def _read(self):
        assert self.process is not None and self.process.stderr is not None
        for line in self.process.stderr:
            with self.condition:
                self.lines.append(line.rstrip())
                self.condition.notify_all()
            self.log_file.write(line)
            self.log_file.flush()
        self.process.stderr.close()

    def wait_ready(self, timeout=30):
        deadline = time.monotonic() + timeout
        with self.condition:
            while True:
                if any("Listening for client connections on " in line for line in self.lines):
                    return
                if self.process.poll() is not None:
                    raise RuntimeError(f"{self.name} exited before readiness: " + " | ".join(self.lines[-8:]))
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError(f"{self.name} readiness timeout: " + " | ".join(self.lines[-8:]))
                self.condition.wait(min(0.1, remaining))

    def wait_for(self, marker, timeout=30):
        deadline = time.monotonic() + timeout
        with self.condition:
            while True:
                if any(marker in line for line in self.lines):
                    return
                if self.process.poll() is not None:
                    raise RuntimeError(f"{self.name} exited before {marker!r}: " + " | ".join(self.lines[-8:]))
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError(f"{self.name} never printed {marker!r}")
                self.condition.wait(min(0.1, remaining))

    def terminate(self, timeout=15):
        if self.process is None or self.process.poll() is not None:
            return None
        self.process.terminate()
        try:
            self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=10)
        if self.reader:
            self.reader.join(timeout=5)
        return self.process.returncode

    def kill(self, timeout=10):
        if self.process is None:
            return None
        if self.process.poll() is None:
            self.process.kill()
        self.process.wait(timeout=timeout)
        if self.reader:
            self.reader.join(timeout=5)
        return self.process.returncode

    def close(self):
        try:
            self.log_file.close()
        except (AttributeError, OSError):
            pass


def http_json(url, timeout=3):
    with urllib.request.urlopen(url, timeout=timeout) as response:
        return json.loads(response.read().decode())


def jsz(node, timeout=5):
    return http_json(f"http://127.0.0.1:{node['http']}/jsz?config=true", timeout)


def routez(node, timeout=5):
    return http_json(f"http://127.0.0.1:{node['http']}/routez", timeout)


def write_nats_config(path, node, nodes, cluster, store):
    lines = [
        f'listen: "127.0.0.1:{node["client"]}"',
        f'server_name: "{node["name"]}"',
        f'http: "127.0.0.1:{node["http"]}"',
        'authorization { user: "rovqet", password: "development" }',
    ]
    if cluster:
        routes = ", ".join(
            f'"nats://rovqet:development@127.0.0.1:{other["route"]}"'
            for other in nodes if other["name"] != node["name"]
        )
        lines += [
            "cluster {",
            '  name: "rovqet-d02"',
            f'  listen: "127.0.0.1:{node["route"]}"',
            '  authorization { user: "rovqet", password: "development" }',
            f"  routes: [{routes}]",
            "}",
        ]
    lines += [
        "jetstream {",
        f'  store_dir: "{store}"',
        "  max_memory_store: 67108864",
        "  max_file_store: 1073741824",
        "  sync_interval: always",
        "}",
        'write_deadline: "10s"',
    ]
    path.write_text("\n".join(lines) + "\n")
    return path.read_text()


def build_cluster(output, binary, replicas, verify_network=False):
    require_persistent(output, "D-02 output/store root")
    used = set()
    count = 1 if replicas == 1 else 3
    nodes = []
    for index in range(count):
        nodes.append({
            "name": f"d02-n{index + 1}",
            "client": free_port(used),
            "route": free_port(used),
            "http": free_port(used),
            "store": output / f"node{index + 1}" / "store",
        })
    processes = {}
    config_hashes = {}
    for node in nodes:
        node["store"].mkdir(parents=True, exist_ok=True)
        config_path = output / f"node{node['name'][-1]}" / "nats.conf"
        config_path.parent.mkdir(parents=True, exist_ok=True)
        config = write_nats_config(config_path, node, nodes, replicas == 3, node["store"])
        test = run_bounded([str(binary), "-t", "-c", str(config_path)], 15)
        if test["returncode"] != 0:
            raise RuntimeError(f"NATS config validation failed: {test['stderr']}")
        config_hashes[node["name"]] = {
            "path": str(config_path), "sha256": sha256_file(config_path),
            "text": config, "test": test,
        }
        processes[node["name"]] = NatsProcess(
            node["name"], [str(binary), "-c", str(config_path)],
            output / f"node{node['name'][-1]}" / "server.log",
        )
    try:
        for node in nodes:
            processes[node["name"]].start()
        for node in nodes:
            processes[node["name"]].wait_ready()
        if replicas == 3:
            deadline = time.monotonic() + 30
            while True:
                counts = []
                for node in nodes:
                    try:
                        counts.append(routez(node).get("num_routes", 0))
                    except Exception:
                        counts.append(0)
                if all(count >= 2 for count in counts):
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"NATS cluster routes did not converge: {counts}")
                time.sleep(0.1)
            # JetStream metadata election and peer-state convergence settle before the
            # workload clock starts. A route connection alone is not cluster readiness.
            deadline = time.monotonic() + 30
            while True:
                reports = []
                for node in nodes:
                    try:
                        reports.append(jsz(node).get("meta_cluster") or {})
                    except Exception:
                        reports.append({})
                leaders = {report.get("leader") for report in reports if report.get("leader")}
                leader_ok = False
                if len(leaders) == 1:
                    leader = next(iter(leaders))
                    for node, report in zip(nodes, reports):
                        if node["name"] == leader:
                            leader_replicas = report.get("replicas") or []
                            leader_ok = (
                                len(leader_replicas) == len(nodes) - 1
                                and all(peer.get("current") and not peer.get("offline") for peer in leader_replicas)
                                and report.get("pending", 0) == 0
                            )
                if leader_ok:
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"JetStream metadata peers did not converge: {reports}")
                time.sleep(0.1)
        effective = {}
        for node in nodes:
            deadline = time.monotonic() + 20
            while True:
                try:
                    data = jsz(node)
                    break
                except Exception:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.1)
            config = data.get("config", {})
            store_dir = config.get("store_dir")
            if not store_dir:
                raise RuntimeError(f"{node['name']} /jsz did not expose an effective store_dir")
            ok, fstype = mount_is_persistent(store_dir)
            if not ok:
                raise RuntimeError(f"effective JetStream store {store_dir} is on {fstype}, not persistent")
            effective[node["name"]] = {
                "node": node["name"],
                "config_sha256": config_hashes[node["name"]]["sha256"],
                "sync_always": bool(config.get("sync_always")),
                "sync_interval_ns": int(config.get("sync_interval", 0)),
                "effective_store_dir": store_dir,
                "store_fstype": fstype,
                "store_persistent": ok,
                "statvfs": Q0.filesystem_info(store_dir).get("statvfs"),
                "command": processes[node["name"]].command,
                "pid": processes[node["name"]].process.pid,
            }
        return {
            "nodes": nodes, "processes": processes, "configs": config_hashes,
            "effective": effective, "replicas": count,
            "output": output,
        }
    except Exception:
        for process in processes.values():
            try:
                process.kill()
            finally:
                process.close()
        raise


def stop_cluster(cluster, kill=False):
    records = []
    for node in cluster["nodes"]:
        process = cluster["processes"][node["name"]]
        code = process.kill() if kill else process.terminate()
        records.append({
            "node": node["name"],
            "pid": process.process.pid,
            "command": process.command,
            "signal": "SIGKILL" if kill else "SIGTERM",
            "returncode": code,
        })
    for node in cluster["nodes"]:
        cluster["processes"][node["name"]].close()
    return records


def restart_cluster(cluster, binary, kill=True):
    pre_store = [cluster["effective"][node["name"]]["effective_store_dir"] for node in cluster["nodes"]]
    pre_pids = [cluster["processes"][node["name"]].process.pid for node in cluster["nodes"]]
    pre_exits = []
    if kill:
        for node in cluster["nodes"]:
            process = cluster["processes"][node["name"]]
            code = process.kill()
            pre_exits.append({
                "node": node["name"], "pid": process.process.pid,
                "command": process.command, "signal": "SIGKILL",
                "returncode": code,
            })
    else:
        for node in cluster["nodes"]:
            process = cluster["processes"][node["name"]]
            code = process.terminate()
            pre_exits.append({
                "node": node["name"], "pid": process.process.pid,
                "command": process.command, "signal": "SIGTERM",
                "returncode": code,
            })
    # Reopen fresh process/log handles on the same configuration and store paths.
    for node in cluster["nodes"]:
        old = cluster["processes"][node["name"]]
        old.close()
        config_path = cluster["configs"][node["name"]]["path"]
        log_path = cluster["output"] / f"node{node['name'][-1]}" / f"server-restart-{int(time.time() * 1000)}.log"
        cluster["processes"][node["name"]] = NatsProcess(
            node["name"], [str(binary), "-c", config_path], log_path,
        )
    for node in cluster["nodes"]:
        cluster["processes"][node["name"]].start()
    for node in cluster["nodes"]:
        cluster["processes"][node["name"]].wait_ready()
    if cluster["replicas"] == 3:
        deadline = time.monotonic() + 30
        while True:
            counts = []
            for node in cluster["nodes"]:
                try:
                    counts.append(routez(node).get("num_routes", 0))
                except Exception:
                    counts.append(0)
            if all(count >= 2 for count in counts):
                break
            if time.monotonic() >= deadline:
                raise RuntimeError(f"NATS cluster routes did not recover: {counts}")
            time.sleep(0.1)
    post_pids = [cluster["processes"][node["name"]].process.pid for node in cluster["nodes"]]
    post_store = []
    post_sync = []
    for node in cluster["nodes"]:
        data = jsz(node)
        config = data.get("config", {})
        post_store.append(config.get("store_dir", ""))
        post_sync.append(bool(config.get("sync_always")))
    return {
        "signal": "SIGKILL" if kill else "SIGTERM",
        "same_store_dirs": pre_store == post_store and bool(pre_store),
        "pre_store_dirs": pre_store,
        "post_store_dirs": post_store,
        "pre_sync_always": [cluster["effective"][node["name"]]["sync_always"] for node in cluster["nodes"]],
        "post_sync_always": post_sync,
        "pre_pids": pre_pids,
        "post_pids": post_pids,
        "pre_exits": pre_exits,
    }


def wait_check(command, output, timeout=30, attempts=30):
    last = None
    for _ in range(attempts):
        last = run_bounded(command, timeout)
        if last["returncode"] == 0 and Path(output).is_file():
            return last
        time.sleep(0.5)
    detail = last.get("stderr") if isinstance(last, dict) else str(last)
    raise RuntimeError(f"d02-check did not produce evidence: {detail}")


def validate_named_resources(path, names):
    try:
        rows = [json.loads(line) for line in Path(path).read_text().splitlines() if line.strip()]
    except (OSError, ValueError) as error:
        return {"valid": False, "reason": f"resource JSONL invalid: {error}"}
    missing = []
    for name in names:
        live = any(
            isinstance(row.get(name), dict)
            and all(isinstance(row[name].get(key), (int, float)) and row[name][key] >= 0
                    for key in ("rss_bytes", "cpu_seconds", "fd_count"))
            for row in rows
        )
        if not live:
            missing.append(name)
    return {"valid": not missing, "missing": missing, "samples": len(rows)}


def run_check(binary, endpoint, output, lane, stream, consumer, timeout=30):
    command = [str(binary), "d02-check", "--endpoint", endpoint, "--output", str(output),
               "--lane", lane, "--stream", stream, "--consumer", consumer]
    return wait_check(command, output, timeout)


def derive_core_profile(shape, warmup, steady, drain):
    q0 = shape["q0"]
    warmup_messages = math.ceil(warmup * q0["rate"])
    measured_messages = math.ceil(steady * q0["rate"])
    profile = {
        "publishers": q0["publishers"],
        "subscribers": q0["subscribers"],
        "messages": measured_messages,
        "rate": q0["rate"],
        "payload_bytes": q0["payload_bytes"],
        "warmup_messages": warmup_messages,
        "drain_ms": drain,
        "check_order": q0.get("check_order", False),
        "broker_max_connections": 1024,
    }
    if q0.get("slow_subscribers", 0):
        profile["slow_subscribers"] = q0["slow_subscribers"]
        profile["slow_ms"] = q0.get("slow_ms", 20)
    if shape.get("q0_allow_pressure"):
        profile["q0_allow_pressure"] = True
    return profile


def run_core_side(shape, side, seed, output, warmup, steady, drain, args, manifest):
    profile = derive_core_profile(shape, warmup, steady, drain)
    backend = "nats" if side == "nats" else "rovqet"
    result = Q0.one_run(
        shape["rovqet_profile"], profile, seed, output,
        (args.nats_server if backend == "nats" else args.broker).resolve(),
        args.testkit.resolve(), args.sample_interval, args.timeout, backend,
    )
    nats_config = None
    if backend == "nats" and (output / "nats.conf").is_file():
        nats_config = {
            "sha256": sha256_file(output / "nats.conf"),
            "text": (output / "nats.conf").read_text(),
        }
    run = {
        "schema": SCHEMA,
        "shape": manifest["shape"],
        "side": side,
        "evidence_class": shape.get("evidence_class", "exploratory"),
        "backend": backend,
        "seed": seed,
        "status": result.get("status"),
        "run_json": str(output / "run.json"),
        "profile": profile,
        "server_version": result.get("server_version"),
        "server_binary_sha256": sha256_file(args.nats_server if backend == "nats" else args.broker),
        "nats_config": nats_config,
        "semantics": core_semantics(),
        "wall_seconds": result.get("wall_seconds"),
    }
    (output / "d02-side.json").write_text(json.dumps(run, indent=2) + "\n")
    return run


def core_semantics():
    return {
        "metric_delivery": "MATCHED only when both sides COMPLETE and every measured copy is received",
        "publication_ack": "NOT_COMPARABLE: NATS Core publish is local enqueue; Rovqet Q0 returns PUB_ACK",
        "consumer_ack": "NOT_COMPARABLE: no durable consumer in N1-N3",
        "replication_factor": "NOT_COMPARABLE: Core has no replicated stream; Rovqet Q0 has no RF",
        "durability": "NOT_COMPARABLE: no durable stream in N1-N3",
    }


def d01_args(args):
    return argparse.Namespace(
        broker=args.broker, generator=args.d01_generator,
        read_q1=args.read_q1, q1_cursor=args.q1_cursor,
        idle_generator=args.testkit, sample_interval=args.sample_interval,
        timeout=args.timeout, diag_journal=getattr(args, "diag_journal", None),
    )


def run_rovqet_durable(shape, seed, output, warmup, steady, drain, args):
    profiles = json.loads(D01_PROFILE_FILE.read_text())["profiles"]
    profile = json.loads(json.dumps(profiles[shape["rovqet_profile"]]))
    profile["topology"] = shape.get(
        "rovqet_topology",
        "single-broker" if shape["replicas"] == 1 else "three-broker",
    )
    if shape["replicas"] == 1:
        profile["q2"] = {"rate": 0}
        profile["q1"]["max_messages"] = shape["q1"]["max_messages"]
        profile["q1"]["max_bytes"] = shape["q1"]["max_bytes"]
    else:
        profile["q1"] = {"rate": 0}
        profile["q2"]["max_messages"] = shape["q2"]["max_messages"]
        profile["q2"]["max_bytes"] = shape["q2"]["max_bytes"]
    profile["description"] = shape["description"]
    profile["warmup_secs"] = warmup
    profile["steady_secs"] = steady
    result = D01.run_one(shape["name"], profile, seed, output, d01_args(args),
                         warmup, steady, drain)
    run = {
        "schema": SCHEMA,
        "shape": shape["name"],
        "side": "rovqet",
        "backend": "rovqet-sdk",
        "seed": seed,
        "status": result.get("status"),
        "run_json": str(output / "run.json"),
        "profile": profile,
        "server_binary_sha256": sha256_file(args.broker),
        "d01_generator_sha256": sha256_file(args.d01_generator),
        "testkit_sha256": sha256_file(args.testkit),
        "profile_sha256": hashlib.sha256(json.dumps(profile, sort_keys=True).encode()).hexdigest(),
        "semantics": rovqet_semantics(shape),
        "wall_seconds": None,
    }
    (output / "d02-side.json").write_text(json.dumps(run, indent=2) + "\n")
    return run


def rovqet_semantics(shape):
    lane = "q1" if shape["replicas"] == 1 else "q2"
    ack = "COMMITTED_LOCAL" if lane == "q1" else "COMMITTED_QUORUM"
    return {
        "metric_delivery": "MATCHED only when the durable consumer receives every measured copy",
        "publication_ack": f"{ack} (Rovqet durable commit)",
        "consumer_ack": "CONSUMER_ACK_COMMITTED after the documented durable barrier",
        "replication_factor": "1" if lane == "q1" else "3",
        "durability": "Rovqet documented local/quorum barrier",
    }


def read_json(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return {}


def pair_summary(shape, rovqet_run, nats_run):
    """Keep metric-level delivery evidence separate from ACK/durability labels."""
    if shape["kind"] == "core":
        left = read_json(Path(rovqet_run["run_json"]).parent / "run.json")
        right = read_json(Path(nats_run["run_json"]).parent / "run.json")
        lo = left.get("generator_result", {}).get("oracle", {})
        ro = right.get("generator_result", {}).get("oracle", {})
        left_complete = (
            rovqet_run.get("status") == "COMPLETE"
            and lo.get("missing_admitted", 1) == 0
            and lo.get("duplicates", 1) == 0
            and lo.get("corrupt", 1) == 0
            and lo.get("unique_delivered") == lo.get("expected_fanout_deliveries")
        )
        right_complete = (
            nats_run.get("status") == "COMPLETE"
            and ro.get("unconfirmed_unreceived", 0) == 0
            and ro.get("duplicates", 0) == 0
            and ro.get("corrupt", 0) == 0
            and ro.get("unique_delivered") == ro.get("unconfirmed_expected_fanout")
        )
        delivery = "MATCHED" if left_complete and right_complete else "NOT_COMPARABLE"
        return {
            "profile": shape["name"],
            "metric_delivery": delivery,
            "publication_ack": "NOT_COMPARABLE",
            "consumer_ack": "NOT_COMPARABLE",
            "replication_factor": "NOT_COMPARABLE",
            "durability": "NOT_COMPARABLE",
            "reasons": [
                "Core application delivery compared by actual received identities, not client enqueue",
                "Rovqet Q0 PUB_ACK and NATS Core local enqueue are different publication boundaries",
            ],
        }
    left = read_json(Path(rovqet_run["run_json"]).parent / "summary.json")
    right = read_json(Path(nats_run["run_json"]).parent / "summary.json")
    if shape.get("jetstream_lanes"):
        labels = [right.get("comparability"), right.get("second_comparability")]
        right_ok = all(label and label.get("metric_delivery") == "MATCHED" for label in labels)
        lane_names = [lane["lane"] for lane in shape["jetstream_lanes"]]
        left_ok = rovqet_run.get("status") == "COMPLETE"
        for lane in lane_names:
            values = left.get("lanes", {}).get(lane, {})
            if (values.get("missing_measured_deliveries", 1) != 0
                    or values.get("duplicate_deliveries", 1) != 0
                    or values.get("corrupt_deliveries", 1) != 0):
                left_ok = False
        q0_left = left.get("lanes", {}).get("q0", {})
        q0_right = right.get("lanes", {}).get("q0", {})
        q0_ok = (
            shape.get("q0", {}).get("rate", 0) == 0
            or (q0_left.get("missing_measured_deliveries", 1) == 0
                and q0_right.get("missing_measured_deliveries", 1) == 0)
        )
        delivery = "MATCHED" if left_ok and right_ok and q0_ok else "NOT_COMPARABLE"
        reasons = []
        for label in labels:
            reasons.extend((label or {}).get("reasons") or [])
        if not q0_ok:
            reasons.append("mixed Core Q0 delivery is incomplete")
        def combine(key):
            values = [(label or {}).get(key, "NOT_COMPARABLE") for label in labels]
            if all(value == "MATCHED" for value in values):
                return "MATCHED"
            if all(value == "PARTIAL" for value in values):
                return "PARTIAL"
            return "NOT_COMPARABLE"
        return {
            "profile": shape["name"],
            "metric_delivery": delivery,
            "publication_ack": combine("publication_ack"),
            "consumer_ack": combine("consumer_ack"),
            "replication_factor": combine("replication_factor"),
            "durability": combine("durability"),
            "reasons": reasons,
        }
    lane = "q1" if shape["replicas"] == 1 else "q2"
    left_lane = left.get("lanes", {}).get(lane, {})
    right_labels = right.get("comparability") or {}
    left_delivery = (
        rovqet_run.get("status") == "COMPLETE"
        and left_lane.get("missing_measured_deliveries", 1) == 0
        and left_lane.get("duplicate_deliveries", 1) == 0
        and left_lane.get("corrupt_deliveries", 1) == 0
    )
    right_delivery = nats_run.get("status") == "COMPLETE" and right_labels.get("metric_delivery") == "MATCHED"
    delivery = "MATCHED" if left_delivery and right_delivery else "NOT_COMPARABLE"
    reasons = list(right_labels.get("reasons") or [])
    return {
        "profile": shape["name"],
        "metric_delivery": delivery,
        "publication_ack": right_labels.get("publication_ack", "NOT_COMPARABLE"),
        "consumer_ack": right_labels.get("consumer_ack", "NOT_COMPARABLE"),
        "replication_factor": right_labels.get("replication_factor", "NOT_COMPARABLE"),
        "durability": right_labels.get("durability", "NOT_COMPARABLE"),
        "reasons": reasons,
    }

def json_shape(shape, name):
    data = json.loads(json.dumps(shape))
    data["name"] = name
    return data


def shape_lanes(shape):
    if shape.get("jetstream_lanes"):
        return shape["jetstream_lanes"]
    if shape["kind"] == "jetstream":
        lane = "q1" if shape["replicas"] == 1 else "q2"
        return [{"lane": lane, "replicas": shape["replicas"], "durable": shape[lane]}]
    raise ValueError(f"shape {shape.get('name')} has no JetStream lanes")


def lane_names(shape, lane):
    prefix = f"d02-{shape['name'].lower()}"
    return {
        "stream": f"{prefix}-{lane['lane']}",
        "consumer": f"{prefix}-consumer-{lane['lane']}",
        "subject_base": f"d02.{shape['name'].lower()}",
    }


def add_lane_flags(command, lane, prefix=""):
    durable = lane["durable"]
    command += [
        f"--{prefix}durable-topic", str(durable.get("topic", "durable")),
        f"--{prefix}durable-publishers", str(durable.get("publishers", 1)),
        f"--{prefix}durable-rate", str(durable["rate"]),
        f"--{prefix}durable-payload-bytes", str(durable.get("payload_bytes", 256)),
        f"--{prefix}durable-group-id", str(durable.get("group_id", 9001)),
    ]
    return command


def run_jetstream_side(shape, side, seed, output, warmup, steady, drain, args, manifest):
    output.mkdir(parents=True, exist_ok=False)
    cluster_dir = output / "nats"
    cluster_dir.mkdir()
    nats = None
    sampler = None
    lanes = shape_lanes(shape)
    lane_names_map = {lane["lane"]: lane_names(shape, lane) for lane in lanes}
    try:
        cluster_nodes = int(shape.get("cluster_nodes", max(lane["replicas"] for lane in lanes)))
        nats = build_cluster(cluster_dir, args.nats_server, cluster_nodes,
                             args.verify_release)
        endpoint = f"127.0.0.1:{nats['nodes'][0]['client']}"
        generator_dir = output / "generator"
        generator_dir.mkdir()
        command = [
            str(args.d02_generator), "d02-load",
            "--endpoint", endpoint,
            "--output", str(generator_dir),
            "--seed", str(seed),
            "--warmup-secs", str(warmup),
            "--steady-secs", str(steady),
            "--drain-ms", str(drain),
            "--max-inflight", str(shape.get("max_inflight", 2048)),
            "--backend", "nats-jetstream",
            "--lane", lanes[0]["lane"],
            "--replicas", str(lanes[0]["replicas"]),
            "--evidence-class", shape.get("evidence_class", "exploratory"),
            "--subject-base", lane_names_map[lanes[0]["lane"]]["subject_base"],
            "--stream-base", f"d02-{shape['name'].lower()}",
            "--consumer-base", f"d02-{shape['name'].lower()}-consumer",
        ]
        add_lane_flags(command, lanes[0])
        if len(lanes) > 1:
            second = lanes[1]
            names = lane_names_map[second["lane"]]
            command += [
                "--second-lane", second["lane"],
                "--second-replicas", str(second["replicas"]),
                "--second-subject-base", names["subject_base"],
                "--second-stream-base", f"d02-{shape['name'].lower()}",
                "--second-consumer-base", f"d02-{shape['name'].lower()}-consumer",
            ]
            add_lane_flags(command, second, "second-")
        q0 = shape.get("q0", {})
        if q0.get("rate", 0) > 0:
            command += [
                "--q0-topic", str(q0.get("topic", "demo")),
                "--q0-publishers", str(q0["publishers"]),
                "--q0-subscribers", str(q0["subscribers"]),
                "--q0-rate", str(q0["rate"]),
                "--q0-payload-bytes", str(q0["payload_bytes"]),
            ]

        sampler = Q0.ResourceSampler(output / "resources.jsonl", args.sample_interval)
        for node in nats["nodes"]:
            sampler.set_process("broker" if node["name"] == nats["nodes"][0]["name"]
                                else f"voter-{node['name'][-1]}",
                                nats["processes"][node["name"]].process.pid)
        sampler.start()
        gen_stdout = (output / "generator.stdout").open("x")
        gen_stderr = (output / "generator.stderr").open("x")
        process = subprocess.Popen(
            command, stdout=gen_stdout, stderr=gen_stderr, text=True,
            env=dict(os.environ),
        )
        sampler.set_process("generator", process.pid)
        timed_out = False
        try:
            process.wait(timeout=args.timeout)
        except subprocess.TimeoutExpired:
            timed_out = True
            process.kill()
            process.wait(timeout=10)
        gen_stdout.close()
        gen_stderr.close()
        generator = {
            "command": [str(value) for value in command],
            "returncode": process.returncode,
            "stdout": (output / "generator.stdout").read_text(),
            "stderr": (output / "generator.stderr").read_text(),
            "timed_out": timed_out,
        }
        if generator["returncode"] != 0:
            raise RuntimeError(f"d02-load failed: {generator['stderr'][-2000:]}")
        checks = {}
        for lane in lanes:
            names = lane_names_map[lane["lane"]]
            pre_path = output / f"pre_restart_{lane['lane']}.json"
            run_check(args.d02_generator, endpoint, pre_path, lane["lane"],
                      names["stream"], names["consumer"], args.timeout)
            checks[lane["lane"]] = {"pre": pre_path}
        restart = restart_cluster(nats, args.nats_server, kill=True)
        for node in nats["nodes"]:
            sampler.set_process("broker" if node["name"] == nats["nodes"][0]["name"]
                                else f"voter-{node['name'][-1]}",
                                nats["processes"][node["name"]].process.pid)
        for lane in lanes:
            names = lane_names_map[lane["lane"]]
            post_path = output / f"post_restart_{lane['lane']}.json"
            run_check(args.d02_generator, endpoint, post_path, lane["lane"],
                      names["stream"], names["consumer"], args.timeout)
            checks[lane["lane"]]["post"] = post_path
        sampler.stop()
        sampler = None
        expected_processes = ["broker"] + [
            f"voter-{node['name'][-1]}" for node in nats["nodes"][1:]
        ] + ["generator"]
        resource_evidence = validate_named_resources(
            output / "resources.jsonl", expected_processes
        )
        if not resource_evidence["valid"]:
            raise RuntimeError(
                f"missing live resource samples: {resource_evidence.get('missing')}"
            )
        resources = Q0.summarize_resources(output / "resources.jsonl")
        exit_pre = restart.get("pre_exits", [])
        evidence = {
            "schema": "rovqet-d02-evidence-v1",
            "primary_pre_restart": json.loads(checks[lanes[0]["lane"]]["pre"].read_text()),
            "primary_post_restart": json.loads(checks[lanes[0]["lane"]]["post"].read_text()),
            "restart": restart,
            "provenance": {
                "schema": "rovqet-d02-provenance-v1",
                "server_version": manifest["provenance"]["binary"]["version"],
                "server_sha256": manifest["provenance"]["binary"]["sha256"],
                "release_archive_url": manifest["provenance"]["release_url"],
                "release_archive_sha256": manifest["provenance"]["release_archive_sha256"],
                "source_archive_url": manifest["provenance"]["source_url"],
                "source_archive_sha256": manifest["provenance"]["source_archive_sha256"],
                "config_sha256": hashlib.sha256(
                    json.dumps({name: info["sha256"] for name, info in nats["configs"].items()},
                               sort_keys=True).encode()
                ).hexdigest(),
                "nodes": list(nats["effective"].values()),
            },
        }
        if len(lanes) > 1:
            second = lanes[1]["lane"]
            evidence["second_pre_restart"] = json.loads(checks[second]["pre"].read_text())
            evidence["second_post_restart"] = json.loads(checks[second]["post"].read_text())
        (output / "evidence.json").write_text(json.dumps(evidence, indent=2) + "\n")
        replay = run_bounded([str(args.d02_generator), "d02-replay", "--run", str(output)],
                             args.timeout)
        summary = json.loads((output / "summary.json").read_text()) if (output / "summary.json").is_file() else {}
        status = "COMPLETE" if generator["returncode"] == 0 and replay["returncode"] == 0 and summary.get("valid") is True and resource_evidence["valid"] else "INVALID"
        stop_exits = stop_cluster(nats, kill=False)
        run = {
            "schema": SCHEMA,
            "shape": shape["name"],
            "side": "nats",
            "backend": "nats-jetstream",
            "seed": seed,
            "status": status,
            "run_json": str(output / "run.json"),
            "generator": generator,
            "replay": replay,
            "summary": summary,
            "restart": restart,
            "process_exits": {"pre_restart": exit_pre, "final_stop": stop_exits},
            "resources": resources,
            "resource_evidence": resource_evidence,
            "provenance": evidence["provenance"],
            "generator_sha256": sha256_file(args.d02_generator),
            "generator_config_sha256": sha256_file(generator_dir / "run.json"),
            "server_version": manifest["provenance"]["binary"]["version"],
            "server_binary_sha256": manifest["provenance"]["binary"]["sha256"],
            "semantics": {
                "primary": summary.get("comparability"),
                "second": summary.get("second_comparability"),
            },
            "checks": {lane: {kind: str(path) for kind, path in values.items()}
                       for lane, values in checks.items()},
        }
    except Exception as error:
        run = {
            "schema": SCHEMA, "shape": shape["name"], "side": "nats",
            "backend": "nats-jetstream", "seed": seed, "status": "INVALID",
            "error": f"{type(error).__name__}: {error}",
            "provenance": manifest["provenance"],
        }
    finally:
        if sampler is not None:
            try:
                sampler.stop()
            except Exception as stop_error:
                run["sampler_error"] = str(stop_error)
                run["status"] = "INVALID"
        if nats is not None:
            run["close_exits"] = stop_cluster(nats, kill=False)
    (output / "d02-side.json").write_text(json.dumps(run, indent=2) + "\n")
    return run

def run_rovqet_mixed(shape, seed, output, warmup, steady, drain, args):
    profiles = json.loads(D01_PROFILE_FILE.read_text())["profiles"]
    profile = json.loads(json.dumps(profiles[shape["rovqet_profile"]]))
    has_q2 = shape.get("q2", {}).get("rate", 0) > 0
    profile.update({
        "topology": "three-broker" if has_q2 or shape.get("replicas") == 3 else "single-broker",
        "description": shape["description"],
        "q0": {key: shape["q0"][key] for key in
               ("publishers", "subscribers", "rate", "payload_bytes")},
        "q1": {key: shape["q1"][key] for key in
               ("publishers", "rate", "payload_bytes", "topic", "tenant_id", "topic_id",
                "partition_id", "incarnation", "ownership_epoch", "producer_base",
                "producer_epoch", "group_id", "max_messages", "max_bytes")},
        "q2": ({key: shape["q2"][key] for key in (
            "publishers", "rate", "payload_bytes", "topic", "tenant_id", "topic_id",
            "partition_id", "incarnation", "ownership_epoch", "producer_base",
            "producer_epoch", "group_id", "max_messages", "max_bytes")}
            if has_q2 else {"rate": 0}),
        "warmup_secs": warmup,
        "steady_secs": steady,
    })
    result = D01.run_one(shape["name"], profile, seed, output, d01_args(args),
                         warmup, steady, drain)
    run = {
        "schema": SCHEMA, "shape": shape["name"], "side": "rovqet",
        "backend": "rovqet-sdk", "seed": seed, "status": result.get("status"),
        "run_json": str(output / "run.json"), "profile": profile,
        "server_binary_sha256": sha256_file(args.broker),
        "d01_generator_sha256": sha256_file(args.d01_generator),
        "testkit_sha256": sha256_file(args.testkit),
        "profile_sha256": hashlib.sha256(json.dumps(profile, sort_keys=True).encode()).hexdigest(),
        "semantics": "Mixed Core Q0 plus Q1/Q2; see D01 summary for lane-specific outcomes.",
    }
    (output / "d02-side.json").write_text(json.dumps(run, indent=2) + "\n")
    return run


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shapes", default="N1")
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--warmup-secs", type=float)
    parser.add_argument("--steady-secs", type=float)
    parser.add_argument("--drain-ms", type=int)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--nats-server", type=Path, default=Path("/tmp/rovqet-nats-server-2.11.10"))
    parser.add_argument("--broker", type=Path, default=ROOT / "target/release/rovqet")
    parser.add_argument("--testkit", type=Path, default=ROOT / "target/release/rovqet-testkit")
    parser.add_argument("--d01-generator", type=Path, default=ROOT / "target/release/d01")
    parser.add_argument("--d02-generator", type=Path, default=ROOT / "target/release/d02")
    parser.add_argument("--read-q1", type=Path, default=ROOT / "target/release/examples/read_q1")
    parser.add_argument("--q1-cursor", type=Path, default=ROOT / "target/release/examples/q1_cursor")
    parser.add_argument("--sample-interval", type=float, default=0.1)
    parser.add_argument("--timeout", type=float, default=120)
    parser.add_argument("--verify-release", action="store_true")
    parser.add_argument("--diag-journal", type=Path,
                        help="opt-in Rovqet broker/generator diagnostic prefix; default off")
    return parser.parse_args()


def main():
    args = parse_args()
    document = json.loads(PROFILE_FILE.read_text())
    shapes = document["shapes"]
    chosen = args.shapes.split(",")
    if any(name not in shapes for name in chosen):
        raise SystemExit("unknown D-02 shape")
    if args.repetitions < 1 or not 0.01 <= args.sample_interval <= 5 or not 0 < args.timeout <= 600:
        raise SystemExit("invalid repetitions, sample interval or timeout")
    if args.output.exists():
        raise SystemExit("output directory must be new; existing evidence is never overwritten")
    require_persistent(args.output.parent, "D-02 output parent")
    args.output.mkdir(parents=True)
    provenance = verify_pinned(args.nats_server, args.verify_release)
    manifests = {
        "schema": SCHEMA,
        **Q0.git_info(),
        "environment": Q0.environment(),
        "profile_file": str(PROFILE_FILE.resolve()),
        "profile_sha256": sha256_file(PROFILE_FILE),
        "toolchain": {
            "rustc": run_bounded(["rustc", "-Vv"], 10),
            "cargo": run_bounded(["cargo", "-V"], 10),
        },
        "provenance": provenance,
        "runs": [],
        "pairs": [],
        "main_shapes": document.get("main_shapes", []),
        "notes": [
            "Predeclared D-02 revision 2 matrix; the selected shape set determines main vs historical smoke",
            "Core publication is PublishedUnconfirmed; JetStream PubAck is Stored, not a Rovqet durable commit",
            "Consumer double-ACK is server-confirmed, not per-ACK fsync proof",
            "Post-SIGKILL restart on the same store is a bounded progress observation",
        ],
    }
    warmup = args.warmup_secs if args.warmup_secs is not None else document["warmup_secs"]
    steady = args.steady_secs if args.steady_secs is not None else document["steady_secs"]
    drain = args.drain_ms if args.drain_ms is not None else document["drain_ms"]
    for name in chosen:
        shape = json_shape(shapes[name], name)
        shape_warmup = args.warmup_secs if args.warmup_secs is not None else shape.get("warmup_secs", warmup)
        shape_steady = args.steady_secs if args.steady_secs is not None else shape.get("steady_secs", steady)
        shape_drain = args.drain_ms if args.drain_ms is not None else shape.get("drain_ms", drain)
        manifest = {"shape": name, "provenance": provenance, "runs": [], "pairs": []}
        for repeat in range(args.repetitions):
            seed = args.seed + repeat
            order = ("rovqet", "nats") if repeat % 2 == 0 else ("nats", "rovqet")
            pair_runs = {}
            for side in order:
                run_dir = args.output / f"{name}-r{repeat + 1}-{side}"
                started = time.monotonic()
                if shape["kind"] == "core":
                    run = run_core_side(shape, side, seed, run_dir, shape_warmup,
                                        shape_steady, shape_drain, args, manifest)
                elif shape["kind"] == "jetstream":
                    if side == "rovqet":
                        run = run_rovqet_durable(shape, seed, run_dir, shape_warmup,
                                                 shape_steady, shape_drain, args)
                    else:
                        run = run_jetstream_side(shape, side, seed, run_dir, shape_warmup,
                                                 shape_steady, shape_drain, args, manifest)
                else:
                    if side == "rovqet":
                        run = run_rovqet_mixed(shape, seed, run_dir, shape_warmup,
                                               shape_steady, shape_drain, args)
                    else:
                        run = run_jetstream_side(shape, side, seed, run_dir, shape_warmup,
                                                 shape_steady, shape_drain, args, manifest)
                run["wall_seconds"] = time.monotonic() - started
                run["started_utc"] = utc_now()
                manifests["runs"].append(run)
                manifest["runs"].append(run)
                pair_runs[side] = run
                print(f"{name} r{repeat + 1} {side}: {run['status']}", flush=True)
                (args.output / "manifest.json").write_text(json.dumps(manifests, indent=2) + "\n")
            if "rovqet" in pair_runs and "nats" in pair_runs:
                try:
                    pair = pair_summary(shape, pair_runs["rovqet"], pair_runs["nats"])
                except Exception as error:
                    pair = {"profile": name, "metric_delivery": "NOT_COMPARABLE",
                            "error": f"{type(error).__name__}: {error}"}
                pair.update({"repetition": repeat + 1, "seed": seed})
                manifests["pairs"].append(pair)
                manifest["pairs"] = manifests["pairs"]
                (args.output / "manifest.json").write_text(json.dumps(manifests, indent=2) + "\n")
    return 1 if any(run["status"] not in ("COMPLETE", "NOT_RUN") for run in manifests["runs"]) else 0


if __name__ == "__main__":
    sys.exit(main())
