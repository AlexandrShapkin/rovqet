#!/usr/bin/env python3
"""Run the M0.1c matched Rovqet, NATS Core and Mosquitto pilots.

This runner freezes a predeclared campaign passport before comparative runs,
uses real authenticated loopback broker sessions and independent generators /
receivers, preserves every attempt, and writes append-only raw JSONL journals
with independent Python and Rust recomputation. It is exploratory pilot
evidence, not H1/PERF/VAL-01 or an ADR winner.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import platform
import re
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
ROOT = SCRIPT_DIR.parent
sys.path.insert(0, str(SCRIPT_DIR))
import install_nats  # noqa: E402
import m0_common_workload as m0  # noqa: E402
import m0c_oracle  # noqa: E402
import run_q0 as Q0  # noqa: E402

NATS_VERSION = "nats-server: v2.11.10"
NATS_BINARY_SHA256 = install_nats.BINARY_SHA256
MOSQUITTO_IMAGE = "eclipse-mosquitto:2.0.22"
MOSQUITTO_IMAGE_DIGEST = (
    "sha256:212f89e1eaeb2c322d6441b64396e3346026674db8fa9c27beac293405c32b3c"
)
MOSQUITTO_BINARY_SHA256 = (
    "931407f3e2a6d23eb82569a80a17ff9e0a58758b77cd00ec02a44c45e407e5d5"
)
GO_CLIENT_PIN = "github.com/eclipse/paho.mqtt.golang v1.5.1"
BACKENDS = ("rovqet", "nats", "mqtt")
CONFIG_FIELDS = (
    "seed",
    "messages",
    "recipients",
    "payload_bytes",
    "rate",
    "first_t0_ns",
    "publishers",
    "max_generator_lateness_ns",
    "max_delivery_latency_ns",
)


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read_optional(path: str) -> str:
    try:
        return Path(path).read_text(encoding="utf-8", errors="replace").strip()
    except OSError:
        return "UNAVAILABLE"


def git_state() -> dict[str, Any]:
    def git(*args: str) -> str:
        run = subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True)
        return run.stdout.strip() if run.returncode == 0 else "UNAVAILABLE"

    return {
        "head": git("rev-parse", "HEAD"),
        "tracked_working_tree_clean": not bool(
            git("status", "--porcelain", "--untracked-files=no")
        ),
        "status_tracked": git("status", "--porcelain", "--untracked-files=no"),
    }


def rig_environment() -> dict[str, Any]:
    base = Q0.environment()
    nics = {}
    net_dir = Path("/sys/class/net")
    if net_dir.is_dir():
        for nic in sorted(net_dir.iterdir()):
            name = nic.name
            nics[name] = {
                "address": read_optional(str(nic / "address")),
                "operstate": read_optional(str(nic / "operstate")),
                "mtu": read_optional(str(nic / "mtu")),
                "speed": read_optional(str(nic / "speed")),
                "duplex": read_optional(str(nic / "duplex")),
            }
    affinity = "UNAVAILABLE"
    try:
        affinity = sorted(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        pass
    return {
        **base,
        "hostname": platform.node(),
        "boot_id": read_optional("/proc/sys/kernel/random/boot_id"),
        "clocksource": read_optional(
            "/sys/devices/system/clocksource/clocksource0/current_clocksource"
        ),
        "clock_resolution": read_optional(
            "/sys/devices/system/clocksource/clocksource0/available_clocksource"
        ),
        "cpu_affinity_allowed": affinity,
        "cpu_governor_cpu0": read_optional(
            "/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"
        ),
        "numa_online": read_optional("/sys/devices/system/node/online"),
        "cgroup_cpuset_effective": read_optional("/sys/fs/cgroup/cpuset.cpus.effective"),
        "cgroup_cpu_max": read_optional("/sys/fs/cgroup/cpu.max"),
        "nics": nics,
        "filesystem_root": Q0.filesystem_info(ROOT),
        "telemetry_scope": (
            "single-host loopback accessible rig; shared host namespaces and Docker "
            "host networking; not a separate-generator H1 lab and not production"
        ),
    }


def load_profiles(path: Path) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if data.get("schema_version") != 1 or data.get("campaign") != "m0.1c-matched-pilots":
        raise ValueError("unexpected profile file schema/campaign")
    profiles = data.get("profiles")
    if not isinstance(profiles, dict) or not profiles:
        raise ValueError("profile file has no profiles")
    for name, profile in profiles.items():
        required = {
            "family",
            "publishers",
            "recipients",
            "idle_connections",
            "messages",
            "rate",
            "payload_bytes",
            "drain_ms",
        }
        if set(profile) != required:
            raise ValueError(f"profile {name} fields mismatch")
        if profile["idle_connections"] < 0 or profile["drain_ms"] < 0:
            raise ValueError(f"invalid profile {name}")
        total = profile["publishers"] + profile["recipients"] + profile["idle_connections"]
        if total > 20_000:
            raise ValueError(f"profile {name} total sessions exceeds bound")
    return data


def validate_passport(passport_path: Path, profiles_path: Path, profiles: dict[str, Any]) -> dict[str, Any]:
    passport = json.loads(passport_path.read_text(encoding="utf-8"))
    if passport.get("schema") != "m0c-campaign-passport-v1":
        raise ValueError("unexpected passport schema")
    if passport.get("campaign") != "m0.1c-matched-pilots":
        raise ValueError("unexpected passport campaign")
    if passport.get("state") != "FROZEN_BEFORE_COMPARATIVE_MEASUREMENTS":
        raise ValueError("passport is not frozen")
    if passport.get("profiles_file") != "benchmarks/m0c-profiles.json":
        raise ValueError("unexpected profiles path in passport")
    if passport.get("profiles_sha256") != sha256_file(profiles_path):
        raise ValueError("profiles file checksum differs from frozen passport")
    pins = passport.get("pins", {})
    expected_pins = {
        "nats_server_version": NATS_VERSION,
        "nats_binary_sha256": NATS_BINARY_SHA256,
        "nats_release_sha256": install_nats.SHA256,
        "nats_source_archive_sha256": install_nats.SOURCE_SHA256,
        "mosquitto_image": MOSQUITTO_IMAGE,
        "mosquitto_image_digest": MOSQUITTO_IMAGE_DIGEST,
        "mosquitto_binary_sha256": MOSQUITTO_BINARY_SHA256,
        "mqtt_client": GO_CLIENT_PIN,
        "nats_client": "async-nats = \"=0.39.0\"",
        "rovqet_sdk": "workspace rovqet-sdk at tracked HEAD",
    }
    for key, value in expected_pins.items():
        if pins.get(key) != value:
            raise ValueError(f"passport pin mismatch {key}: {pins.get(key)!r} != {value!r}")
    expected_profiles = list(profiles["profiles"].keys())
    if passport.get("profile_order") != expected_profiles:
        raise ValueError("passport profile order differs from profile file")
    seeds = passport.get("seeds")
    if not isinstance(seeds, list) or not seeds or len(set(seeds)) != len(seeds):
        raise ValueError("invalid passport seeds")
    run_plan = passport.get("run_plan")
    if not isinstance(run_plan, list):
        raise ValueError("passport missing run_plan")
    expected_combos = {
        (profile, backend, seed)
        for profile in expected_profiles
        for backend in BACKENDS
        for seed in seeds
    }
    actual_combos = {
        (item.get("profile"), item.get("backend"), item.get("seed")) for item in run_plan
    }
    if actual_combos != expected_combos or len(run_plan) != len(expected_combos):
        raise ValueError("passport run_plan does not cover every profile/backend/seed exactly once")
    return passport


def verify_runtime_pins(args: argparse.Namespace) -> dict[str, Any]:
    nats = Path(args.nats_server)
    info: dict[str, Any] = {}
    if not nats.is_file():
        raise RuntimeError(f"pinned NATS binary missing: {nats}")
    digest = sha256_file(nats)
    if digest != NATS_BINARY_SHA256:
        raise RuntimeError(f"NATS binary checksum {digest} != pinned {NATS_BINARY_SHA256}")
    version = subprocess.run(
        [str(nats), "--version"], capture_output=True, text=True, timeout=10
    )
    if version.returncode != 0 or version.stdout.strip() != NATS_VERSION:
        raise RuntimeError(f"NATS version mismatch: {version.stdout!r} {version.stderr!r}")
    info["nats"] = {
        "path": str(nats),
        "version": version.stdout.strip(),
        "binary_sha256": digest,
        "release_url": install_nats.URL,
        "release_archive_sha256": install_nats.SHA256,
        "source_url": install_nats.SOURCE_URL,
        "source_archive_sha256": install_nats.SOURCE_SHA256,
    }
    inspect = subprocess.run(
        ["docker", "image", "inspect", MOSQUITTO_IMAGE, "--format", "{{json .RepoDigests}}"],
        capture_output=True, text=True, timeout=20,
    )
    if inspect.returncode != 0:
        raise RuntimeError(f"pinned Mosquitto image unavailable: {inspect.stderr}")
    digests = json.loads(inspect.stdout)
    pinned_digest = MOSQUITTO_IMAGE_DIGEST
    if not any(digest.endswith("@" + pinned_digest) or digest == pinned_digest for digest in digests):
        raise RuntimeError(f"Mosquitto image digests {digests} lack {pinned_digest}")
    binary_sha = subprocess.run(
        ["docker", "run", "--rm", "--entrypoint", "sha256sum", MOSQUITTO_IMAGE,
         "/usr/sbin/mosquitto"],
        capture_output=True, text=True, timeout=30,
    )
    if binary_sha.returncode != 0 or binary_sha.stdout.split()[0] != MOSQUITTO_BINARY_SHA256:
        raise RuntimeError(f"Mosquitto binary checksum mismatch: {binary_sha.stdout!r}")
    info["mosquitto"] = {
        "image": MOSQUITTO_IMAGE,
        "repo_digests": digests,
        "binary_sha256": MOSQUITTO_BINARY_SHA256,
        "version": "mosquitto version 2.0.22",
    }
    go_mod = (ROOT / "benchmarks/m0c/mqtt/go.mod").read_text(encoding="utf-8")
    if GO_CLIENT_PIN not in go_mod:
        raise RuntimeError("Go MQTT client pin mismatch in go.mod")
    info["mqtt_client"] = {
        "module": GO_CLIENT_PIN,
        "go_mod_sha256": sha256_file(ROOT / "benchmarks/m0c/mqtt/go.mod"),
        "go_sum_sha256": sha256_file(ROOT / "benchmarks/m0c/mqtt/go.sum"),
        "main_go_sha256": sha256_file(ROOT / "benchmarks/m0c/mqtt/main.go"),
    }
    return info


def build_binaries(args: argparse.Namespace) -> list[dict[str, Any]]:
    commands: list[dict[str, Any]] = []
    if args.skip_build:
        commands.append({"skipped": True, "reason": "--skip-build"})
    else:
        cargo_cmd = [
            "cargo", "build", "--release", "--locked",
            "-p", "rovqet-server", "-p", "rovqet-testkit",
        ]
        run = subprocess.run(cargo_cmd, cwd=ROOT, capture_output=True, text=True, timeout=600)
        commands.append({
            "argv": cargo_cmd, "shell": shlex.join(cargo_cmd),
            "returncode": run.returncode,
            "stdout_tail": run.stdout[-2000:], "stderr_tail": run.stderr[-2000:],
        })
        if run.returncode != 0:
            raise RuntimeError(f"cargo build failed: {run.stderr[-2000:]}")
        go_cmd = [
            "go", "build", "-C", "benchmarks/m0c/mqtt", "-mod=readonly",
            "-o", "../../../target/m0c-mqtt-client", ".",
        ]
        run = subprocess.run(go_cmd, cwd=ROOT, capture_output=True, text=True, timeout=300)
        commands.append({
            "argv": go_cmd, "shell": shlex.join(go_cmd),
            "returncode": run.returncode,
            "stdout_tail": run.stdout[-2000:], "stderr_tail": run.stderr[-2000:],
        })
        if run.returncode != 0:
            raise RuntimeError(f"go build failed: {run.stderr[-2000:]}")
    for rel in (
        "target/release/rovqet",
        "target/release/m0c-client",
        "target/release/m0b-control",
        "target/m0c-mqtt-client",
    ):
        if not (ROOT / rel).is_file():
            raise RuntimeError(f"required binary missing after build: {rel}")
    return commands


def config_flags(config: dict[str, Any]) -> list[str]:
    flags: list[str] = []
    for key in CONFIG_FIELDS:
        flags.extend(["--" + key.replace("_", "-"), str(config[key])])
    return flags


def profile_config(profile: dict[str, Any], seed: int) -> dict[str, Any]:
    return m0.default_config(
        messages=profile["messages"],
        recipients=profile["recipients"],
        rate=profile["rate"],
        seed=seed,
        payload_bytes=profile["payload_bytes"],
        publishers=profile["publishers"],
        first_t0_ns=m0.DEFAULT_FIRST_T0_NS,
        max_generator_lateness_ns=5_000_000,
        max_delivery_latency_ns=100_000_000,
    )


def client_binary(backend: str) -> Path:
    return ROOT / ("target/m0c-mqtt-client" if backend == "mqtt" else "target/release/m0c-client")


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_tcp(port: int, timeout: float = 30.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return True
        except OSError:
            time.sleep(0.05)
    return False


def docker_cleanup(name: str) -> dict[str, Any]:
    inspect = subprocess.run(
        ["docker", "inspect", name, "--format", "{{.State.Running}} {{.State.Pid}}"],
        capture_output=True, text=True, timeout=10,
    )
    existed = inspect.returncode == 0
    record = {"name": name, "container_existed_at_cleanup": existed}
    if existed:
        stop = subprocess.run(
            ["docker", "stop", "-t", "5", name], capture_output=True, text=True, timeout=20
        )
        record["stop_returncode"] = stop.returncode
        record["stop_stderr"] = stop.stderr.strip()
        remaining = subprocess.run(
            ["docker", "inspect", name], capture_output=True, text=True, timeout=10
        )
        if remaining.returncode == 0:
            rm = subprocess.run(
                ["docker", "rm", "-f", name], capture_output=True, text=True, timeout=20
            )
            record["rm_returncode"] = rm.returncode
            record["rm_stderr"] = rm.stderr.strip()
    return record


class Broker:
    def __init__(self) -> None:
        self.process: subprocess.Popen | None = None
        self.backend = ""
        self.endpoint = ""
        self.port = 0
        self.http_port: int | None = None
        self.monitor_url: str | None = None
        self.pid: int | None = None
        self.commands: list[list[str]] = []
        self.info: dict[str, Any] = {}
        self.stderr_drain: threading.Thread | None = None
        self.drain_errors: list[str] = []
        self.container_name: str | None = None
        self.log_handles: list[Any] = []
        self.mount_dir: Path | None = None
        self.stop_notes: dict[str, Any] = {}


def start_broker(
    backend: str,
    total_sessions: int,
    max_connections: int,
    run_dir: Path,
    mount_root: Path,
    args: argparse.Namespace,
    passwd_bytes: bytes,
) -> Broker:
    broker = Broker()
    broker.backend = backend
    broker.stdout_path = run_dir / "broker.stdout"
    broker.stderr_path = run_dir / "broker.stderr"
    if backend == "rovqet":
        binary = ROOT / "target/release/rovqet"
        cmd = [
            str(binary), "--listen", "127.0.0.1:0",
            "--max-connections", str(total_sessions),
            "--metrics-interval-ms", "250",
        ]
        if total_sessions > 1024:
            _, skip_reason = Q0.connection_budget(
                {"broker_max_connections": total_sessions},
                Q0.environment(),
            )
            if skip_reason:
                raise RuntimeError(f"NOT_RUN safety envelope: {skip_reason}")
            cmd += ["--connection-budget-bytes", str(total_sessions * 1_380_352)]
        broker.commands.append(cmd)
        out = broker.stdout_path.open("x")
        err = broker.stderr_path.open("x")
        broker.log_handles = [out, err]
        process = subprocess.Popen(
            cmd, stdout=out, stderr=subprocess.PIPE, text=True, bufsize=1
        )
        broker.process = process
        endpoint = Q0.await_readiness(process, err, timeout_seconds=20, backend="rovqet")
        broker.endpoint = endpoint.strip()
        broker.port = int(broker.endpoint.rsplit(":", 1)[1])
        broker.pid = process.pid

        def drain() -> None:
            try:
                assert process.stderr is not None
                for line in process.stderr:
                    err.write(line)
                    err.flush()
            except Exception as exc:  # noqa: BLE001
                broker.drain_errors.append(str(exc))

        broker.stderr_drain = threading.Thread(target=drain, daemon=True)
        broker.stderr_drain.start()
        broker.info = {
            "binary": str(binary),
            "binary_sha256": sha256_file(binary),
            "version": subprocess.run(
                [str(binary), "--version"], capture_output=True, text=True, timeout=10
            ).stdout.strip(),
            "max_connections": total_sessions,
            "connection_budget_bytes": total_sessions * 1_380_352
            if total_sessions > 1024 else None,
        }
    elif backend == "nats":
        binary = Path(args.nats_server)
        port = free_port()
        http_port = free_port()
        config = (ROOT / "benchmarks/m0c/nats.conf.tmpl").read_text(encoding="utf-8")
        config = config.format(
            port=port, http_port=http_port, max_connections=max(total_sessions, 1024)
        )
        config_path = run_dir / "nats.conf"
        config_path.write_text(config, encoding="utf-8")
        validate = subprocess.run(
            [str(binary), "-t", "-c", str(config_path)],
            capture_output=True, text=True, timeout=15,
        )
        if validate.returncode != 0:
            raise RuntimeError(f"NATS config validation failed: {validate.stderr}")
        cmd = [str(binary), "--config", str(config_path)]
        broker.commands.append(cmd)
        out = broker.stdout_path.open("x")
        err = broker.stderr_path.open("x")
        broker.log_handles = [out, err]
        process = subprocess.Popen(
            cmd, stdout=out, stderr=subprocess.PIPE, text=True, bufsize=1
        )
        broker.process = process
        endpoint = Q0.await_readiness(process, err, timeout_seconds=20, backend="nats")
        broker.endpoint = endpoint.strip()
        broker.port = int(broker.endpoint.rsplit(":", 1)[1])
        broker.http_port = http_port
        broker.monitor_url = (
            f"http://127.0.0.1:{http_port}/connz?auth=1&subs=0&limit=20000"
        )
        broker.pid = process.pid

        def drain_nats() -> None:
            try:
                assert process.stderr is not None
                for line in process.stderr:
                    err.write(line)
                    err.flush()
            except Exception as exc:  # noqa: BLE001
                broker.drain_errors.append(str(exc))

        broker.stderr_drain = threading.Thread(target=drain_nats, daemon=True)
        broker.stderr_drain.start()
        broker.info = {
            "binary": str(binary),
            "binary_sha256": sha256_file(binary),
            "version": NATS_VERSION,
            "config_path": str(config_path),
            "config_sha256": sha256_file(config_path),
            "port": port,
            "http_port": http_port,
            "max_connections": max(total_sessions, 1024),
        }
    elif backend == "mqtt":
        mount = mount_root / (run_dir.name + "-mount")
        mount.mkdir(parents=True, exist_ok=False)
        os.chmod(mount, 0o755)
        broker.mount_dir = mount
        port = free_port()
        config = (ROOT / "benchmarks/m0c/mosquitto.conf").read_text(encoding="utf-8")
        config = config.format(port=port, max_connections=max_connections)
        config_path = run_dir / "mosquitto.conf"
        config_path.write_text(config, encoding="utf-8")
        (mount / "mosquitto.conf").write_text(config, encoding="utf-8")
        os.chmod(mount / "mosquitto.conf", 0o644)
        (mount / "passwd").write_bytes(passwd_bytes)
        os.chmod(mount / "passwd", 0o600)
        host_uid, host_gid = os.getuid(), os.getgid()
        name = f"m0c-{run_dir.name}"[:60]
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, timeout=15)
        cmd = [
            "docker", "run", "--rm", "--name", name, "--network", "host",
            "--user", f"{host_uid}:{host_gid}", "--ulimit", "nofile=65536:65536",
            "--entrypoint", "/usr/sbin/mosquitto",
            "-v", f"{mount}:/mosquitto/config:ro",
            MOSQUITTO_IMAGE, "-c", "/mosquitto/config/mosquitto.conf",
        ]
        broker.container_name = name
        broker.commands.append(cmd)
        out = broker.stdout_path.open("x")
        err = broker.stderr_path.open("x")
        broker.log_handles = [out, err]
        process = subprocess.Popen(
            cmd, stdout=out, stderr=err, text=True
        )
        broker.process = process
        if not wait_tcp(port, timeout=20):
            raise RuntimeError(
                f"Mosquitto did not become ready: {read_optional(str(broker.stderr_path))}"
            )
        inspect = subprocess.run(
            ["docker", "inspect", name, "--format", "{{.State.Pid}}"],
            capture_output=True, text=True, timeout=10,
        )
        if inspect.returncode != 0 or not inspect.stdout.strip().isdigit():
            raise RuntimeError(f"Mosquitto host pid unavailable: {inspect.stdout} {inspect.stderr}")
        broker.pid = int(inspect.stdout.strip())
        broker.endpoint = f"127.0.0.1:{port}"
        broker.port = port
        broker.info = {
            "image": MOSQUITTO_IMAGE,
            "image_digest": MOSQUITTO_IMAGE_DIGEST,
            "binary_sha256": MOSQUITTO_BINARY_SHA256,
            "container_name": name,
            "container_host_pid": broker.pid,
            "config_path": str(config_path),
            "config_sha256": sha256_file(config_path),
            "ephemeral_mount_digest": hashlib.sha256(passwd_bytes).hexdigest(),
            "credential_note": "ephemeral static development credential generated per runner; contents not committed",
            "container_user": f"{host_uid}:{host_gid}",
            "port": port,
            "max_connections": max_connections,
            "persistence": False,
            "qos": 0,
            "nofile": 65536,
        }
    else:
        raise ValueError(f"unknown backend {backend}")
    return broker


def stop_broker(broker: Broker, run_dir: Path) -> dict[str, Any]:
    record: dict[str, Any] = {"commands": []}
    if broker.backend == "mqtt":
        if broker.container_name:
            cleanup = docker_cleanup(broker.container_name)
            record["docker_cleanup"] = cleanup
            if broker.process is not None:
                try:
                    record["docker_cli_exit"] = broker.process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    broker.process.kill()
                    record["docker_cli_exit"] = "killed"
        record["stderr"] = read_optional(str(run_dir / "broker.stderr"))
        record["stdout"] = read_optional(str(run_dir / "broker.stdout"))
    else:
        if broker.backend == "nats" and broker.http_port:
            varz = None
            connz = None
            try:
                with urllib.request.urlopen(
                    f"http://127.0.0.1:{broker.http_port}/varz", timeout=2
                ) as response:
                    varz = json.loads(response.read())
            except Exception as exc:  # noqa: BLE001
                varz = {"status": "UNAVAILABLE", "reason": str(exc)}
            try:
                connz = Q0.nats_connz_sample(broker.monitor_url or "")
            except Exception as exc:  # noqa: BLE001
                connz = {"status": "UNAVAILABLE", "reason": str(exc)}
            (run_dir / "nats_varz.json").write_text(
                json.dumps(varz, indent=2, sort_keys=True) + "\n", encoding="utf-8"
            )
            if isinstance(varz, dict) and "status" not in varz:
                selected = {
                    key: varz.get(key) for key in (
                        "server_id", "version", "connections", "total_connections",
                        "in_msgs", "out_msgs", "in_bytes", "out_bytes",
                        "slow_consumers", "subscriptions",
                    ) if key in varz
                }
                record["nats_varz"] = selected
            else:
                record["nats_varz"] = varz
            record["nats_connz"] = connz
        if broker.process is not None:
            try:
                if broker.backend == "rovqet":
                    broker.process.send_signal(signal.SIGINT)
                else:
                    broker.process.terminate()
            except OSError:
                pass
            try:
                record["exit"] = broker.process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                broker.process.kill()
                record["exit"] = broker.process.wait(timeout=5)
                record["killed"] = True
        if broker.stderr_drain is not None:
            broker.stderr_drain.join(timeout=5)
            if broker.stderr_drain.is_alive():
                broker.drain_errors.append("stderr drain thread did not finish")
        if broker.drain_errors:
            record["drain_errors"] = broker.drain_errors
        if broker.process is not None and broker.process.stderr is not None:
            try:
                broker.process.stderr.close()
            except OSError:
                pass
        if broker.backend == "rovqet":
            metrics = []
            for line in read_optional(str(run_dir / "broker.stderr")).splitlines():
                text = line.strip()
                if text.startswith("BROKER_METRICS "):
                    text = text[len("BROKER_METRICS "):]
                if text.startswith("{"):
                    try:
                        value = json.loads(text)
                    except ValueError:
                        continue
                    if isinstance(value, dict) and "offered" in value:
                        metrics.append(value)
            if metrics:
                (run_dir / "broker_metrics.json").write_text(
                    json.dumps(metrics, indent=2, sort_keys=True) + "\n",
                    encoding="utf-8",
                )
                record["rovqet_broker_metrics"] = metrics[-1]
                record["rovqet_metric_samples"] = len(metrics)
    for handle in broker.log_handles:
        try:
            handle.close()
        except OSError:
            pass
    return record


def summarize_records(records: list[dict[str, Any]], interval: float = 0.1) -> dict[str, Any]:
    summary: dict[str, Any] = {}
    if not records:
        return {"status": "UNAVAILABLE", "reason": "no resource records"}
    discovered = {
        key for record in records for key in record
        if key not in ("time_mono_ns", "time_unix_ns", "network")
    }
    kinds = ["broker", "generator", "receiver"] + sorted(
        discovered - {"broker", "generator", "receiver"}
    )
    for kind in kinds:
        if kind not in discovered:
            continue
        samples = [
            (record["time_mono_ns"], record[kind]) for record in records
            if kind in record and isinstance(record[kind], dict)
            and "cpu_seconds" in record[kind]
        ]
        if not samples:
            summary[kind] = {"status": "UNAVAILABLE", "reason": "no live process samples"}
            continue
        cpus = []
        for (ta, a), (tb, b) in zip(samples, samples[1:]):
            if tb > ta:
                cpus.append(100 * (b["cpu_seconds"] - a["cpu_seconds"]) / ((tb - ta) / 1e9))
        elapsed = (samples[-1][0] - samples[0][0]) / 1e9
        summary[kind] = {
            "samples": len(samples),
            "sampled_seconds": elapsed,
            "rss_min_bytes": min(s["rss_bytes"] for _, s in samples),
            "rss_max_bytes": max(s["rss_bytes"] for _, s in samples),
            "fd_max": max(s["fd_count"] for _, s in samples),
            "cpu_seconds_delta": samples[-1][1]["cpu_seconds"] - samples[0][1]["cpu_seconds"],
            "cpu_percent_mean": (
                100 * (samples[-1][1]["cpu_seconds"] - samples[0][1]["cpu_seconds"]) / elapsed
                if elapsed > 0 else None
            ),
            "cpu_percent_peak_interval": max(cpus) if cpus else None,
        }
        io_samples = [
            (time_ns, sample["io"]) for time_ns, sample in samples
            if isinstance(sample.get("io"), dict) and "rchar" in sample["io"]
        ]
        if io_samples:
            first, last = io_samples[0][1], io_samples[-1][1]
            summary[kind]["io"] = {
                key + "_delta": last[key] - first[key] for key in
                ("rchar", "wchar", "syscr", "syscw", "read_bytes", "write_bytes")
                if key in first and key in last
            }
            summary[kind]["io"]["scope"] = (
                "per-process /proc/<pid>/io cumulative counters; not network or fsync attribution"
            )
        else:
            summary[kind]["io"] = {"status": "UNAVAILABLE"}
    a, b = records[0]["network"], records[-1]["network"]
    summary["network"] = {
        "scope": "loopback network-namespace counters; sockstat memory may include host activity",
        "interface": "lo",
    }
    for counter in ("rx_bytes", "tx_bytes"):
        summary["network"][counter + "_delta"] = (
            b[counter] - a[counter] if counter in a and counter in b else None
        )
    socket_samples = [
        record["network"]["tcp_socket_memory_bytes"] for record in records
        if "tcp_socket_memory_bytes" in record["network"]
    ]
    summary["network"]["tcp_socket_memory_max_bytes"] = max(socket_samples) if socket_samples else None
    summary["network"]["tcp_socket_memory_status"] = (
        "AVAILABLE_NAMESPACE_AGGREGATE" if socket_samples else "UNAVAILABLE"
    )
    timestamps = [record["time_mono_ns"] for record in records]
    gaps = [(b - a) / 1e9 for a, b in zip(timestamps, timestamps[1:])]
    summary["sampler_timing"] = {
        "samples": len(timestamps),
        "span_secs": (timestamps[-1] - timestamps[0]) / 1e9 if len(timestamps) > 1 else 0.0,
        "interval_secs": interval,
        "monotonic": all(b > a for a, b in zip(timestamps, timestamps[1:])),
        "max_gap_secs": max(gaps) if gaps else None,
        "valid": bool(gaps) and all(b > a for a, b in zip(timestamps, timestamps[1:]))
        and max(gaps) <= 3 * interval,
        "scope": "runner monotonic samples; gaps above three intervals invalidate phase accounting",
    }
    return summary


def load_resource_records(path: Path) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def window_resources(path: Path, start_unix_ns: int | None, end_unix_ns: int | None) -> dict[str, Any]:
    records = load_resource_records(path)
    if not records:
        return {"status": "UNAVAILABLE", "reason": "missing resource samples"}
    if start_unix_ns is None or end_unix_ns is None or end_unix_ns <= start_unix_ns:
        return {"status": "UNAVAILABLE", "reason": "missing measurement window"}
    selected = [
        record for record in records
        if start_unix_ns <= record.get("time_unix_ns", 0) <= end_unix_ns
    ]
    if len(selected) < 2:
        return {
            "status": "UNAVAILABLE",
            "reason": "fewer than two samples in measurement window",
            "window_start_unix_ns": start_unix_ns,
            "window_end_unix_ns": end_unix_ns,
            "samples": len(selected),
        }
    summary = summarize_records(selected, 0.1)
    summary["window_start_unix_ns"] = start_unix_ns
    summary["window_end_unix_ns"] = end_unix_ns
    summary["samples"] = len(selected)
    return summary


def headroom_summary(
    environment: dict[str, Any],
    resources: dict[str, Any],
    window: dict[str, Any],
    verdict: dict[str, Any],
    config: dict[str, Any],
    backend: str,
    profile: dict[str, Any],
) -> dict[str, Any]:
    logical = environment.get("logical_cpus") or 1

    def proc(summary: dict[str, Any], name: str) -> dict[str, Any]:
        value = summary.get(name, {})
        return {
            "status": value.get("status", "AVAILABLE" if "cpu_percent_mean" in value else "UNAVAILABLE"),
            "rss_max_bytes": value.get("rss_max_bytes"),
            "fd_max": value.get("fd_max"),
            "cpu_percent_mean_one_core": value.get("cpu_percent_mean"),
            "cpu_percent_peak_one_core": value.get("cpu_percent_peak_interval"),
        }

    window_valid = isinstance(window.get("sampler_timing"), dict) and window["sampler_timing"].get("valid") is True
    use = window if window_valid else resources
    broker = proc(use, "broker")
    generator = proc(use, "generator")
    receiver = proc(use, "receiver")
    gen_mean = generator["cpu_percent_mean_one_core"]
    recv_mean = receiver["cpu_percent_mean_one_core"]
    aggregate_clients = (
        gen_mean + recv_mean if gen_mean is not None and recv_mean is not None else None
    )
    deliveries = verdict.get("counts", {}).get("unique_delivered", 0)
    payload_bytes = config["payload_bytes"]
    wire_frame = config["messages"] * (5 + payload_bytes)
    network = use.get("network", {})
    loop_rx = network.get("rx_bytes_delta")
    loop_tx = network.get("tx_bytes_delta")
    return {
        "scope": (
            "single-host loopback shared host namespaces/Docker host networking; "
            "per-process /proc CPU one core=100%; not separate-generator H1"
        ),
        "resource_window": (
            "measurement window from generator measurement_start through both "
            "session_end timestamps"
            if window_valid else "measurement window unavailable; falling back to whole run"
        ),
        "window_sampler_valid": window_valid,
        "processes": {"broker": broker, "generator": generator, "receiver": receiver},
        "cpu": {
            "logical_cpus": logical,
            "generator_mean_percent_one_core": gen_mean,
            "generator_peak_percent_one_core": generator["cpu_percent_peak_one_core"],
            "receiver_mean_percent_one_core": recv_mean,
            "receiver_peak_percent_one_core": receiver["cpu_percent_peak_one_core"],
            "broker_mean_percent_one_core": broker["cpu_percent_mean_one_core"],
            "broker_peak_percent_one_core": broker["cpu_percent_peak_one_core"],
            "client_aggregate_mean_percent_one_core": aggregate_clients,
            "client_aggregate_mean_percent_host": (
                aggregate_clients / logical if aggregate_clients is not None else None
            ),
            "headroom_target_percent_each_client_one_core": 60,
            "generator_within_60pct_one_core": (
                gen_mean is not None and gen_mean <= 60
                and (generator["cpu_percent_peak_one_core"] is None
                     or generator["cpu_percent_peak_one_core"] <= 60)
            ),
            "receiver_within_60pct_one_core": (
                recv_mean is not None and recv_mean <= 60
                and (receiver["cpu_percent_peak_one_core"] is None
                     or receiver["cpu_percent_peak_one_core"] <= 60)
            ),
        },
        "scheduling": {
            "max_generator_lateness_ns": verdict.get("max_observed_lateness_ns"),
            "lateness_bound_ns": config["max_generator_lateness_ns"],
            "schedule_late_count": verdict.get("counts", {}).get("schedule_late"),
            "schedule_valid": (
                verdict.get("counts", {}).get("schedule_late") == 0
                and verdict.get("counts", {}).get("timing_violations") == 0
            ),
        },
        "network": {
            "interface": "lo",
            "loopback_rx_bytes_delta": loop_rx,
            "loopback_tx_bytes_delta": loop_tx,
            "application_payload_bytes_per_copy": payload_bytes,
            "expected_delivery_payload_bytes": deliveries * payload_bytes,
            "application_frame_bytes_per_message_5B_header": wire_frame,
            "physical_nic_speed": environment.get("nics", {}).get("lo", {}).get("speed"),
            "physical_nic_utilization_percent": None,
            "physical_nic_headroom_status": "UNKNOWN",
            "physical_nic_headroom_reason": (
                "loopback has no physical link-speed denominator; /proc/net/dev counters "
                "are network-namespace aggregates and may include unrelated host traffic"
            ),
            "attribution_status": "UNKNOWN",
        },
        "limitations": [
            "single-host loopback with shared host namespaces; no dedicated second generator machine",
            "no exclusive CPU pinning/cgroups for broker or clients; host background activity not excluded",
            "physical NIC utilization and headroom are UNKNOWN (loopback has no link speed)",
            "namespace loopback/socket counters are not broker-exclusive",
            "Mosquitto runs in pinned Docker image with host networking and explicit nofile limit",
        ],
    }


def parse_broker_metrics(
    backend: str, stop_record: dict[str, Any], run_dir: Path
) -> dict[str, Any]:
    if backend == "rovqet":
        snapshot = stop_record.get("rovqet_broker_metrics")
        if isinstance(snapshot, dict):
            return {
                "status": "AVAILABLE",
                "source": "Rovqet server BROKER_METRICS final snapshot; not the independent delivery oracle",
                "snapshot": snapshot,
                "metric_samples": stop_record.get("rovqet_metric_samples"),
            }
        return {"status": "UNAVAILABLE", "reason": "no Rovqet BROKER_METRICS snapshot found"}
    if backend == "nats":
        varz = stop_record.get("nats_varz")
        connz = stop_record.get("nats_connz")
        if isinstance(varz, dict) and "status" not in varz:
            return {
                "status": "AVAILABLE",
                "source": "pinned NATS loopback HTTP /varz + /connz; not the independent delivery oracle",
                "varz": varz,
                "connz": connz,
                "raw_varz": "nats_varz.json",
            }
        return {
            "status": "UNAVAILABLE",
            "reason": "NATS monitoring endpoint unavailable",
            "varz": varz,
            "connz": connz,
        }
    return {
        "status": "UNAVAILABLE",
        "reason": (
            "Mosquitto 2.0.22 has no native per-message admission/drop counters exposed by "
            "this config; independent raw receipts and broker socket samples are used. "
            "No broker summary counter is trusted as the oracle."
        ),
    }


def compare_recomputations(python_result: dict[str, Any], rust_result: dict[str, Any]) -> dict[str, Any]:
    keys = (
        "verdict", "reasons", "counts", "metrics", "clock", "data_class",
        "plan_digest", "max_generator_lateness_ns", "max_delivery_latency_ns",
        "max_observed_lateness_ns", "max_observed_e2e_ns",
    )
    differences = [key for key in keys if python_result.get(key) != rust_result.get(key)]
    return {"matches": not differences, "keys_compared": list(keys), "differences": differences}


def generate_passwd_bytes(work_root: Path) -> bytes:
    temp = work_root / "passwd-gen"
    temp.mkdir(parents=True, exist_ok=False)
    os.chmod(temp, 0o755)
    generated = subprocess.run(
        ["docker", "run", "--rm", "-v", f"{temp}:/work", "--entrypoint", "mosquitto_passwd",
         MOSQUITTO_IMAGE, "-b", "-c", "/work/passwd", "rovqet", "development"],
        capture_output=True, text=True, timeout=30,
    )
    if generated.returncode != 0:
        raise RuntimeError(f"mosquitto_passwd failed: {generated.stderr}")
    chmod = subprocess.run(
        ["docker", "run", "--rm", "-v", f"{temp}:/work", "--entrypoint", "chmod",
         MOSQUITTO_IMAGE, "644", "/work/passwd"],
        capture_output=True, text=True, timeout=30,
    )
    if chmod.returncode != 0:
        raise RuntimeError(f"mosquitto_passwd chmod failed: {chmod.stderr}")
    data = (temp / "passwd").read_bytes()
    shutil.rmtree(temp, ignore_errors=True)
    return data


def wait_ready(path: Path, process: subprocess.Popen, timeout: float = 180.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.is_file():
            try:
                return json.loads(path.read_text(encoding="utf-8"))
            except ValueError:
                pass
        if process.poll() is not None:
            raise RuntimeError(f"receiver exited before ready file (rc={process.returncode})")
        time.sleep(0.05)
    raise RuntimeError("receiver readiness timeout")


def execute_run(
    *,
    profile_name: str,
    profile: dict[str, Any],
    seed: int,
    backend: str,
    run_dir: Path,
    order_index: int,
    env: dict[str, Any],
    args: argparse.Namespace,
    work_root: Path,
    passwd_bytes: bytes,
    max_connections_override: int | None = None,
) -> dict[str, Any]:
    run_dir.mkdir(parents=True, exist_ok=False)
    config = profile_config(profile, seed)
    plan_digest = m0.build_plan(config)["plan_digest"]
    total_sessions = profile["publishers"] + profile["recipients"] + profile["idle_connections"]
    max_connections = max_connections_override or total_sessions
    if backend == "rovqet" and total_sessions > 1024 and max_connections_override is None:
        _, skip_reason = Q0.connection_budget(
            {"broker_max_connections": total_sessions}, env
        )
        if skip_reason:
            result = {
                "schema": "m0c-run-v1",
                "run_id": run_dir.name,
                "campaign": "m0.1c-matched-pilots",
                "profile": profile_name,
                "profile_definition": {**profile, "idle_connections": profile["idle_connections"]},
                "family": profile["family"],
                "backend": backend,
                "seed": seed,
                "order_index": order_index,
                "config": config,
                "plan_digest": plan_digest,
                "status": "NOT_RUN",
                "reason": f"connection envelope safety check: {skip_reason}",
                "verdict": "NOT_RUN",
            }
            (run_dir / "result.json").write_text(
                json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8"
            )
            return result
    result: dict[str, Any] = {
        "schema": "m0c-run-v1",
        "run_id": run_dir.name,
        "campaign": "m0.1c-matched-pilots",
        "profile": profile_name,
        "profile_definition": {**profile, "idle_connections": profile["idle_connections"]},
        "family": profile["family"],
        "backend": backend,
        "seed": seed,
        "order_index": order_index,
        "config": config,
        "plan_digest": plan_digest,
        "total_sessions": total_sessions,
        "max_connections": max_connections,
        "status": "INCOMPLETE",
        "started_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "commands": {},
        "processes": {},
    }
    broker: Broker | None = None
    sampler = None
    socket_sampler = None
    receiver = None
    generator = None
    receiver_logs = []
    generator_logs = []
    started = time.monotonic()
    try:
        broker = start_broker(
            backend, total_sessions, max_connections, run_dir, work_root,
            args, passwd_bytes,
        )
        result["endpoint"] = broker.endpoint
        result["broker_info"] = broker.info
        result["commands"]["broker"] = broker.commands
        result["processes"]["broker_pid"] = broker.pid
        sampler = Q0.ResourceSampler(run_dir / "resources.jsonl", 0.1)
        sampler.set_process("broker", broker.pid)
        sampler.start()
        socket_sampler = Q0.SocketSampler(run_dir / "sockets.jsonl", 1.0)
        socket_sampler.broker_pid = broker.pid
        socket_sampler.broker_port = broker.port
        if backend == "nats" and broker.monitor_url:
            socket_sampler.monitor_url = broker.monitor_url
        socket_sampler.started = time.monotonic_ns()
        socket_sampler.start()
        binary = client_binary(backend)
        flags = config_flags(config)
        ready_path = run_dir / "ready.json"
        receiver_cmd = [
            str(binary), "receiver", "--backend", backend,
            "--endpoint", broker.endpoint, "--topic", "demo", *flags,
            "--idle-connections", str(profile["idle_connections"]),
            "--journal", str(run_dir / "receiver.jsonl"),
            "--sessions-journal", str(run_dir / "receiver.sessions.jsonl"),
            "--ready-file", str(ready_path),
        ]
        r_out = (run_dir / "receiver.stdout").open("x")
        r_err = (run_dir / "receiver.stderr").open("x")
        receiver_logs = [r_out, r_err]
        receiver = subprocess.Popen(
            receiver_cmd, cwd=ROOT, stdout=r_out, stderr=r_err, text=True
        )
        sampler.set_process("receiver", receiver.pid)
        result["commands"]["receiver"] = receiver_cmd
        result["processes"]["receiver_pid"] = receiver.pid
        ready = wait_ready(ready_path, receiver, timeout=180)
        result["ready"] = ready
        expected_receiver = profile["recipients"] + profile["idle_connections"]
        if ready.get("established") != expected_receiver:
            raise RuntimeError(
                f"receiver ready established={ready.get('established')} != {expected_receiver}"
            )
        generator_cmd = [
            str(binary), "generator", "--backend", backend,
            "--endpoint", broker.endpoint, "--topic", "demo", *flags,
            "--journal", str(run_dir / "generator.jsonl"),
            "--sessions-journal", str(run_dir / "generator.sessions.jsonl"),
            "--control-port", str(ready["control_port"]),
            "--drain-ms", str(profile["drain_ms"]),
        ]
        g_out = (run_dir / "generator.stdout").open("x")
        g_err = (run_dir / "generator.stderr").open("x")
        generator_logs = [g_out, g_err]
        generator = subprocess.Popen(
            generator_cmd, cwd=ROOT, stdout=g_out, stderr=g_err, text=True
        )
        sampler.set_process("generator", generator.pid)
        result["commands"]["generator"] = generator_cmd
        result["processes"]["generator_pid"] = generator.pid
        try:
            generator_rc = generator.wait(timeout=args.run_timeout)
        except subprocess.TimeoutExpired:
            generator.kill()
            generator_rc = "timeout"
            result["generator_timeout"] = True
        result["processes"]["generator_exit"] = generator_rc
        if generator_rc == "timeout":
            receiver.poll()
            if receiver.poll() is None:
                receiver.kill()
            receiver_rc = "killed_after_generator_timeout"
        else:
            try:
                receiver_rc = receiver.wait(timeout=45)
            except subprocess.TimeoutExpired:
                receiver.kill()
                receiver_rc = "timeout"
        result["processes"]["receiver_exit"] = receiver_rc
        if generator_rc != 0 or receiver_rc != 0:
            result["process_error"] = (
                f"generator_exit={generator_rc} receiver_exit={receiver_rc}; "
                f"generator_stderr={read_optional(str(run_dir / 'generator.stderr'))[:500]}; "
                f"receiver_stderr={read_optional(str(run_dir / 'receiver.stderr'))[:500]}"
            )
    except Exception as exc:  # noqa: BLE001
        result["error"] = str(exc)
    finally:
        for proc in (generator, receiver):
            if proc is not None and proc.poll() is None:
                try:
                    proc.terminate()
                    proc.wait(timeout=5)
                except Exception:  # noqa: BLE001
                    try:
                        proc.kill()
                    except OSError:
                        pass
        for handle in receiver_logs + generator_logs:
            try:
                handle.close()
            except OSError:
                pass
        if sampler is not None:
            try:
                sampler.stop()
            except Exception as exc:  # noqa: BLE001
                result["sampler_error"] = str(exc)
        if socket_sampler is not None:
            try:
                socket_sampler.stop()
            except Exception as exc:  # noqa: BLE001
                result["socket_sampler_error"] = str(exc)
        if broker is not None:
            try:
                stop_record = stop_broker(broker, run_dir)
            except Exception as exc:  # noqa: BLE001
                stop_record = {"stop_error": str(exc)}
            result["broker_stop"] = stop_record
        result["wall_seconds"] = time.monotonic() - started
    # Independent recomputation from raw journals even for failed attempts.
    python_summary = m0.reconcile_files(run_dir / "generator.jsonl", run_dir / "receiver.jsonl")
    (run_dir / "python_recompute.json").write_text(
        json.dumps(python_summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    result["python_recompute"] = python_summary
    result["verdict"] = python_summary.get("verdict")
    rust_binary = ROOT / "target/release/m0b-control"
    if rust_binary.is_file():
        rust_run = subprocess.run(
            [
                str(rust_binary), "verify",
                "--generator", str(run_dir / "generator.jsonl"),
                "--receiver", str(run_dir / "receiver.jsonl"),
            ],
            cwd=ROOT, capture_output=True, text=True, timeout=60,
        )
        if rust_run.returncode == 0:
            try:
                rust_summary = json.loads(rust_run.stdout)
            except ValueError as exc:
                rust_summary = m0.invalid_verdict("unknown", f"rust verify invalid JSON: {exc}")
        else:
            rust_summary = m0.invalid_verdict(
                "unknown", f"rust verify rc={rust_run.returncode}: {rust_run.stderr[:500]}"
            )
        (run_dir / "rust_recompute.json").write_text(
            json.dumps(rust_summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        result["rust_recompute"] = rust_summary
        result["python_rust_recompute"] = compare_recomputations(python_summary, rust_summary)
    else:
        result["python_rust_recompute"] = {
            "matches": False, "reason": "m0b-control binary unavailable"
        }
    sessions_summary = m0c_oracle.validate_session_journals(
        run_dir / "generator.sessions.jsonl",
        run_dir / "receiver.sessions.jsonl",
        config,
        python_summary.get("plan_digest") or plan_digest,
        backend,
        profile["idle_connections"],
    )
    (run_dir / "sessions_summary.json").write_text(
        json.dumps(sessions_summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    result["sessions"] = sessions_summary
    # Resource summaries and headroom.
    resource_records = load_resource_records(run_dir / "resources.jsonl")
    resources = summarize_records(resource_records, 0.1)
    result["resources"] = resources
    windows = sessions_summary.get("windows", {})
    window = window_resources(
        run_dir / "resources.jsonl",
        windows.get("measurement_start_unix_ns"),
        windows.get("receiver_end_unix_ns"),
    )
    result["resources_measurement_window"] = window
    result["headroom"] = headroom_summary(
        env, resources, window, python_summary, config, backend, profile
    )
    result["broker_metrics"] = parse_broker_metrics(
        backend, result.get("broker_stop", {}), run_dir
    )
    # Status classification: preserve every failed/invalid attempt.
    if result.get("status") == "NOT_RUN":
        pass
    elif result.get("error") or result.get("process_error") or result.get("generator_timeout"):
        result["status"] = "FAILED"
    elif python_summary.get("verdict") == "INVALID" or not sessions_summary.get("ok"):
        result["status"] = "INVALID"
    elif not result.get("python_rust_recompute", {}).get("matches"):
        result["status"] = "INVALID"
        result["invalid_reason"] = "python/rust raw recomputation mismatch"
    else:
        result["status"] = "COMPLETE"
    result["raw"] = {
        "generator_journal": "generator.jsonl",
        "receiver_journal": "receiver.jsonl",
        "generator_sessions": "generator.sessions.jsonl",
        "receiver_sessions": "receiver.sessions.jsonl",
        "resources": "resources.jsonl",
        "sockets": "sockets.jsonl",
        "python_recompute": "python_recompute.json",
        "rust_recompute": "rust_recompute.json",
        "sessions_summary": "sessions_summary.json",
        "ready": "ready.json",
    }
    (run_dir / "result.json").write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return result


def generate_run_plan(profiles: dict[str, Any], passport: dict[str, Any]) -> list[dict[str, Any]]:
    return passport["run_plan"]


def build_verdicts(
    output: Path,
    results: list[dict[str, Any]],
    passport: dict[str, Any],
    passport_path: Path,
    profiles_path: Path,
) -> dict[str, Any]:
    aggregates: dict[str, Any] = {}
    for profile in passport["profile_order"]:
        aggregates[profile] = {}
        for backend in BACKENDS:
            rows = [
                r for r in results
                if r["profile"] == profile and r["backend"] == backend
            ]
            if not rows:
                continue
            metrics_summary = []
            for row in rows:
                metrics = (row.get("python_recompute") or {}).get("metrics", {})
                def p99(key: str) -> int | None:
                    item = metrics.get(key) or {}
                    return item.get("p99_ns") if item.get("status") == "AVAILABLE" else None
                resources = row.get("resources_measurement_window", {})
                if not isinstance(resources.get("broker"), dict):
                    resources = row.get("resources", {})
                broker = resources.get("broker", {})
                generator = resources.get("generator", {})
                receiver = resources.get("receiver", {})
                counts = (row.get("python_recompute") or {}).get("counts", {})
                metrics_summary.append({
                    "run_id": row["run_id"],
                    "seed": row["seed"],
                    "status": row["status"],
                    "verdict": row.get("verdict"),
                    "offered": counts.get("scheduled"),
                    "attempted": counts.get("attempted"),
                    "admitted": counts.get("admitted"),
                    "published_unconfirmed": counts.get("published_unconfirmed"),
                    "rejected": counts.get("rejected"),
                    "unknown": counts.get("unknown"),
                    "expected_pairs": counts.get("expected_pairs"),
                    "delivery_events": counts.get("delivery_events"),
                    "unique_delivered": counts.get("unique_delivered"),
                    "missing_pairs": counts.get("missing_pairs"),
                    "duplicates": counts.get("duplicates"),
                    "corrupt": counts.get("corrupt"),
                    "schedule_late": counts.get("schedule_late"),
                    "schedule_p99_ns": p99("t1_minus_t0_ns"),
                    "send_p99_ns": p99("t2_minus_t1_ns"),
                    "publication_outcome_p99_ns": p99("ta_minus_t2_ns"),
                    "delivery_after_send_p99_ns": p99("tr_minus_t2_ns"),
                    "full_delivery_p99_ns": p99("tr_minus_t0_ns"),
                    "broker_rss_max_bytes": broker.get("rss_max_bytes"),
                    "broker_fd_max": broker.get("fd_max"),
                    "broker_cpu_mean_one_core": broker.get("cpu_percent_mean"),
                    "generator_cpu_mean_one_core": generator.get("cpu_percent_mean"),
                    "receiver_cpu_mean_one_core": receiver.get("cpu_percent_mean"),
                    "generator_rss_max_bytes": generator.get("rss_max_bytes"),
                    "receiver_rss_max_bytes": receiver.get("rss_max_bytes"),
                    "generator_within_60pct": row.get("headroom", {}).get("cpu", {}).get(
                        "generator_within_60pct_one_core"
                    ),
                    "receiver_within_60pct": row.get("headroom", {}).get("cpu", {}).get(
                        "receiver_within_60pct_one_core"
                    ),
                    "rss_samples_scope": (
                        "measurement_window" if isinstance(
                            row.get("resources_measurement_window", {}).get("broker"), dict
                        ) else "whole_run_fallback"
                    ),
                    "raw_dir": f"runs/{row['run_id']}",
                })
            aggregates[profile][backend] = {
                "runs": metrics_summary,
                "verdicts": sorted(set(str(row.get("verdict")) for row in rows)),
                "all_complete": all(row["status"] == "COMPLETE" for row in rows),
                "all_pass": all(row.get("verdict") == "PASS" for row in rows),
            }
    all_complete = all(r["status"] == "COMPLETE" for r in results)
    all_pass = all(r.get("verdict") == "PASS" for r in results)
    all_rust_match = all(
        r.get("python_rust_recompute", {}).get("matches") is True for r in results
    )
    if not all_complete:
        status = "INCOMPLETE_OR_INVALID_ATTEMPTS_PRESERVED"
    elif all_pass:
        status = "PASS"
    else:
        status = "PILOT_COMPLETE_WITH_NEGATIVE_RESULTS"
    semantic_delta = passport.get("semantic_delta", {})
    return {
        "schema": "m0.1c-verdicts-v1",
        "campaign": "m0.1c-matched-pilots",
        "passport": {
            "path": str(passport_path.relative_to(ROOT)) if passport_path.is_relative_to(ROOT) else str(passport_path),
            "sha256": sha256_file(passport_path),
        },
        "profiles_file": str(profiles_path.relative_to(ROOT))
        if profiles_path.is_relative_to(ROOT) else str(profiles_path),
        "profiles_sha256": sha256_file(profiles_path),
        "status": status,
        "scope": (
            "M0.1c exploratory matched Rovqet/NATS Core/Mosquitto pilots on one "
            "accessible loopback host; not H1, PERF/VAL-01, TEST-016 acceptance, "
            "capacity validation or ADR winner"
        ),
        "checks": {
            "every_planned_run_present": len(results) == len(passport["run_plan"]),
            "all_runs_complete": all_complete,
            "all_oracle_verdicts_pass": all_pass,
            "python_rust_raw_recompute_matches": all_rust_match,
            "held_out_validation_points_run": False,
            "srv0_historical_numbers_pooled": False,
        },
        "mosquitto_eligibility": passport.get("mosquitto_eligibility", {}),
        "semantic_delta": semantic_delta,
        "aggregates": aggregates,
        "runs": results,
    }


def write_checksums(output: Path) -> None:
    lines = []
    for path in sorted(output.rglob("*")):
        if not path.is_file() or path.name == "checksums.sha256":
            continue
        rel = path.relative_to(output).as_posix()
        lines.append(f"{sha256_file(path)}  {rel}")
    (output / "checksums.sha256").write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_report(output: Path, verdicts: dict[str, Any], manifest: dict[str, Any], env: dict[str, Any]) -> None:
    lines: list[str] = []
    lines.append("# M0.1c matched Rovqet, NATS Core and Mosquitto pilots")
    lines.append("")
    lines.append(
        f"Status: **{verdicts['status']}** (executed 2027-01-01 on the accessible "
        "single-host loopback rig; exploratory pilot evidence). This is **not** H1 "
        "qualification, PERF-*/VAL-01 acceptance, TEST-016 final audit, a capacity-model "
        "validation run or an ADR winner. Frozen capacity model/methodology/held-out "
        "points were not modified; held-out points V1–V5 were not run; historical srv0/D-series "
        "numbers are not pooled."
    )
    lines.append("")
    lines.append("## Frozen campaign, pins and reproducibility")
    lines.append("")
    lines.append(
        f"- Campaign passport: `campaign_passport.json` SHA-256 `{verdicts['passport']['sha256']}` "
        f"(source `{verdicts['passport']['path']}`), committed before comparative measurements."
    )
    lines.append(
        f"- Profiles: `{verdicts['profiles_file']}` SHA-256 `{verdicts['profiles_sha256']}`."
    )
    delta = manifest.get("adapter_version_delta")
    if delta:
        lines.append(
            f"- Campaign version delta: {delta.get('id')} — {delta.get('reason')} "
            f"Prior attempt preserved at `{delta.get('prior_campaign_evidence')}`."
        )
    pins = manifest.get("pins", {})
    nats_pin = pins.get("nats", {})
    mosq_pin = pins.get("mosquitto", {})
    mqtt_pin = pins.get("mqtt_client", {})
    lines.append(
        f"- Rovqet source HEAD `{manifest['git']['head']}` (tracked clean: "
        f"{manifest['git']['tracked_working_tree_clean']}); broker/client binaries: "
        + ", ".join(
            f"`{item['path']}` `{item['sha256']}`"
            for item in manifest.get("binaries", [])
        ) + "."
    )
    lines.append(
        f"- NATS Core: `{nats_pin.get('version')}`, server binary SHA-256 "
        f"`{nats_pin.get('binary_sha256')}`, client `async-nats 0.39.0`; release archive "
        f"`{nats_pin.get('release_archive_sha256')}`, source archive "
        f"`{nats_pin.get('source_archive_sha256')}`."
    )
    lines.append(
        f"- Mosquitto: image `{mosq_pin.get('image')}` digests `{mosq_pin.get('repo_digests')}`, "
        f"broker binary SHA-256 `{mosq_pin.get('binary_sha256')}`; MQTT client "
        f"`{mqtt_pin.get('module')}` (go.mod SHA-256 `{mqtt_pin.get('go_mod_sha256')}`, "
        f"main.go SHA-256 `{mqtt_pin.get('main_go_sha256')}`)."
    )
    eligibility = verdicts.get("mosquitto_eligibility", {})
    lines.append(
        f"- MQTT eligibility decision: **{eligibility.get('decision', 'UNKNOWN')}** "
        f"({eligibility.get('summary', 'no summary')})."
    )
    lines.append("")
    lines.append("## Profiles and matched traces")
    lines.append("")
    lines.append(
        "All three backends execute the same deterministic M0.1b plan (seed, message IDs, "
        "recipients, payload bytes, digests and t0 schedule). Every recipient is a real "
        "subscribed network session; every publisher is a real network client; no control "
        "receiver expansion or virtual client substitutes for broker fan-out."
    )
    lines.append("")
    lines.append(
        "| Profile | Family | Publishers | Recipients | Idle | Total sessions | Messages | Rate/s | Copies | Duration s |"
    )
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    profiles = manifest.get("profiles", {})
    for name, profile in profiles.items():
        total = profile["publishers"] + profile["recipients"] + profile["idle_connections"]
        copies = profile["messages"] * profile["recipients"]
        lines.append(
            f"| `{name}` | {profile['family']} | {profile['publishers']} | "
            f"{profile['recipients']} | {profile['idle_connections']} | {total} | "
            f"{profile['messages']} | {profile['rate']} | {copies} | "
            f"{profile['messages'] / profile['rate']:.1f} |"
        )
    lines.append("")
    lines.append("## Every run (including failed/invalid attempts)")
    lines.append("")
    lines.append(
        "| Run | Status | Verdict | Sessions actual/expected | Offered | "
        "Admitted/Unconfirmed/Rejected/Unknown | Expected pairs | Unique delivered | "
        "Missing | Dup | Corrupt | schedule p99 ms | send p99 ms | outcome p99 ms | "
        "delivery p99 ms | full p99 ms |"
    )
    lines.append(
        "|---|---|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    )
    for result in verdicts.get("runs", []):
        counts = (result.get("python_recompute") or {}).get("counts", {})
        metrics = (result.get("python_recompute") or {}).get("metrics", {})
        session_counts = (result.get("sessions") or {}).get("counts", {})
        actual_sessions = session_counts.get("total_sessions")
        expected_sessions = result.get("total_sessions")
        def ms(key: str) -> str:
            item = metrics.get(key) or {}
            if item.get("status") != "AVAILABLE" or item.get("p99_ns") is None:
                return "N/A"
            return f"{item['p99_ns'] / 1e6:.3f}"
        lines.append(
            f"| `{result['run_id']}` | {result.get('status')} | {result.get('verdict')} | "
            f"{actual_sessions}/{expected_sessions} | "
            f"{counts.get('scheduled', 0)} | "
            f"{counts.get('admitted', 0)}/{counts.get('published_unconfirmed', 0)}/"
            f"{counts.get('rejected', 0)}/{counts.get('unknown', 0)} | "
            f"{counts.get('expected_pairs', 0)} | {counts.get('unique_delivered', 0)} | "
            f"{counts.get('missing_pairs', 0)} | {counts.get('duplicates', 0)} | "
            f"{counts.get('corrupt', 0)} | {ms('t1_minus_t0_ns')} | {ms('t2_minus_t1_ns')} | "
            f"{ms('ta_minus_t2_ns')} | {ms('tr_minus_t2_ns')} | {ms('tr_minus_t0_ns')} |"
        )
    lines.append("")
    lines.append(
        "Stage semantics: `t1_minus_t0_ns` is generator scheduling/queue lateness "
        "(t1 attempt start − t0 plan); `t2_minus_t1_ns` is the SDK logical send invocation "
        "boundary (after attempt start, immediately before socket write/enqueue); "
        "`ta_minus_t2_ns` is the publication outcome call latency including send/write and "
        "server admission where applicable; `tr_minus_t2_ns` is delivery after the send "
        "boundary (full payload received before digest processing); `tr_minus_t0_ns` is "
        "full plan-to-receipt latency; consumer ACK `tc` is N/A for all Q0 profiles because "
        "no consumer acknowledgement exists in this pilot. Publication outcome semantics are "
        "**not equivalent**: Rovqet `ADMITTED` is a server Q0 admission response, while NATS "
        "Core and Mosquitto QoS0 report `published_unconfirmed` (local client completion only). "
        "Their `ta_minus_t2_ns` is therefore not a broker ACK comparison."
    )
    lines.append("")
    lines.append("## Per-profile/backend aggregate (per-run values; no percentile averaging)")
    lines.append("")
    lines.append(
        "| Profile | Backend | Runs/verdicts | Copies delivered (per run) | "
        "schedule p99 ms range | send p99 ms range | outcome p99 ms range | "
        "delivery p99 ms range | broker RSS max MiB | broker CPU mean % | "
        "gen/receiver CPU mean % | headroom gen/recv<=60% |"
    )
    lines.append("|---|---|---|---|---|---|---|---|---:|---:|---|---|")
    for profile_name, backends in verdicts.get("aggregates", {}).items():
        for backend in BACKENDS:
            entry = backends.get(backend)
            if not entry:
                continue
            rows = entry["runs"]

            def rng(key: str, scale: float = 1e6, digits: int = 3) -> str:
                values = [r[key] for r in rows if isinstance(r.get(key), (int, float))]
                if not values:
                    return "N/A"
                if len(set(values)) == 1:
                    return f"{values[0] / scale:.{digits}f}"
                return f"{min(values) / scale:.{digits}f}–{max(values) / scale:.{digits}f}"

            delivered = ", ".join(str(r.get("unique_delivered")) for r in rows)
            rss = max(
                (r["broker_rss_max_bytes"] for r in rows if isinstance(r.get("broker_rss_max_bytes"), (int, float))),
                default=None,
            )
            cpu = [r["broker_cpu_mean_one_core"] for r in rows if isinstance(r.get("broker_cpu_mean_one_core"), (int, float))]
            gen_cpu = [r["generator_cpu_mean_one_core"] for r in rows if isinstance(r.get("generator_cpu_mean_one_core"), (int, float))]
            recv_cpu = [r["receiver_cpu_mean_one_core"] for r in rows if isinstance(r.get("receiver_cpu_mean_one_core"), (int, float))]
            verdict_text = ", ".join(str(r["verdict"]) for r in rows)
            headroom = ", ".join(
                f"{r.get('generator_within_60pct')}/{r.get('receiver_within_60pct')}"
                for r in rows
            )
            lines.append(
                f"| `{profile_name}` | {backend} | {len(rows)} ({verdict_text}) | "
                f"{delivered} | {rng('schedule_p99_ns')} | {rng('send_p99_ns')} | "
                f"{rng('publication_outcome_p99_ns')} | "
                f"{rng('delivery_after_send_p99_ns')} | "
                f"{f'{rss / 1048576:.2f}' if rss is not None else 'N/A'} | "
                f"{f'{sum(cpu) / len(cpu):.3f}' if cpu else 'N/A'} | "
                f"{'/'.join(f'{v:.2f}' for v in (gen_cpu or [float('nan')]))}/"
                f"{'/'.join(f'{v:.2f}' for v in (recv_cpu or [float('nan')]))} | "
                f"{headroom} |"
            )
    lines.append("")
    lines.append("## Semantic delta and outcome accounting (TEST-016 rubric)")
    lines.append("")
    lines.append(
        "| Axis | Classification | Rovqet Q0 | NATS Core 2.11.10 | Mosquitto 2.0.22 QoS0 | Effect on comparison |"
    )
    lines.append("|---|---|---|---|---|---|")
    for axis, entry in verdicts.get("semantic_delta", {}).get("axes", {}).items():
        lines.append(
            f"| {axis} | **{entry.get('classification')}** | {entry.get('rovqet')} | "
            f"{entry.get('nats')} | {entry.get('mqtt')} | {entry.get('effect')} |"
        )
    lines.append("")
    lines.append(
        "Outcome accounting comes from the independent raw journals: planned/attempted/"
        "sent/outcome counts, actual unique deliveries and payload bytes, missing/duplicate/"
        "corrupt/unexpected pairs, broker rejection/drop counters where exposed, and explicit "
        "UNKNOWN where not exposed. Missing counts are never replaced by zero. Rovqet broker "
        "`BROKER_METRICS`, NATS `/varz` and `/connz`, and the absence of native Mosquitto "
        "per-message counters are recorded per run in `result.json` and raw logs."
    )
    lines.append("")
    lines.append("## Resource slopes and headroom")
    lines.append("")
    lines.append(
        "Resources are sampled at 100 ms (process RSS/CPU/FD, loopback namespace counters) "
        "and broker-scoped sockets at 1 s. Per-run measurement-window summaries and whole-run "
        "fallback are both recorded; percentile values are per run and never averaged. "
        "The density pair (`density-1000` → `density-4096`) changes retained sessions while "
        "keeping active publishers/subscribers and the 50-offer trace identical, exposing "
        "session resource slopes; all other profiles are separate traces."
    )
    lines.append("")
    lines.append(
        "| Density pair backend/seed | Broker RSS 1000 MiB | Broker RSS 4096 MiB | "
        "Δ RSS B/session | Broker FD 1000 | Broker FD 4096 | Receiver RSS 1000 MiB | "
        "Receiver RSS 4096 MiB |"
    )
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|")
    by_run = {r["run_id"]: r for r in verdicts.get("runs", [])}
    seeds = sorted({r.get("seed") for r in verdicts.get("runs", [])})
    for backend in BACKENDS:
        for seed in seeds:
            low = by_run.get(f"density-1000-{backend}-s{seed}")
            high = by_run.get(f"density-4096-{backend}-s{seed}")
            if not low or not high:
                continue
            def broker_metric(row):
                value = row.get("resources_measurement_window", {})
                if not isinstance(value.get("broker"), dict):
                    value = row.get("resources", {})
                return value.get("broker", {})
            lo_b, hi_b = broker_metric(low), broker_metric(high)
            def recv_metric(row):
                value = row.get("resources_measurement_window", {})
                if not isinstance(value.get("receiver"), dict):
                    value = row.get("resources", {})
                return value.get("receiver", {})
            lo_r, hi_r = recv_metric(low), recv_metric(high)
            rss_lo, rss_hi = lo_b.get("rss_max_bytes"), hi_b.get("rss_max_bytes")
            fd_lo, fd_hi = lo_b.get("fd_max"), hi_b.get("fd_max")
            recv_lo, recv_hi = lo_r.get("rss_max_bytes"), hi_r.get("rss_max_bytes")
            slope = (
                f"{(rss_hi - rss_lo) / (4096 - 1000):.1f}"
                if isinstance(rss_lo, (int, float)) and isinstance(rss_hi, (int, float))
                else "UNKNOWN"
            )
            rss_lo_text = f"{rss_lo / 1048576:.2f}" if isinstance(rss_lo, (int, float)) else "UNKNOWN"
            rss_hi_text = f"{rss_hi / 1048576:.2f}" if isinstance(rss_hi, (int, float)) else "UNKNOWN"
            recv_lo_text = f"{recv_lo / 1048576:.2f}" if isinstance(recv_lo, (int, float)) else "UNKNOWN"
            recv_hi_text = f"{recv_hi / 1048576:.2f}" if isinstance(recv_hi, (int, float)) else "UNKNOWN"
            lines.append(
                f"| {backend} s{seed} | {rss_lo_text} | {rss_hi_text} | {slope} | "
                f"{fd_lo if fd_lo is not None else 'UNKNOWN'} | "
                f"{fd_hi if fd_hi is not None else 'UNKNOWN'} | "
                f"{recv_lo_text} | {recv_hi_text} |"
            )
    lines.append("")
    lines.append(
        "Generator/receiver CPU headroom is reported against 60% of one logical core per "
        "process; NIC headroom/utilization and exclusive attribution remain **UNKNOWN** "
        "because the accessible rig is loopback with shared namespaces. No H1/PERF claim "
        "is made."
    )
    lines.append("")
    lines.append("## Broker-native counters (not the independent oracle)")
    lines.append("")
    lines.append(
        "These are broker-reported counters retained for context; the independent raw "
        "journals are authoritative. Mosquitto 2.0.22 reports no native per-message "
        "admission/drop counters in this config, recorded explicitly as UNKNOWN."
    )
    lines.append("")
    lines.append("| Run | Broker status | Retained key counters |")
    lines.append("|---|---|---|")
    for result in verdicts.get("runs", []):
        metrics = result.get("broker_metrics", {})
        status = metrics.get("status", "UNKNOWN")
        if status == "AVAILABLE" and result.get("backend") == "rovqet":
            snap = metrics.get("snapshot", {})
            keys = (
                "offered", "admitted", "rejected", "dropped_overflow", "dropped_expired",
                "dropped_unsubscribed", "dropped_closed", "dropped_shutdown_ingress",
                "egress_rejected", "flow_rejected", "delivered", "delivered_bytes",
                "overload_transitions",
            )
            detail = ", ".join(f"{key}={snap.get(key)}" for key in keys if key in snap)
        elif status == "AVAILABLE" and result.get("backend") == "nats":
            varz = metrics.get("varz", {})
            connz = metrics.get("connz", {}) or {}
            keys = (
                "connections", "total_connections", "in_msgs", "out_msgs", "in_bytes",
                "out_bytes", "slow_consumers", "subscriptions",
            )
            detail = ", ".join(f"{key}={varz.get(key)}" for key in keys if key in varz)
            detail += (
                f", connz_num_connections={connz.get('num_connections')}, "
                f"connz_distinct_client_ids={connz.get('distinct_client_ids')}"
            )
        else:
            detail = metrics.get("reason", "UNAVAILABLE")
            if result.get("backend") == "nats":
                sockets_path = (
                    output / "runs" / result["run_id"] / "sockets.jsonl"
                )
                connz_rows = []
                if sockets_path.is_file():
                    for line in sockets_path.read_text(encoding="utf-8").splitlines():
                        row = json.loads(line)
                        item = row.get("nats_connz")
                        if isinstance(item, dict) and item.get("status") == "AVAILABLE":
                            connz_rows.append(item)
                if connz_rows:
                    max_distinct = max(item.get("distinct_client_ids") or 0 for item in connz_rows)
                    max_conn = max(item.get("num_connections") or 0 for item in connz_rows)
                    users = sorted({
                        user for item in connz_rows
                        for user in (item.get("authorized_users") or {})
                    })
                    detail += (
                        f"; raw /connz samples={len(connz_rows)} max_connections={max_conn} "
                        f"max_distinct_client_ids={max_distinct} authorized_users={users}"
                    )
                else:
                    detail += "; raw /connz samples unavailable"
        lines.append(f"| `{result['run_id']}` | {status} | {detail} |")
    lines.append("")
    lines.append(
        "Session validation: every run counts actual authenticated connection events "
        "(publishers, real subscribed recipients and idle sessions), verifies NATS "
        "server-issued distinct client IDs and Rovqet server principals, and verifies "
        "hold-sample retention equals the requested session set; raw `*.sessions.jsonl` "
        "files retain every connection identity."
    )
    lines.append("")
    lines.append("## Graphs")
    lines.append("")
    for name, title in [
        ("delivery_p99.svg", "Per-run delivery latency (tr−t2) p99 by profile/backend/seed"),
        ("publication_outcome_p99.svg", "Per-run publication outcome latency (ta−t2) p99; semantics differ"),
        ("broker_rss.svg", "Per-run broker RSS max by profile/backend/seed"),
        ("broker_cpu.svg", "Per-run broker CPU mean by profile/backend/seed"),
        ("client_headroom.svg", "Per-run generator/receiver CPU mean (% of one core)"),
        ("density_scaling.svg", "Density resource scaling: broker RSS/FD vs total sessions"),
    ]:
        if (output / "graphs" / name).is_file():
            lines.append(f"- `graphs/{name}` — {title}.")
    lines.append("")
    lines.append("## Limitations and non-claims")
    lines.append("")
    for limitation in manifest.get("limitations", []):
        lines.append(f"- {limitation}")
    lines.append("")
    lines.append("## Reproduce and verify")
    lines.append("")
    lines.append("```sh")
    lines.append("cargo build --release --locked -p rovqet-server -p rovqet-testkit")
    lines.append("go build -C benchmarks/m0c/mqtt -mod=readonly -o ../../../target/m0c-mqtt-client .")
    lines.append("go test -C benchmarks/m0c/mqtt -mod=readonly ./...")
    lines.append("python3 benchmarks/run_m0c_pilots.py --output <new-evidence-dir>")
    lines.append("python3 benchmarks/m0c_oracle.py verify --evidence-dir benchmarks/evidence/m0.1c-matched-pilots")
    lines.append("python3 -m unittest benchmarks.test_m0c_pilots -v")
    lines.append("python3 scripts/check_docs.py")
    lines.append("python3 scripts/check_requirements_matrix.py")
    lines.append("cargo fmt --all -- --check")
    lines.append("cargo check --workspace --locked")
    lines.append("```")
    lines.append("")
    lines.append(
        "The evidence-generation command and all per-run commands are recorded in "
        "`manifest.json`, `commands.json`, and each `runs/<run_id>/result.json`; "
        "`checksums.sha256` covers every raw and derived file. Re-running the runner "
        "requires a new output directory and never overwrites historical evidence."
    )
    lines.append("")
    lines.append("## Observed verification summary")
    lines.append("")
    lines.append(f"- Environment: `{env.get('platform')}`, kernel `{env.get('kernel')}`, "
                 f"logical CPUs `{env.get('logical_cpus')}`, CPU `{env.get('cpu_model')}`, "
                 f"governor `{env.get('cpu_governor_cpu0')}`.")
    lines.append(f"- Source commit: `{manifest['git']['head']}` (tracked clean: "
                 f"{manifest['git']['tracked_working_tree_clean']}).")
    lines.append(f"- Planned runs: {len(verdicts.get('runs', []))}; complete: "
                 f"{sum(1 for r in verdicts.get('runs', []) if r.get('status') == 'COMPLETE')}; "
                 f"checks: {json.dumps(verdicts.get('checks', {}), sort_keys=True)}.")
    lines.append("")
    (output / "REPORT.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def run_eligibility(output: Path, args: argparse.Namespace) -> int:
    if output.exists() and any(output.iterdir()):
        print(f"refusing to overwrite non-empty output: {output}", file=sys.stderr)
        return 1
    output.mkdir(parents=True)
    work_root = Path("/tmp/opencode") / f"m0c-eligibility-{os.getpid()}"
    work_root.mkdir(parents=True, exist_ok=False)
    os.chmod(work_root, 0o755)
    try:
        verify_runtime_pins(args)
        build_commands = build_binaries(args)
        env = rig_environment()
        passwd_bytes = generate_passwd_bytes(work_root)
        profile = {
            "family": "eligibility",
            "publishers": 1,
            "recipients": 1,
            "idle_connections": 9998,
            "messages": 1,
            "rate": 1,
            "payload_bytes": 256,
            "drain_ms": 1500,
        }
        run_dir = output / "runs" / "mosquitto-10000-eligibility"
        result = execute_run(
            profile_name="mosquitto-10000-eligibility",
            profile=profile,
            seed=42,
            backend="mqtt",
            run_dir=run_dir,
            order_index=0,
            env=env,
            args=args,
            work_root=work_root,
            passwd_bytes=passwd_bytes,
            max_connections_override=20000,
        )
        manifest = {
            "schema": "m0c-mosquitto-eligibility-v1",
            "generated_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
            "scope": "Pinned Mosquitto eligibility probe (>=10,000 authenticated sessions + planned fan-out); not comparative evidence",
            "git": git_state(),
            "pins": verify_runtime_pins(args),
            "build": build_commands,
            "environment": env,
            "probe": {
                "profile": profile,
                "total_sessions": 10000,
                "max_connections": 20000,
                "fanout_recipients": 1,
                "planned_fanout_max_in_campaign": 100,
                "result_status": result.get("status"),
                "verdict": result.get("verdict"),
                "sessions": result.get("sessions", {}).get("counts"),
                "commands": result.get("commands"),
            },
        }
        (output / "manifest.json").write_text(
            json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        write_checksums(output)
        # The generic verifier expects verdicts.json; eligibility archive has its own manifest.
        print(json.dumps({"probe": manifest["probe"], "output": str(output)}, indent=2, sort_keys=True))
        return 0 if result.get("status") == "COMPLETE" else 2
    finally:
        shutil.rmtree(work_root, ignore_errors=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--passport", type=Path, default=ROOT / "benchmarks/m0c-passport.json")
    parser.add_argument("--profiles", type=Path, default=ROOT / "benchmarks/m0c-profiles.json")
    parser.add_argument("--nats-server", type=Path, default=Path("/tmp/rovqet-nats-server-2.11.10"))
    parser.add_argument("--run-timeout", type=float, default=180.0)
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--eligibility-only", action="store_true")
    args = parser.parse_args()
    if args.eligibility_only:
        return run_eligibility(args.output, args)
    output = args.output.resolve()
    if output.exists() and any(output.iterdir()):
        print(f"refusing to overwrite non-empty evidence output: {output}", file=sys.stderr)
        return 1
    profiles_path = args.profiles.resolve()
    profiles = load_profiles(profiles_path)
    passport_path = args.passport.resolve()
    passport = validate_passport(passport_path, profiles_path, profiles)
    pins_info = verify_runtime_pins(args)
    git_before = git_state()
    if not git_before["tracked_working_tree_clean"]:
        print("refusing canonical run with a dirty tracked working tree", file=sys.stderr)
        return 1
    environment = rig_environment()
    build_commands = build_binaries(args)
    output.mkdir(parents=True, exist_ok=True)
    (output / "campaign_passport.json").write_bytes(passport_path.read_bytes())
    (output / "profiles.json").write_bytes(profiles_path.read_bytes())
    binaries = []
    for rel in (
        "target/release/rovqet", "target/release/m0c-client",
        "target/release/m0b-control", "target/m0c-mqtt-client",
    ):
        binaries.append({"path": rel, "sha256": sha256_file(ROOT / rel)})
    work_root = Path("/tmp/opencode") / f"m0c-runner-{os.getpid()}"
    work_root.mkdir(parents=True, exist_ok=False)
    os.chmod(work_root, 0o755)
    mount_root = work_root / "mounts"
    mount_root.mkdir(parents=True, exist_ok=False)
    os.chmod(mount_root, 0o755)
    commands = {
        "build": build_commands,
        "install_nats": "python3 benchmarks/install_nats.py --output /tmp/rovqet-nats-server-2.11.10",
        "generate_ephemeral_auth_file": (
            "docker run --rm -v <temp>:/work --entrypoint mosquitto_passwd "
            f"{MOSQUITTO_IMAGE} -b -c /work/passwd <dev-user> <dev-password>"
        ),
        "runs": {},
    }
    manifest = {
        "schema": "m0.1c-evidence-v1",
        "campaign": "m0.1c-matched-pilots",
        "generated_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "scope": (
            "M0.1c exploratory matched Rovqet/NATS Core/Mosquitto pilots; not H1, "
            "PERF/VAL-01, TEST-016 final audit, capacity validation or ADR winner"
        ),
        "git": git_before,
        "pins": pins_info,
        "passport": {
            "path": str(passport_path.relative_to(ROOT))
            if passport_path.is_relative_to(ROOT) else str(passport_path),
            "sha256": sha256_file(passport_path),
        },
        "profiles": profiles["profiles"],
        "profiles_file": str(profiles_path.relative_to(ROOT))
        if profiles_path.is_relative_to(ROOT) else str(profiles_path),
        "profiles_sha256": sha256_file(profiles_path),
        "binaries": binaries,
        "tooling": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "kernel": platform.release(),
            "rustc": subprocess.run(["rustc", "--version"], capture_output=True, text=True).stdout.strip(),
            "cargo": subprocess.run(["cargo", "--version"], capture_output=True, text=True).stdout.strip(),
            "go": subprocess.run(["go", "version"], capture_output=True, text=True).stdout.strip(),
            "docker": subprocess.run(["docker", "--version"], capture_output=True, text=True).stdout.strip(),
        },
        "measurement_scope": {
            "held_out_validation_points_run": False,
            "frozen_capacity_model_changed": False,
            "frozen_methodology_changed": False,
            "production_broker_behavior_changed": False,
            "historical_srv0_numbers_pooled": False,
            "comparative_runs": len(passport["run_plan"]),
        },
        "limitations": [
            "Single-host loopback accessible rig; shared host namespaces and Docker host networking, not a separate-generator H1 lab.",
            "Two exploratory seeds per profile/backend; not the five-block VAL-01 final rule or H1 PERF qualification.",
            "Plaintext development/static authentication on isolated loopback only; no TLS/JWT/ACL or multi-host failure-domain claim.",
            "Physical NIC utilization/headroom and exclusive socket/namespace attribution are UNKNOWN (loopback has no link speed; /proc counters are namespace aggregates).",
            "Mosquitto 2.0.22 exposes no native per-message admission/drop counters in this config; broker summary counters are UNKNOWN and independent raw receipts are authoritative.",
            "Rovqet/ NATS/Mosquitto publication outcomes are not equivalent (ADMITTED vs local PublishedUnconfirmed); publication ACK latency is not comparable and no VAL-01 PASS is claimed.",
            "MQTT QoS0 is clean-session non-persistent; no Q1/Q2 durability pilot is included in M0.1c (historical D-series remains separate).",
            "No held-out validation point V1..V5 or H1 run was executed; no ADR winner was selected.",
        ],
        "generator_command": "python3 benchmarks/run_m0c_pilots.py",
        "run_plan": passport["run_plan"],
        "runs": [],
    }
    if passport.get("adapter_version_delta"):
        manifest["adapter_version_delta"] = passport["adapter_version_delta"]
    results: list[dict[str, Any]] = []
    try:
        passwd_bytes = generate_passwd_bytes(work_root)
        manifest["ephemeral_mount_digest"] = hashlib.sha256(passwd_bytes).hexdigest()
        (output / "environment.json").write_text(
            json.dumps(environment, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        for order_index, item in enumerate(passport["run_plan"]):
            profile_name = item["profile"]
            backend = item["backend"]
            seed = item["seed"]
            profile = profiles["profiles"][profile_name]
            run_id = f"{profile_name}-{backend}-s{seed}"
            run_dir = output / "runs" / run_id
            result = execute_run(
                profile_name=profile_name,
                profile=profile,
                seed=seed,
                backend=backend,
                run_dir=run_dir,
                order_index=order_index,
                env=environment,
                args=args,
                work_root=work_root,
                passwd_bytes=passwd_bytes,
            )
            results.append(result)
            manifest["runs"].append({
                "run_id": run_id,
                "profile": profile_name,
                "family": profile["family"],
                "backend": backend,
                "seed": seed,
                "order_index": order_index,
                "status": result.get("status"),
                "verdict": result.get("verdict"),
                "wall_seconds": result.get("wall_seconds"),
                "raw_dir": f"runs/{run_id}",
            })
            (output / "manifest.json").write_text(
                json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
            )
            print(
                f"[{order_index + 1}/{len(passport['run_plan'])}] {run_id}: "
                f"{result.get('status')} verdict={result.get('verdict')} "
                f"({result.get('wall_seconds', 0):.2f}s)",
                flush=True,
            )
        verdicts = build_verdicts(
            output, results, passport, passport_path, profiles_path
        )
        (output / "verdicts.json").write_text(
            json.dumps(verdicts, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        (output / "semantic-delta.json").write_text(
            json.dumps(passport.get("semantic_delta", {}), indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        for result in results:
            commands["runs"][result["run_id"]] = result.get("commands", {})
        (output / "commands.json").write_text(
            json.dumps(commands, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        manifest["completed_utc"] = dt.datetime.now(dt.timezone.utc).isoformat()
        manifest["status"] = verdicts["status"]
        manifest["checks"] = verdicts["checks"]
        (output / "manifest.json").write_text(
            json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        import m0c_plot  # noqa: E402
        m0c_plot.render(output, verdicts)
        write_report(output, verdicts, manifest, environment)
        write_checksums(output)
        ok, problems = m0c_oracle.verify_evidence(output)
        if not ok:
            print("generated evidence failed self-verification:", file=sys.stderr)
            for problem in problems:
                print(" -", problem, file=sys.stderr)
            return 1
        print(json.dumps({
            "status": verdicts["status"],
            "runs": len(results),
            "complete": sum(1 for r in results if r.get("status") == "COMPLETE"),
            "pass": sum(1 for r in results if r.get("verdict") == "PASS"),
            "output": str(output),
        }, indent=2, sort_keys=True))
        return 0 if verdicts["status"] == "PASS" else 1
    finally:
        shutil.rmtree(work_root, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
