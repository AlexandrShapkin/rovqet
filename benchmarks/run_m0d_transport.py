#!/usr/bin/env python3
"""Run the isolated M0.1d TCP/TLS 1.3 and QUIC transport spike.

The campaign passport is frozen and verified before any run. Every planned run
executes in its own unprivileged user+network namespace (unshare -Urn) with only
that namespace's loopback qdisc optionally impaired; shared host/VPN/physical
networking is never touched. All attempts, failures and raw journals are
preserved. Unsupported/inaccessible scenarios are explicit NOT_RUN.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import platform
import re
import shutil
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
ROOT = SCRIPT_DIR.parent
sys.path.insert(0, str(SCRIPT_DIR))
import m0d_oracle as oracle  # noqa: E402
import m0d_plot as plot  # noqa: E402

BIN_DEFAULT = ROOT / "target/release/m0d-transport"
DEFAULT_PROFILES = ROOT / "benchmarks/m0d-profiles.json"
DEFAULT_PASSPORT = ROOT / "benchmarks/m0d-passport.json"
DEFAULT_PKI = Path("/tmp/opencode/m0d-pki")


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def display_path(path: Path) -> str:
    return str(path.relative_to(ROOT)) if path.is_relative_to(ROOT) else str(path)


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
        "branch": git("rev-parse", "--abbrev-ref", "HEAD"),
        "status_short": git("status", "--short"),
        "dirty": bool(git("status", "--porcelain")),
    }


def pki_hashes(pki_dir: Path) -> dict[str, str]:
    server_cert = pki_dir / "server.pem"
    server_key = pki_dir / "server.key"
    ca_cert = pki_dir / "ca.pem"
    for path in (server_cert, server_key, ca_cert):
        if not path.is_file():
            raise RuntimeError(f"missing PKI file {path}")
    pub = subprocess.run(
        ["openssl", "pkey", "-in", str(server_key), "-pubout"],
        capture_output=True,
        check=True,
    )
    cert_pub = subprocess.run(
        ["openssl", "x509", "-in", str(server_cert), "-pubkey", "-noout"],
        capture_output=True,
        check=True,
    )
    if pub.stdout.strip() != cert_pub.stdout.strip():
        raise RuntimeError("server key does not match server certificate")
    return {
        "server_cert_sha256": sha256_file(server_cert),
        "ca_cert_sha256": sha256_file(ca_cert),
        "server_public_key_pem_sha256": hashlib.sha256(pub.stdout).hexdigest(),
    }


def build_tc_command(impairment: dict[str, Any]) -> list[str] | None:
    qdisc = impairment.get("qdisc", "none")
    if qdisc == "none":
        return None
    if qdisc != "netem":
        raise ValueError(f"unsupported qdisc {qdisc}")
    parts = ["tc", "qdisc", "replace", "dev", "lo", "root", "netem", "limit", "10000"]
    loss = impairment.get("loss_percent")
    if loss is not None:
        parts += ["loss", f"{float(loss):g}%"]
    delay = impairment.get("delay_ms")
    if delay:
        parts += ["delay", f"{delay}ms"]
        jitter = impairment.get("jitter_ms")
        if jitter:
            parts += [f"{jitter}ms"]
    rate = impairment.get("rate_mbps")
    if rate:
        parts += ["rate", f"{rate}mbit"]
    return parts


def read_proc_stat(pid: int) -> dict[str, int] | None:
    try:
        stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
    except OSError:
        return None
    end = stat.rfind(")")
    if end < 0:
        return None
    rest = stat[end + 1:].split()
    if len(rest) < 20:
        return None
    try:
        return {
            "cpu_user_ticks": int(rest[11]),
            "cpu_system_ticks": int(rest[12]),
            "process_starttime_ticks": int(rest[19]),
        }
    except ValueError:
        return None


def read_proc_status(pid: int) -> dict[str, int]:
    values: dict[str, int] = {}
    try:
        text = Path(f"/proc/{pid}/status").read_text(encoding="utf-8")
    except OSError:
        return values
    for line in text.splitlines():
        for key, label in (("VmRSS:", "rss_kb"), ("VmHWM:", "vmhwm_kb"), ("Threads:", "threads")):
            if line.startswith(key):
                parts = line.split()
                if len(parts) >= 2:
                    try:
                        values[label] = int(parts[1])
                    except ValueError:
                        pass
    try:
        values["fd_count"] = len(os.listdir(f"/proc/{pid}/fd"))
    except OSError:
        values["fd_count"] = 0
    return values


def read_lo_dev() -> dict[str, int]:
    return oracle.parse_lo_dev(Path("/proc/net/dev").read_text(encoding="utf-8"))


def read_text_optional(path: str) -> str:
    try:
        return Path(path).read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""


def wait_ready(path: Path, proc: subprocess.Popen, timeout_s: float) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if path.exists():
            data = json.loads(path.read_text(encoding="utf-8"))
            return data
        if proc.poll() is not None:
            raise RuntimeError(f"process {proc.pid} exited {proc.returncode} before ready")
        time.sleep(0.01)
    raise RuntimeError(f"ready timeout for {path}")


def wait_proc(proc: subprocess.Popen, timeout_s: float) -> tuple[int, bool]:
    try:
        return proc.wait(timeout=timeout_s), False
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)
        return proc.returncode, True


def control_stop(port: int) -> str:
    try:
        sock = socket.create_connection(("127.0.0.1", port), timeout=3)
        sock.sendall(b"S" + struct.pack(">I", 0))
        sock.settimeout(3)
        try:
            sock.recv(5)
        except OSError:
            pass
        sock.close()
        return "sent"
    except OSError as exc:
        return f"error: {exc}"


def spawn_role(
    role: str,
    cmd: list[str],
    out_dir: Path,
    procs: dict[str, subprocess.Popen],
    stderr_files: dict[str, Any],
) -> subprocess.Popen:
    stderr_path = out_dir / f"{role}.stderr"
    stdout_path = out_dir / f"{role}.stdout"
    stderr = open(stderr_path, "wb")
    stdout = open(stdout_path, "wb")
    stderr_files[role] = (stderr, stdout)
    proc = subprocess.Popen(cmd, cwd=ROOT, stdout=stdout, stderr=stderr)
    procs[role] = proc
    return proc


def single_run(spec_path: Path) -> int:
    spec = json.loads(spec_path.read_text(encoding="utf-8"))
    out_dir = Path(spec["out_dir"])
    out_dir.mkdir(parents=True, exist_ok=True)
    config = spec["config"]
    pki_dir = Path(spec["pki_dir"])
    binary = str(spec["binary"])
    config_path = out_dir / "config.json"
    config_path.write_text(json.dumps(config, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    impairment = spec.get("impairment", {"qdisc": "none"})
    tc_cmd = build_tc_command(impairment)
    errors: list[str] = []
    commands: dict[str, list[str]] = {}
    exit_codes: dict[str, int] = {}
    timed_out: dict[str, bool] = {}
    procs: dict[str, subprocess.Popen] = {}
    stderr_files: dict[str, Any] = {}
    phase_cpu: dict[str, list[dict[str, Any]]] = {}
    runner_origin = time.monotonic_ns()
    clk_tck = int(os.sysconf("SC_CLK_TCK"))
    page_size = int(os.sysconf("SC_PAGE_SIZE"))
    lo_before = read_lo_dev()
    sock_before = read_text_optional("/proc/net/sockstat")
    snmp_before = read_text_optional("/proc/net/snmp")
    qdisc_before = subprocess.run(
        ["tc", "-s", "qdisc", "show", "dev", "lo"], capture_output=True, text=True
    ).stdout
    subprocess.run(["ip", "link", "set", "lo", "up"], check=True, capture_output=True)
    qdisc_applied = False
    if tc_cmd is not None:
        res = subprocess.run(tc_cmd, capture_output=True, text=True)
        if res.returncode != 0:
            errors.append(f"tc failed: {res.stderr.strip()}")
        else:
            qdisc_applied = True
    qdisc_after_apply = subprocess.run(
        ["tc", "-s", "qdisc", "show", "dev", "lo"], capture_output=True, text=True
    ).stdout

    stop_event = threading.Event()
    samples: list[dict[str, Any]] = []
    samples_lock = threading.Lock()

    def sample_loop() -> None:
        while not stop_event.is_set():
            t_ns = time.monotonic_ns() - runner_origin
            current = list(procs.items())
            for role, proc in current:
                if proc.poll() is not None:
                    continue
                stat = read_proc_stat(proc.pid)
                if stat is None:
                    continue
                status = read_proc_status(proc.pid)
                sample = {
                    "t_ns": t_ns,
                    "pid": proc.pid,
                    "role": role,
                    **stat,
                    "rss_kb": status.get("rss_kb", 0),
                    "vmhwm_kb": status.get("vmhwm_kb", 0),
                    "threads": status.get("threads", 0),
                    "fd_count": status.get("fd_count", 0),
                }
                with samples_lock:
                    samples.append(sample)
            time.sleep(0.05)

    sampler = threading.Thread(target=sample_loop, daemon=True)
    sampler.start()
    server_ready: dict[str, Any] = {}
    receiver_ready: dict[str, Any] = {}
    live_socket_snapshots: list[dict[str, Any]] = []

    def capture_socket_memory(phase: str) -> None:
        roles = {
            role: proc.pid for role, proc in procs.items()
            if proc.poll() is None
        }
        addr = server_ready.get("addr")
        data_port = int(addr.rsplit(":", 1)[1]) if isinstance(addr, str) else None
        checkpoint = {
            "phase": phase,
            "at_t_ns": time.monotonic_ns() - runner_origin,
            "roles": roles,
            "data_port": data_port,
        }
        for key, command in (
            ("ss_tcp", ["ss", "-tinmp"]),
            ("ss_udp", ["ss", "-uanmp"]),
        ):
            try:
                observed = subprocess.run(command, capture_output=True, text=True, timeout=10)
                checkpoint[key] = {
                    "command": command,
                    "returncode": observed.returncode,
                    "stdout": observed.stdout,
                    "stderr": observed.stderr,
                }
                if observed.returncode != 0:
                    errors.append(f"socket memory {key} failed: {observed.stderr.strip()}")
            except Exception as exc:
                checkpoint[key] = {
                    "command": command,
                    "returncode": -1,
                    "stdout": "",
                    "stderr": str(exc),
                }
                errors.append(f"socket memory {key} exception: {exc}")
        live_socket_snapshots.append(checkpoint)

    try:
        cert = str(pki_dir / "server.pem")
        key = str(pki_dir / "server.key")
        ca = str(pki_dir / "ca.pem")
        family = config["address_family"]
        bind = "127.0.0.1:0" if family == "ipv4" else "[::1]:0"
        server_cmd = [
            binary, "server", "--config", str(config_path),
            "--journal", str(out_dir / "server.jsonl"),
            "--ready", str(out_dir / "server.ready"),
            "--bind", bind, "--cert", cert, "--key", key,
        ]
        commands["server"] = server_cmd
        server = spawn_role("server", server_cmd, out_dir, procs, stderr_files)
        server_ready = wait_ready(out_dir / "server.ready", server, 20.0)
        addr = server_ready["addr"]
        mode = config["mode"]
        if mode == "idle":
            recv_cmd = [
                binary, "receiver", "--config", str(config_path),
                "--journal", str(out_dir / "receiver.jsonl"),
                "--ready", str(out_dir / "receiver.ready"),
                "--server-addr", addr, "--ca", ca,
            ]
            commands["receiver"] = recv_cmd
            receiver = spawn_role("receiver", recv_cmd, out_dir, procs, stderr_files)
            receiver_ready = wait_ready(out_dir / "receiver.ready", receiver, 60.0)
            if "error" in receiver_ready:
                errors.append(f"receiver ready error: {receiver_ready['error']}")
            if receiver.poll() is None:
                stat = read_proc_stat(receiver.pid)
                if stat:
                    phase_cpu.setdefault("receiver", []).append({"phase": "ready", **stat})
            if server.poll() is None:
                stat = read_proc_stat(server.pid)
                if stat:
                    phase_cpu.setdefault("server", []).append({"phase": "ready", **stat})
            time.sleep(config["drain_ms"] / 1000.0)
            if receiver.poll() is None:
                stat = read_proc_stat(receiver.pid)
                if stat:
                    phase_cpu.setdefault("receiver", []).append({"phase": "before_stop", **stat})
            capture_socket_memory("live_before_stop")
            if "control_port" in receiver_ready:
                commands["receiver_stop"] = ["control_stop", str(receiver_ready["control_port"])]
                control_stop(int(receiver_ready["control_port"]))
            rc, to = wait_proc(receiver, 5.0)
            exit_codes["receiver"] = rc
            timed_out["receiver"] = to
            if server.poll() is None:
                stat = read_proc_stat(server.pid)
                if stat:
                    phase_cpu.setdefault("server", []).append({"phase": "before_stop", **stat})
            commands["server_stop"] = ["control_stop", str(server_ready["control_port"])]
            control_stop(int(server_ready["control_port"]))
            rc, to = wait_proc(server, 5.0)
            exit_codes["server"] = rc
            timed_out["server"] = to
        elif mode in ("workload", "mobility"):
            recv_cmd = [
                binary, "receiver", "--config", str(config_path),
                "--journal", str(out_dir / "receiver.jsonl"),
                "--ready", str(out_dir / "receiver.ready"),
                "--server-addr", addr, "--ca", ca,
            ]
            commands["receiver"] = recv_cmd
            receiver = spawn_role("receiver", recv_cmd, out_dir, procs, stderr_files)
            receiver_ready = wait_ready(out_dir / "receiver.ready", receiver, 60.0)
            if "error" in receiver_ready:
                errors.append(f"receiver ready error: {receiver_ready['error']}")
            else:
                if receiver.poll() is None:
                    stat = read_proc_stat(receiver.pid)
                    if stat:
                        phase_cpu.setdefault("receiver", []).append({"phase": "ready", **stat})
                if server.poll() is None:
                    stat = read_proc_stat(server.pid)
                    if stat:
                        phase_cpu.setdefault("server", []).append({"phase": "ready", **stat})
                gen_cmd = [
                    binary, "generator", "--config", str(config_path),
                    "--journal", str(out_dir / "generator.jsonl"),
                    "--server-addr", addr,
                    "--receiver-ready", str(out_dir / "receiver.ready"), "--ca", ca,
                ]
                commands["generator"] = gen_cmd
                generator = spawn_role("generator", gen_cmd, out_dir, procs, stderr_files)
                rc, to = wait_proc(generator, spec.get("generator_timeout_s", 90.0))
                exit_codes["generator"] = rc
                timed_out["generator"] = to
                if generator.poll() is None:
                    stat = read_proc_stat(generator.pid)
                    if stat:
                        phase_cpu.setdefault("generator", []).append({"phase": "after", **stat})
                if receiver.poll() is None:
                    stat = read_proc_stat(receiver.pid)
                    if stat:
                        phase_cpu.setdefault("receiver", []).append({"phase": "before_stop", **stat})
                if server.poll() is None:
                    stat = read_proc_stat(server.pid)
                    if stat:
                        phase_cpu.setdefault("server", []).append({"phase": "before_stop", **stat})
            capture_socket_memory("live_before_stop")
            if "control_port" in receiver_ready:
                commands["receiver_stop"] = ["control_stop", str(receiver_ready["control_port"])]
                control_stop(int(receiver_ready["control_port"]))
            rc, to = wait_proc(receiver, 5.0)
            exit_codes["receiver"] = rc
            timed_out["receiver"] = to
            commands["server_stop"] = ["control_stop", str(server_ready["control_port"])]
            control_stop(int(server_ready["control_port"]))
            rc, to = wait_proc(server, 5.0)
            exit_codes["server"] = rc
            timed_out["server"] = to
        elif mode in ("reconnect", "boundary"):
            journal_name = "reconnect.jsonl" if mode == "reconnect" else "boundary.jsonl"
            client_cmd = [
                binary, mode, "--config", str(config_path),
                "--journal", str(out_dir / journal_name),
                "--server-addr", addr, "--ca", ca,
            ]
            commands[mode] = client_cmd
            client = spawn_role(mode, client_cmd, out_dir, procs, stderr_files)
            rc, to = wait_proc(client, spec.get("client_timeout_s", 60.0))
            exit_codes[mode] = rc
            timed_out[mode] = to
            if server.poll() is None:
                stat = read_proc_stat(server.pid)
                if stat:
                    phase_cpu.setdefault("server", []).append({"phase": "before_stop", **stat})
            commands["server_stop"] = ["control_stop", str(server_ready["control_port"])]
            control_stop(int(server_ready["control_port"]))
            rc, to = wait_proc(server, 5.0)
            exit_codes["server"] = rc
            timed_out["server"] = to
        else:
            errors.append(f"unknown mode {mode}")
    except Exception as exc:
        errors.append(f"orchestration exception: {exc}")
    finally:
        stop_event.set()
        sampler.join(timeout=2.0)
        for role, proc in list(procs.items()):
            if proc.poll() is None:
                proc.kill()
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    pass
                exit_codes.setdefault(role, proc.returncode if proc.returncode is not None else -9)
        for files in stderr_files.values():
            for f in files:
                try:
                    f.close()
                except Exception:
                    pass
        lo_after = read_lo_dev()
        sock_after = read_text_optional("/proc/net/sockstat")
        snmp_after = read_text_optional("/proc/net/snmp")
        qdisc_after = subprocess.run(
            ["tc", "-s", "qdisc", "show", "dev", "lo"], capture_output=True, text=True
        ).stdout
        if (out_dir / "resources.jsonl").exists():
            (out_dir / "resources.jsonl").unlink()
        with open(out_dir / "resources.jsonl", "w", encoding="utf-8") as fh:
            for sample in samples:
                fh.write(json.dumps(sample, sort_keys=True) + "\n")
        if mode in ("idle", "workload", "mobility"):
            live_socket_memory = {
                "schema": "m0d-live-socket-memory-v1",
                "availability": "MEASURED",
                "checkpoints": live_socket_snapshots,
                "note": (
                    "raw ss socket diagnostics captured inside the isolated namespace while "
                    "receiver and server sessions were live, immediately before clean stop; "
                    "/proc/net/sockstat mem counters are host-global context only"
                ),
            }
        else:
            live_socket_memory = {
                "schema": "m0d-live-socket-memory-v1",
                "availability": "NOT_APPLICABLE",
                "checkpoints": [],
                "note": (
                    f"mode {mode} has no live session checkpoint in this orchestration; "
                    "per-connection resource metric applies to idle/workload/mobility profiles"
                ),
            }
        network = {
            "qdisc_command": tc_cmd,
            "qdisc_applied": qdisc_applied,
            "qdisc_before": qdisc_before,
            "qdisc_after_apply": qdisc_after_apply,
            "qdisc_after": qdisc_after,
            "lo_before": lo_before,
            "lo_after": lo_after,
            "sockstat_before": sock_before,
            "sockstat_after": sock_after,
            "snmp_before": snmp_before,
            "snmp_after": snmp_after,
            "live_socket_memory": live_socket_memory,
            "clk_tck": clk_tck,
            "page_size": page_size,
            "isolation": "unshare -Urn user+network namespace loopback only",
            "impairment": impairment,
        }
        (out_dir / "network.json").write_text(json.dumps(network, indent=1, sort_keys=True) + "\n", encoding="utf-8")
        orchestration_ok = (
            not errors
            and exit_codes
            and all(rc == 0 for rc in exit_codes.values())
            and not any(timed_out.values())
        )
        result = {
            "orchestration_completed": True,
            "orchestration_ok": bool(orchestration_ok),
            "errors": errors,
            "exit_codes": exit_codes,
            "timed_out": timed_out,
            "commands": commands,
            "server_ready": server_ready,
            "receiver_ready": receiver_ready,
            "phase_cpu": phase_cpu,
            "block": spec.get("block"),
            "seed": config.get("seed"),
            "profile": config.get("profile"),
            "transport": config.get("transport"),
            "mode": config.get("mode"),
            "duration_ns": time.monotonic_ns() - runner_origin,
        }
        (out_dir / "result.json").write_text(json.dumps(result, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    return 0


def load_profiles(path: Path) -> tuple[dict[str, Any], str]:
    raw = path.read_bytes()
    doc = json.loads(raw)
    return doc, hashlib.sha256(raw).hexdigest()


def expand_profile(
    profiles_doc: dict[str, Any],
    profile_name: str,
    transport: str,
    seed: int,
    block: int,
) -> dict[str, Any]:
    profile = profiles_doc["profiles"][profile_name]
    cfg = dict(profiles_doc["defaults"])
    for key, value in profile.items():
        if key in ("transports", "blocks", "impairment"):
            continue
        cfg[key] = value
    cfg.pop("impairment", None)
    cfg["run"] = f"m0d-{profile_name}-{transport}-b{block}-s{seed}"
    cfg["profile"] = profile_name
    cfg["transport"] = transport
    cfg["seed"] = seed
    return cfg


def expected_run_plan(profiles_doc: dict[str, Any], seeds: list[int]) -> list[dict[str, Any]]:
    plan: list[dict[str, Any]] = []
    index = 0
    profile_order = list(profiles_doc["profiles"].keys())
    for profile_index, profile_name in enumerate(profile_order):
        profile = profiles_doc["profiles"][profile_name]
        transports = list(profile["transports"])
        blocks = int(profile["blocks"])
        for block in range(blocks):
            ordered = list(transports)
            if len(ordered) > 1 and (profile_index + block) % 2 == 1:
                ordered = list(reversed(ordered))
            for transport in ordered:
                plan.append({
                    "index": index,
                    "profile": profile_name,
                    "transport": transport,
                    "block": block,
                    "seed": seeds[block % len(seeds)],
                })
                index += 1
    return plan


def semantic_delta() -> dict[str, Any]:
    return {
        "schema_version": 1,
        "axes": {
            "application_payload_identity": {
                "classification": "EQUIVALENT",
                "effect": "Both reliable transports carry the same bounded frame codec and deterministic M0.1b payload identity/digest; receiver validates full payload against seed-derived digest.",
            },
            "subscription_and_real_fanout": {
                "classification": "EQUIVALENT",
                "effect": "Every subscriber and publisher is a separate authenticated network session; broker relay fan-out uses the same subscription registry and bounded queue logic.",
            },
            "security": {
                "classification": "EQUIVALENT_LIMITED",
                "effect": "TLS 1.3 enforced on both; TCP uses rustls server certificate validation, QUIC uses rustls TLS 1.3 in QUIC. Test PKI only; no mTLS/JWT/ACL/0-RTT; production identity deferred.",
            },
            "send_completion_and_receipt": {
                "classification": "LIMITED",
                "effect": "Both journal distinct schedule/attempt/send invocation/observable logical send completion/publication outcome/complete payload receipt. Observable send completion is transport-adapter write + flush acceptance, not remote receipt; QUIC stream completion can reflect flow-control acceptance.",
            },
            "publication_outcome": {
                "classification": "LIMITED",
                "effect": "Reliable streams carry an explicit broker admission ACK after bounded queue reservation; QUIC DATAGRAM has no acknowledgement and journals publication outcome as explicit UNKNOWN.",
            },
            "delivery_guarantee": {
                "classification": "UNSUPPORTED",
                "effect": "Reliable TCP/TLS and QUIC streams owe complete expected delivery of admitted fan-out; QUIC DATAGRAM is an unreliable separate series where missing datagrams are observations, never reliable delivery.",
            },
            "streams_flow_control": {
                "classification": "LIMITED",
                "effect": "QUIC configures bounded bidi/uni streams and send/receive flow-control windows (including a bounded stream-limit boundary run); TCP/TLS configures bounded frame size, queue depth and socket buffers, with no per-stream limit.",
            },
            "mobility": {
                "classification": "UNSUPPORTED",
                "effect": "QUIC mobility run rebinds the client UDP endpoint and verifies server path migration and continued delivery on the same connection; TCP/TLS connection migration is UNSUPPORTED (tuple change requires reconnect, measured separately).",
            },
            "nat_traversal": {
                "classification": "UNKNOWN",
                "effect": "No NAT device or external/mobile network exists in the isolated loopback rig; transport-level NAT traversal/mapping is NOT_RUN and not inferred from local endpoint rebind.",
            },
            "q1_q2_durability_ack": {
                "classification": "UNSUPPORTED",
                "effect": "M0.1d is Q0 transport only; no durability, quorum, consumer ACK, replay or retention claims.",
            },
        },
        "not_run": [
            {
                "scenario": "nat_device_traversal",
                "status": "NOT_RUN",
                "blocker": "Isolated unprivileged netns loopback has no NAT/firewall device; shared host/VPN/live network changes are prohibited.",
            },
            {
                "scenario": "mobile_radio_handover",
                "status": "NOT_RUN",
                "blocker": "No cellular/mobile interface in the isolated rig; physical networking untouched.",
            },
            {
                "scenario": "tcp_tls_connection_migration",
                "status": "UNSUPPORTED",
                "blocker": "TCP/TLS 4-tuple does not support connection migration; reconnect profile measures re-establishment instead.",
            },
            {
                "scenario": "production_identity_jwt_acl_mtls",
                "status": "NOT_RUN",
                "blocker": "Prototype transport spike uses test CA server-auth TLS 1.3 only; production identity/ACL/mTLS deferred.",
            },
            {
                "scenario": "h1_multi_host_separate_generator",
                "status": "NOT_RUN",
                "blocker": "Single-host isolated loopback rig; H1 separate-generator conditions and physical NIC utilization are UNKNOWN.",
            },
            {
                "scenario": "capacity_model_heldout_V1_V5",
                "status": "NOT_RUN",
                "blocker": "Frozen capacity-model validation points preserved untouched; not executed by M0.1d.",
            },
            {
                "scenario": "quic_0rtt",
                "status": "NOT_RUN",
                "blocker": "0-RTT application writes are prohibited by contract and disabled in rustls configuration.",
            },
        ],
    }


def create_passport(
    profiles_doc: dict[str, Any],
    profiles_path: Path,
    pki_dir: Path,
    binary: Path,
    frozen_utc: str,
) -> dict[str, Any]:
    seeds = [42, 43, 44, 45, 46]
    weights = {
        "concurrent": 0.25,
        "fanout": 0.20,
        "sparse-90": 0.20,
        "loss-3": 0.15,
        "wan-rtt-bw": 0.10,
        "ipv6": 0.10,
    }
    assert abs(sum(weights.values()) - 1.0) < 1e-12
    run_plan = expected_run_plan(profiles_doc, seeds)
    source_files = [
        "Cargo.toml",
        "Cargo.lock",
        "crates/testkit/Cargo.toml",
        "crates/testkit/src/m0d.rs",
        "crates/testkit/src/bin/m0d-transport.rs",
        "benchmarks/m0d-profiles.json",
        "benchmarks/m0d_oracle.py",
        "benchmarks/run_m0d_transport.py",
        "benchmarks/m0d_plot.py",
        "docs/architecture/17-m0-evaluation-methodology.md",
        "benchmarks/capacity-model-v1.json",
        "docs/architecture/14-m0.1c-send-boundary-clarification.md",
    ]
    file_hashes = {rel: sha256_file(ROOT / rel) for rel in source_files}
    return {
        "schema": "m0d-campaign-passport-v1",
        "state": "FROZEN_BEFORE_COMPARATIVE_MEASUREMENTS",
        "campaign": "m0.1d-transport",
        "campaign_version": 2,
        "previous_campaign": "benchmarks/evidence/m0.1d-transport",
        "correction_from_previous": (
            "Instrumentation-only campaign version 2: identical binary, profiles, run plan, "
            "frozen methodology and ADR-001 decision rule; adds live per-role kernel socket "
            "memory attribution (ss skmem) while authenticated sessions are live and records "
            "/proc/net/sockstat mem counters only as host-global context. Prior campaign "
            "evidence is preserved separately and never pooled."
        ),
        "frozen_utc": frozen_utc,
        "scope": (
            "Exploratory isolated single-host loopback transport spike comparing bounded "
            "TCP/TLS 1.3 and QUIC reliable streams plus separate QUIC unreliable datagrams; "
            "not H1, PERF/VAL-01, TEST-016 final audit, capacity validation or production default."
        ),
        "profile_order": list(profiles_doc["profiles"].keys()),
        "profiles_file": str(profiles_path.relative_to(ROOT)) if profiles_path.is_relative_to(ROOT) else str(profiles_path),
        "profiles_sha256": sha256_file(profiles_path),
        "seeds": seeds,
        "blocks_per_comparative_profile": 5,
        "run_plan": run_plan,
        "order_policy": (
            "Profile-major in frozen profile_order; blocks 0..N in order; per block, transports "
            "run in listed order when (profile_index + block) is even, reversed otherwise; "
            "fresh isolated netns, fresh server/receiver/generator/client processes and new "
            "directory per run; every planned run attempted in order; no replacement or selection."
        ),
        "analysis_plan": {
            "raw_first": "All metrics recomputed from raw JSONL journals by independent Python oracle; Rust verifier and Python oracle must agree on unit/boundary fixtures.",
            "timing": "Per-run nearest-rank quantiles of signed E2E from observable logical send completion (t2_complete) to complete payload receipt (tr adjusted by before/after clock sync); no clipping; negative observations reported with clock-error ambiguity; no percentile averaging across runs.",
            "jitter": "Reported as run p99 minus run p50 (tail spread) and raw min/max; no simulated jitter.",
            "paired_blocks": "Five paired blocks per comparative profile/seed; report per-block paired differences and ranges/medians of paired effects; do not pool percentiles.",
            "priority_workload_weights": weights,
            "decision_rule": (
                "ADR-001 frozen rule: both transports must satisfy P0 correctness/security/boundedness; "
                "select QUIC only if measured advantage on the weighted priority workloads outweighs "
                "resource/operational regressions; no fixed automatic percentage threshold; if paired "
                "difference signs are mixed, zero is within the observed paired range, blocks are "
                "invalid, or the comparison is otherwise inconclusive, retain the simpler TCP/TLS "
                "baseline and keep QUIC as a tested experimental adapter."
            ),
            "resource_metrics": [
                "process CPU ticks/user+system per 1k authenticated sessions (includes handshake; raw per-role ticks retained)",
                "process peak RSS per authenticated session (user memory)",
                "live per-role kernel socket memory attributed from in-namespace ss socket diagnostics while sessions are live: allocated bytes = skmem r+w+f+o+bl, configured buffer limits = rb+tb, normalized per live session; QUIC server shared UDP endpoint reported as aggregate per session; /proc/net/sockstat mem counters are host-global context only",
                "loopback /proc/net/dev tx/rx bytes (handshake/control/overhead/retransmission inclusive; not app delivery bytes)",
                "secure TLS/QUIC handshake success and time-to-secure/TLS-handshake quantiles",
            ],
        },
        "pins": {
            "m0d_binary_sha256": sha256_file(binary),
            "m0d_binary_path": str(binary.relative_to(ROOT)) if binary.is_relative_to(ROOT) else str(binary),
            "source_files_sha256": file_hashes,
            "pki": pki_hashes(pki_dir),
            "pki_generation": {
                "openssl": read_optional("openssl-version") or subprocess.run(
                    ["openssl", "version"], capture_output=True, text=True
                ).stdout.strip(),
                "ca": "EC P-256 self-signed test CA, CN=rovqet-m0d-test-ca",
                "server": "EC P-256 CN=localhost SAN DNS:localhost, serverAuth, TLS 1.3 enforced",
                "private_keys": "kept outside repository in /tmp/opencode/m0d-pki; only public cert/CA and public key hashes pinned",
            },
            "dependencies": {
                "quinn": "=0.11.12",
                "rustls": "=0.23.46",
                "tokio-rustls": "=0.26.6",
                "rustls-pemfile": "=2.2.0",
                "rust_version": subprocess.run(["rustc", "--version"], capture_output=True, text=True).stdout.strip(),
            },
            "frozen_methodology": {
                "architecture_17_sha256": sha256_file(ROOT / "docs/architecture/17-m0-evaluation-methodology.md"),
                "capacity_model_v1_sha256": sha256_file(ROOT / "benchmarks/capacity-model-v1.json"),
                "m0_1c_clarification_sha256": sha256_file(ROOT / "docs/architecture/14-m0.1c-send-boundary-clarification.md"),
            },
        },
        "validity_rules": [
            "Every planned run is attempted in frozen order; no best-of selection, outlier removal, retry replacement or favorable pooling.",
            "Passport, profiles, binary and oracle hashes are verified before measurement; no historical M0.1c campaign/raw/checksum/passport or frozen methodology file is modified.",
            "A run is valid PASS only when all child processes exit 0, journals are strict-schema valid, process/resource/network raw evidence exists, Python oracle reconciliation has zero reasons, sessions authenticate TLS 1.3 with ALPN and zero failures, and clock sync intervals intersect.",
            "Reliable runs require explicit completed sends, definite admitted/rejected outcomes matching server admissions, zero missing/duplicate/foreign/corrupt complete payload receipts for admitted pairs, and zero transport-vs-app conflation.",
            "Signed negative E2E observations (receipt before observable send completion) are retained and reported with clock-error classification; only receipt before send invocation beyond recorded clock error is causally invalid.",
            "QUIC DATAGRAM runs are a separate series: send completion means accepted into bounded QUIC send buffer, publication outcome is explicit UNKNOWN, missing datagrams are unobserved (not reliable loss), and any receipt corruption/duplication/foreign id fails the run.",
            "QUIC stream-limit boundary run passes only when the configured limit 1 blocks a second bidirectional stream until timeout and is recorded explicitly.",
            "Network impairment is applied only inside each run's isolated unshare -Urn network namespace loopback netem qdisc; no shared host/VPN/physical networking or privilege escalation is used.",
            "Live socket memory snapshots run unprivileged ss diagnostics inside the isolated namespace while receiver/server sessions are live; each role's data sockets are independently counted and reconciled by the oracle; reconnect and boundary modes have no live session checkpoint and record NOT_APPLICABLE rather than inventing a value.",
            "Any inaccessible/unimplemented scenario is recorded NOT_RUN/UNSUPPORTED with exact blocker; no simulated network substitute or favorable subset is reported.",
            "Capacity-model held-out points, M0.1c evidence, H1 and migration tasks are untouched and not started.",
        ],
        "semantic_delta": semantic_delta(),
        "exclusions": [
            "Exploratory single-host loopback only; no physical NIC utilization, separate-generator H1 or multi-host latency.",
            "No production listeners changed; m0d-transport is a testkit-only experimental relay.",
            "No TLS 0-RTT, no cryptanalysis/weakened security, no JWT/ACL/mTLS production identity, no Q1/Q2 durability.",
            "No ADR-002..005, H1, PERF/VAL-01 TEST-016 final audit or migration work.",
        ],
    }


def verify_passport_static(
    passport: dict[str, Any],
    passport_path: Path,
    profiles_path: Path,
    pki_dir: Path,
    binary: Path,
) -> list[str]:
    errors: list[str] = []
    if passport.get("state") != "FROZEN_BEFORE_COMPARATIVE_MEASUREMENTS":
        errors.append("passport state not frozen")
    if sha256_file(profiles_path) != passport.get("profiles_sha256"):
        errors.append("profiles hash mismatch")
    pins = passport.get("pins", {})
    if sha256_file(binary) != pins.get("m0d_binary_sha256"):
        errors.append("binary hash mismatch")
    for rel, expected in pins.get("source_files_sha256", {}).items():
        path = ROOT / rel
        if not path.is_file() or sha256_file(path) != expected:
            errors.append(f"source hash mismatch {rel}")
    try:
        actual_pki = pki_hashes(pki_dir)
    except Exception as exc:
        errors.append(f"pki: {exc}")
    else:
        if actual_pki != pins.get("pki"):
            errors.append(f"pki hash mismatch {actual_pki} != {pins.get('pki')}")
    profiles_doc, _ = load_profiles(profiles_path)
    # Check exact run plan against frozen profile order/blocks/transports.
    expected = passport.get("run_plan")
    if expected != expected_run_plan(profiles_doc, passport.get("seeds", [])):
        errors.append("run_plan does not match frozen profiles/order")
    return errors


def summarize(verdicts: list[dict[str, Any]], profiles_doc: dict[str, Any], passport: dict[str, Any]) -> dict[str, Any]:
    by_key: dict[tuple[str, str], dict[int, dict[str, Any]]] = {}
    for verdict in verdicts:
        profile = verdict.get("profile")
        transport = verdict.get("transport")
        # Block is encoded in run dir name; recover from run id.
        run_name = verdict.get("run") or ""
        m = re.search(r"-b(\d+)-", run_name)
        block = int(m.group(1)) if m else 0
        by_key.setdefault((profile, transport), {})[block] = verdict
    profile_summaries: dict[str, Any] = {}
    for profile_name in profiles_doc["profiles"].keys():
        profile_out: dict[str, Any] = {"transports": {}, "paired": {}}
        for transport in ("tcp_tls13", "quic_stream", "quic_datagram"):
            blocks = by_key.get((profile_name, transport))
            if not blocks:
                continue
            entries = []
            for block in sorted(blocks):
                v = blocks[block]
                entries.append({
                    "block": block,
                    "run": v.get("run"),
                    "run_dir": v.get("run_dir"),
                    "status": v.get("status"),
                    "valid": v.get("valid"),
                    "reasons": v.get("reasons"),
                    "counts": v.get("counts"),
                    "timing": v.get("timing"),
                    "sessions": v.get("sessions"),
                    "resources": v.get("resources"),
                    "network": v.get("network"),
                    "clock": v.get("clock"),
                    "mobility": v.get("mobility"),
                })
            profile_out["transports"][transport] = {
                "blocks": entries,
                "all_valid": all(e["valid"] for e in entries),
                "valid_blocks": sum(1 for e in entries if e["valid"]),
                "total_blocks": len(entries),
            }
        if "tcp_tls13" in profile_out["transports"] and "quic_stream" in profile_out["transports"]:
            tcp_blocks = by_key[(profile_name, "tcp_tls13")]
            quic_blocks = by_key[(profile_name, "quic_stream")]
            paired = []
            for block in sorted(set(tcp_blocks) & set(quic_blocks)):
                t = tcp_blocks[block]
                q = quic_blocks[block]
                t_p99 = ((t.get("timing") or {}).get("e2e_send_completion_to_complete_receipt") or {}).get("p99")
                q_p99 = ((q.get("timing") or {}).get("e2e_send_completion_to_complete_receipt") or {}).get("p99")
                t_rss = (((t.get("resources") or {}).get("aggregate") or {}).get("process_rss_bytes_per_connection"))
                q_rss = (((q.get("resources") or {}).get("aggregate") or {}).get("process_rss_bytes_per_connection"))
                t_cpu = (((t.get("resources") or {}).get("aggregate") or {}).get("cpu_ns_per_1k_connections"))
                q_cpu = (((q.get("resources") or {}).get("aggregate") or {}).get("cpu_ns_per_1k_connections"))
                t_kalloc = (((t.get("resources") or {}).get("live_socket_memory") or {}).get("server_kernel_socket_allocated_bytes_per_connection"))
                q_kalloc = (((q.get("resources") or {}).get("live_socket_memory") or {}).get("server_kernel_socket_allocated_bytes_per_connection"))
                t_klimit = (((t.get("resources") or {}).get("live_socket_memory") or {}).get("server_kernel_socket_buffer_limit_bytes_per_connection"))
                q_klimit = (((q.get("resources") or {}).get("live_socket_memory") or {}).get("server_kernel_socket_buffer_limit_bytes_per_connection"))
                paired.append({
                    "block": block,
                    "tcp_valid": t.get("valid"),
                    "quic_valid": q.get("valid"),
                    "p99_tcp_ns": t_p99,
                    "p99_quic_ns": q_p99,
                    "p99_delta_quic_minus_tcp_ns": None if t_p99 is None or q_p99 is None else q_p99 - t_p99,
                    "rss_delta_quic_minus_tcp_bytes": None if t_rss is None or q_rss is None else q_rss - t_rss,
                    "cpu_delta_quic_minus_tcp_ns": None if t_cpu is None or q_cpu is None else q_cpu - t_cpu,
                    "kernel_socket_allocated_delta_quic_minus_tcp_bytes": (
                        None if t_kalloc is None or q_kalloc is None else q_kalloc - t_kalloc
                    ),
                    "kernel_socket_buffer_limit_delta_quic_minus_tcp_bytes": (
                        None if t_klimit is None or q_klimit is None else q_klimit - t_klimit
                    ),
                })
            profile_out["paired"] = paired
        if profile_out["transports"]:
            profile_summaries[profile_name] = profile_out
    weights = passport.get("analysis_plan", {}).get("priority_workload_weights", {})
    weighted = []
    for block in range(5):
        total = 0.0
        available = True
        for profile_name, weight in weights.items():
            paired = profile_summaries.get(profile_name, {}).get("paired", [])
            match = next((p for p in paired if p["block"] == block), None)
            if not match or match["p99_tcp_ns"] is None or match["p99_quic_ns"] is None:
                available = False
                break
            if match["p99_tcp_ns"] > 0:
                rel = (match["p99_quic_ns"] - match["p99_tcp_ns"]) / match["p99_tcp_ns"]
            else:
                rel = 0.0
            total += weight * rel
        if available:
            weighted.append({"block": block, "weighted_relative_p99_delta_quic_minus_tcp": total})
    # Predefined simplicity preference: only recommend QUIC if every priority
    # profile/block shows a strict p99 advantage AND no consistent resource
    # regression. Otherwise provisional TCP/TLS baseline.
    priority_profiles = list(weights.keys())
    quic_all_better = True
    resource_regressed = False
    for profile_name in priority_profiles:
        paired = profile_summaries.get(profile_name, {}).get("paired", [])
        if len(paired) < 5 or not all(p["tcp_valid"] and p["quic_valid"] for p in paired):
            quic_all_better = False
            continue
        for p in paired:
            if p["p99_delta_quic_minus_tcp_ns"] is None or p["p99_delta_quic_minus_tcp_ns"] >= 0:
                quic_all_better = False
            if (p["rss_delta_quic_minus_tcp_bytes"] or 0) > 0 or (p["cpu_delta_quic_minus_tcp_ns"] or 0) > 0:
                resource_regressed = True
    # Cold caches/containers can produce tiny differences; the frozen rule has
    # no arbitrary percentage threshold, and inconclusive evidence prefers TCP/TLS.
    if quic_all_better and not resource_regressed:
        recommendation = {
            "transport": "quic_stream",
            "provisional": True,
            "reason": "Consistent paired p99 advantage on all priority profiles/blocks without consistent resource regression under frozen ADR-001 rule.",
        }
    else:
        recommendation = {
            "transport": "tcp_tls13",
            "provisional": True,
            "reason": (
                "Frozen ADR-001 rule: measured QUIC advantage was not consistent across all "
                "priority profiles/blocks or resources regressed, so retain simpler proven "
                "TCP/TLS baseline provisionally; keep QUIC as tested experimental adapter."
            ),
        }
    return {
        "profiles": profile_summaries,
        "priority_weights": weights,
        "weighted_relative_p99_deltas": weighted,
        "quic_better_all_priority_blocks": quic_all_better,
        "resource_regressed": resource_regressed,
        "recommendation": recommendation,
    }


def render_report(
    evidence_dir: Path,
    passport: dict[str, Any],
    summary: dict[str, Any],
    verdicts: list[dict[str, Any]],
    environment: dict[str, Any],
) -> str:
    lines: list[str] = []
    lines.append("# M0.1d isolated TCP/TLS 1.3 and QUIC transport spike\n")
    lines.append(
        "**Status:** exploratory transport spike on an isolated single-host loopback rig. "
        "Not H1, PERF/VAL-01, TEST-016 final audit, capacity-model validation, Q1/Q2 "
        "durability or production default. All raw journals, commands, checksums and "
        "graphs are preserved; no M0.1c/historical evidence was modified.\n"
    )
    if passport.get("campaign_version", 1) > 1:
        lines.append(
            f"- **Campaign version:** {passport.get('campaign_version')}; previous campaign "
            f"`{passport.get('previous_campaign')}` is preserved separately and not pooled.\n"
            f"- **Correction from previous:** {passport.get('correction_from_previous')}\n"
        )
    lines.append("## Scope, frozen inputs and recommendation\n")
    rec = summary["recommendation"]
    lines.append(
        f"- **Provisional recommendation:** `{rec['transport']}`. {rec['reason']}\n"
        f"- Tested alternative retained: the other adapter remains testkit-only; no production listener was changed.\n"
        f"- Passport state: `{passport['state']}` frozen at `{passport['frozen_utc']}`; "
        f"profiles SHA-256 `{passport['profiles_sha256']}`; binary SHA-256 `{passport['pins']['m0d_binary_sha256']}`.\n"
        f"- Frozen priority workload weights: `{json.dumps(passport['analysis_plan']['priority_workload_weights'], sort_keys=True)}`.\n"
        f"- Source commit: `{environment.get('git', {}).get('head')}`; "
        f"dirty at campaign start: `{environment.get('git', {}).get('dirty')}`.\n"
        "- Capacity-model held-out points V1–V5, H1, migration and other roadmap tasks were not executed; "
        "frozen architecture 17 methodology and M0.1c campaign/raw/checksums/passports are unchanged.\n"
    )
    live_measured = any(
        ((entry.get("resources") or {}).get("live_socket_memory") or {}).get("availability") == "MEASURED"
        for profile_data in summary["profiles"].values()
        for transport_data in (profile_data.get("transports") or {}).values()
        for entry in (transport_data.get("blocks") or [])
    )
    lines.append("## Method and event boundaries\n")
    lines.append(
        "- Isolated adapters in `crates/testkit` only. This is a real relay with independent "
        "authenticated TCP/TLS 1.3 or QUIC connections, real subscriptions and real server fan-out.\n"
        "- Each run executes inside its own unprivileged `unshare -Urn` user+network namespace; only "
        "that namespace's loopback `netem` qdisc is impaired when preregistered (loss 0/0.1/1/3%, "
        "delay/jitter/rate). Shared host/VPN/physical networking is never modified.\n"
        "- Journals distinguish `scheduled` (t0), `attempted` (t1), `send_invocation` (t2_invoke), "
        "`send_completion` (observable logical completion t2_complete with completed/failed/unknown), "
        "`outcome` (admitted/rejected or explicit unknown with no ta), and `received` (complete "
        "payload only after full frame length and seed-derived digest/identity validation). "
        "Historical M0.1c v2 pre-invocation `t2` is clarified separately and not reused.\n"
        "- E2E latency is signed from observable `t2_complete` to complete payload receipt adjusted "
        "by before/after cross-process clock sync. Negative observations are retained with clock-error "
        "classification, never clamped; only receipt before send invocation beyond clock error is invalid.\n"
        "- QUIC unreliable DATAGRAM is a separate series: own length-delimited kind, bounded send "
        "buffer, explicit UNKNOWN publication outcome, missing datagrams as unobserved (never reliable loss).\n"
        "- Quantiles are per-run nearest-rank `ceil(p*n)`; no percentile averaging. Jitter is reported "
        "as `p99 - p50` per run. Loopback `/proc/net/dev` bytes include handshake/control/overhead and "
        "retransmissions and are not app delivery bytes.\n"
        + (
            "- Kernel socket memory is measured while receiver/server sessions are live via unprivileged "
            "in-namespace `ss` socket diagnostics attributed by role. Allocated bytes = skmem "
            "`r+w+f+o+bl`; configured buffer limits = `rb+tb`. QUIC server uses one shared UDP endpoint, "
            "so its server value is aggregate per session rather than isolated per-connection kernel "
            "allocation; kernel `struct sock` overhead not exposed by socket diagnostics is excluded. "
            "`/proc/net/sockstat` mem counters are host-global and retained only as context; reconnect and "
            "boundary modes have no live checkpoint (`NOT_APPLICABLE`).\n"
            if live_measured else
            "- Kernel socket memory is aggregate with per-connection attribution explicitly AMBIGUOUS.\n"
        )
        + "\n"
    )
    lines.append("## Results by profile and transport\n")
    for profile_name, profile_data in summary["profiles"].items():
        lines.append(f"### {profile_name}\n")
        for transport, tdata in profile_data["transports"].items():
            blocks = tdata["blocks"]
            lines.append(
                f"- **{transport}**: valid {tdata['valid_blocks']}/{tdata['total_blocks']} blocks"
            )
            for entry in blocks:
                timing = entry.get("timing") or {}
                e2e = timing.get("e2e_send_completion_to_complete_receipt") or {}
                hs = (entry.get("sessions") or {}).get("client") or {}
                tts = hs.get("time_to_secure") or {}
                agg = (entry.get("resources") or {}).get("aggregate") or {}
                counts = entry.get("counts") or {}
                net = entry.get("network") or {}
                line = (
                    f"  - block {entry['block']} ({entry['status']}): "
                    f"sessions {hs.get('success', 0)}/{hs.get('total', 0)}, "
                    f"handshake p99 {tts.get('p99')} ns, "
                    f"E2E n={e2e.get('n', 0)} p50 {e2e.get('p50')} p99 {e2e.get('p99')} "
                    f"p99.9 {e2e.get('p99_9')} ns negative {e2e.get('negative_count', 0)}, "
                    f"jitter(p99-p50) {e2e.get('jitter_p99_minus_p50')} ns, "
                    f"receipts {counts.get('observed_receipts', 'N/A')}, "
                    f"cpu/1k {agg.get('cpu_ns_per_1k_connections')} ns, "
                    f"rss/conn {agg.get('process_rss_bytes_per_connection')} B, "
                    f"lo_tx {neg_or_val(net.get('delta', {}).get('tx_bytes'))}"
                )
                idle_phase = (entry.get("resources") or {}).get("idle_phase")
                if idle_phase:
                    line += ", idle_cpu_ns/session " + "/".join(
                        f"{role}={vals.get('idle_cpu_ns_per_session')}"
                        for role, vals in sorted(idle_phase.items())
                    )
                live_mem = (entry.get("resources") or {}).get("live_socket_memory") or {}
                if live_mem.get("availability") == "MEASURED":
                    line += (
                        f", kernel_alloc/session {live_mem.get('server_kernel_socket_allocated_bytes_per_connection')} B"
                        f", kernel_buf_limit/session {live_mem.get('server_kernel_socket_buffer_limit_bytes_per_connection')} B"
                        f" ({live_mem.get('allocation_scope')})"
                    )
                if counts.get("observed_coverage") is not None:
                    line += f", datagram coverage {counts['observed_coverage']:.4f}"
                if entry.get("reasons"):
                    line += f", reasons={entry['reasons']}"
                lines.append(line + "\n")
            if profile_data.get("paired"):
                lines.append(
                    "  - Paired blocks (QUIC - TCP): "
                    + "; ".join(
                        f"b{p['block']} p99Δ={p['p99_delta_quic_minus_tcp_ns']} ns "
                        f"rssΔ={p['rss_delta_quic_minus_tcp_bytes']} B "
                        f"cpuΔ={p['cpu_delta_quic_minus_tcp_ns']} ns"
                        + (
                            f" kernel_allocΔ={p['kernel_socket_allocated_delta_quic_minus_tcp_bytes']} B"
                            f" kernel_limitΔ={p['kernel_socket_buffer_limit_delta_quic_minus_tcp_bytes']} B"
                            if p.get("kernel_socket_allocated_delta_quic_minus_tcp_bytes") is not None
                            else ""
                        )
                        for p in profile_data["paired"]
                    )
                    + "\n"
                )
                break
        lines.append("\n")
    lines.append("## Frozen weighted priority contrast\n")
    lines.append(
        f"- Weighted relative p99 deltas by block (QUIC - TCP): `{json.dumps(summary['weighted_relative_p99_deltas'])}`\n"
        f"- QUIC better on all priority profile/block pairs: `{summary['quic_better_all_priority_blocks']}`\n"
        f"- Consistent resource regression observed: `{summary['resource_regressed']}`\n"
        "- Decision follows frozen ADR-001 rule verbatim: no arbitrary percentage threshold; "
        "inconclusive or directionally mixed results retain simpler TCP/TLS.\n"
    )
    lines.append("## Datagram (separate unreliable series)\n")
    for profile_name in ("datagram-0", "datagram-loss-1"):
        data = summary["profiles"].get(profile_name)
        if not data:
            continue
        entries = data["transports"].get("quic_datagram", {}).get("blocks", [])
        lines.append(f"- **{profile_name}**: " + "; ".join(
            f"b{e['block']} {e['status']} observed_pairs={(e.get('counts') or {}).get('observed_pairs')} "
            f"/{(e.get('counts') or {}).get('potential_pairs')} "
            f"drops={(e.get('counts') or {}).get('server_datagram_drops')}"
            for e in entries
        ) + "\n")
    lines.append(
        "- Datagrams are never counted as reliable delivery and have explicit UNKNOWN publication outcome.\n"
    )
    lines.append("## Mobility and stream-limit boundary\n")
    mobility = summary["profiles"].get("mobility", {}).get("transports", {}).get("quic_stream", {}).get("blocks", [])
    if mobility:
        lines.append(
            "- QUIC endpoint rebind: "
            + "; ".join(
                f"b{e['block']} {e['status']} rebinds={(e.get('mobility') or {}).get('rebinds')} "
                f"server_migrations={(e.get('mobility') or {}).get('server_path_migrations')}"
                for e in mobility
            )
            + "\n"
        )
    lines.append(
        "- TCP/TLS connection migration: UNSUPPORTED (4-tuple); reconnect profile measures re-establishment.\n"
    )
    boundary = summary["profiles"].get("quic-stream-limit", {}).get("transports", {}).get("quic_stream", {}).get("blocks", [])
    if boundary:
        lines.append(
            "- QUIC bounded stream limit=1: "
            + "; ".join(f"b{e['block']} {e['status']}" for e in boundary)
            + " (second bidirectional stream blocked until timeout; explicit boundary event).\n"
        )
    lines.append("## Explicit NOT_RUN / UNSUPPORTED / UNKNOWN\n")
    for item in passport["semantic_delta"]["not_run"]:
        lines.append(f"- `{item['scenario']}` — {item['status']}: {item['blocker']}\n")
    profiles_file = passport.get("profiles_file", "benchmarks/m0d-profiles.json")
    passport_file = passport.get("passport_file", "benchmarks/m0d-passport.json")
    binary_path = passport.get("pins", {}).get("m0d_binary_path", "target/release/m0d-transport")
    lines.append("\n## Reproduce and verify\n")
    lines.append(
        "```sh\n"
        "cargo build --release -p rovqet-testkit --bin m0d-transport --locked\n"
        f"python3 benchmarks/run_m0d_transport.py --evidence-dir {display_path(evidence_dir)} "
        f"--profiles {profiles_file} --passport {passport_file} "
        f"--pki-dir /tmp/opencode/m0d-pki --binary {binary_path}\n"
        f"python3 benchmarks/m0d_oracle.py verify --evidence-dir {display_path(evidence_dir)}\n"
        "python3 -m unittest benchmarks.test_m0d_transport -v\n"
        "python3 -m unittest discover -s benchmarks -p 'test_*.py'\n"
        "```\n"
    )
    lines.append(
        "Raw per-run commands, exit codes, environment, exact tc commands/qdisc stats, journals, "
        "resource samples, network counters, verdicts, summary and SVG graphs are under this "
        "evidence directory; `checksums.sha256` and `manifest.json` seal the artifacts.\n"
    )
    return "".join(lines)


def neg_or_val(value: Any) -> Any:
    return "N/A" if value is None else value


def generate_evidence(
    evidence_dir: Path,
    passport_path: Path,
    profiles_path: Path,
    pki_dir: Path,
    binary: Path,
) -> int:
    if evidence_dir.exists() and any(evidence_dir.iterdir()):
        print(f"refusing to overwrite non-empty evidence directory {evidence_dir}", file=sys.stderr)
        return 2
    passport = json.loads(passport_path.read_text(encoding="utf-8"))
    profiles_doc, profiles_hash = load_profiles(profiles_path)
    errors = verify_passport_static(passport, passport_path, profiles_path, pki_dir, binary)
    if profiles_hash != passport["profiles_sha256"]:
        errors.append("profiles hash mismatch")
    if errors:
        print("passport verification FAILED:", *errors, sep="\n - ", file=sys.stderr)
        return 2
    evidence_dir.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(passport_path, evidence_dir / "campaign_passport.json")
    shutil.copyfile(profiles_path, evidence_dir / "profiles.json")
    shutil.copyfile(pki_dir / "server.pem", evidence_dir / "server.pem")
    shutil.copyfile(pki_dir / "ca.pem", evidence_dir / "ca.pem")
    environment = {
        "created_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "git": git_state(),
        "host": {
            "platform": platform.platform(),
            "kernel": platform.release(),
            "python": sys.version,
            "cpu_count": os.cpu_count(),
            "uid": os.getuid(),
            "clk_tck": int(os.sysconf("SC_CLK_TCK")),
            "page_size": int(os.sysconf("SC_PAGE_SIZE")),
            "unshare": shutil.which("unshare"),
            "tc": shutil.which("tc"),
            "ip": shutil.which("ip"),
            "ss": shutil.which("ss"),
            "docker": shutil.which("docker"),
        },
        "binary_sha256": sha256_file(binary),
        "oracle_sha256": sha256_file(ROOT / "benchmarks/m0d_oracle.py"),
        "runner_sha256": sha256_file(ROOT / "benchmarks/run_m0d_transport.py"),
        "pki": pki_hashes(pki_dir),
        "isolation_probe": "each run uses unprivileged unshare -Urn user+network namespace and loopback qdisc only",
        "shared_networking_untouched": True,
    }
    (evidence_dir / "environment.json").write_text(json.dumps(environment, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    commands = {
        "campaign_command": [
            "python3", "benchmarks/run_m0d_transport.py",
            "--evidence-dir", display_path(evidence_dir),
            "--profiles", display_path(profiles_path),
            "--passport", display_path(passport_path),
            "--pki-dir", str(pki_dir),
            "--binary", str(binary.relative_to(ROOT) if binary.is_relative_to(ROOT) else binary),
        ],
        "single_run_command_template": [
            "unshare", "-Urn", "python3", "benchmarks/run_m0d_transport.py",
            "--single-run", "runs/.../spec.json",
        ],
        "verify_command": [
            "python3", "benchmarks/m0d_oracle.py verify", "--evidence-dir",
            display_path(evidence_dir),
        ],
        "note": "Per-run exact binary, ip/tc and control commands are stored in each run result.json; generated run order is in campaign_passport.json.",
    }
    (evidence_dir / "commands.json").write_text(json.dumps(commands, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    verdicts: list[dict[str, Any]] = []
    run_plan = passport["run_plan"]
    profiles_order = list(profiles_doc["profiles"].keys())
    for entry in run_plan:
        index = entry["index"]
        profile_name = entry["profile"]
        transport = entry["transport"]
        block = entry["block"]
        seed = entry["seed"]
        profile = profiles_doc["profiles"][profile_name]
        config = expand_profile(profiles_doc, profile_name, transport, seed, block)
        run_name = f"{index:03d}-{profile_name}-{transport}-b{block}"
        run_dir = evidence_dir / "runs" / run_name
        run_dir.mkdir(parents=True, exist_ok=False)
        spec = {
            "out_dir": str(run_dir),
            "pki_dir": str(pki_dir),
            "binary": str(binary),
            "config": config,
            "impairment": profile.get("impairment", {"qdisc": "none"}),
            "block": block,
            "seed": seed,
            "profile": profile_name,
            "transport": transport,
            "index": index,
        }
        spec_path = run_dir / "spec.json"
        spec_path.write_text(json.dumps(spec, indent=1, sort_keys=True) + "\n", encoding="utf-8")
        drive_log = open(run_dir / "driver.log", "wb")
        try:
            proc = subprocess.run(
                ["unshare", "-Urn", sys.executable, str(Path(__file__).resolve()),
                 "--single-run", str(spec_path)],
                cwd=ROOT, stdout=drive_log, stderr=subprocess.STDOUT,
                timeout=180,
            )
            drive_rc = proc.returncode
        except subprocess.TimeoutExpired:
            drive_rc = -999
        finally:
            drive_log.close()
        if drive_rc != 0 and not (run_dir / "result.json").is_file():
            # Preserve orchestration failure shell with explicit result.
            (run_dir / "result.json").write_text(json.dumps({
                "orchestration_completed": False,
                "orchestration_ok": False,
                "errors": [f"single-run wrapper exit {drive_rc}"],
                "exit_codes": {},
                "timed_out": {},
                "commands": {},
            }, indent=1, sort_keys=True) + "\n", encoding="utf-8")
        verdict = oracle.reconcile_run(run_dir)
        verdict["run_dir"] = str(run_dir.relative_to(evidence_dir))
        verdict["block"] = block
        verdict["seed"] = seed
        (run_dir / "verdict.json").write_text(json.dumps(verdict, indent=1, sort_keys=True) + "\n", encoding="utf-8")
        verdicts.append(verdict)
        print(
            f"[{index + 1}/{len(run_plan)}] {profile_name} {transport} b{block} "
            f"s{seed}: {verdict['status']} {verdict.get('reasons')}",
            flush=True,
        )
    summary = summarize(verdicts, profiles_doc, passport)
    (evidence_dir / "summary.json").write_text(json.dumps(summary, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    (evidence_dir / "semantic-delta.json").write_text(json.dumps(passport["semantic_delta"], indent=1, sort_keys=True) + "\n", encoding="utf-8")
    (evidence_dir / "not-run.json").write_text(json.dumps(passport["semantic_delta"]["not_run"], indent=1, sort_keys=True) + "\n", encoding="utf-8")
    (evidence_dir / "verdicts.json").write_text(json.dumps({"schema": "m0d-verdicts-v1", "runs": verdicts}, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    (evidence_dir / "REPORT.md").write_text(
        render_report(evidence_dir, passport, summary, verdicts, environment), encoding="utf-8"
    )
    graphs_dir = evidence_dir / "graphs"
    graphs_dir.mkdir(exist_ok=True)
    plot.write_all_graphs(evidence_dir, summary, graphs_dir)
    # Manifest/checksums: manifest lists every artifact except itself and checksums.sha256.
    files = sorted(
        p for p in evidence_dir.rglob("*")
        if p.is_file() and p.name not in ("manifest.json", "checksums.sha256")
    )
    manifest_files = []
    for path in files:
        rel = str(path.relative_to(evidence_dir))
        manifest_files.append({"path": rel, "sha256": sha256_file(path), "bytes": path.stat().st_size})
    manifest = {
        "schema": "m0d-evidence-manifest-v1",
        "campaign": "m0.1d-transport",
        "files": manifest_files,
    }
    (evidence_dir / "manifest.json").write_text(json.dumps(manifest, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    checksum_lines = [
        f"{item['sha256']}  {item['path']}" for item in manifest_files
    ]
    checksum_lines.append(f"{sha256_file(evidence_dir / 'manifest.json')}  manifest.json")
    checksum_lines.sort(key=lambda line: line.split("  ", 1)[1])
    (evidence_dir / "checksums.sha256").write_text("\n".join(checksum_lines) + "\n", encoding="utf-8")
    ok, verify_errors = oracle.verify_evidence(evidence_dir)
    if not ok:
        print("evidence verification FAILED:", *verify_errors, sep="\n - ", file=sys.stderr)
        return 1
    print("campaign complete; evidence verification PASS")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--single-run", help="execute one isolated run spec inside current namespace")
    parser.add_argument("--create-passport", help="write a frozen passport JSON to this path")
    parser.add_argument("--frozen-utc", default=None)
    parser.add_argument("--evidence-dir", default="benchmarks/evidence/m0.1d-transport")
    parser.add_argument("--profiles", default=str(DEFAULT_PROFILES))
    parser.add_argument("--passport", default=str(DEFAULT_PASSPORT))
    parser.add_argument("--pki-dir", default=str(DEFAULT_PKI))
    parser.add_argument("--binary", default=str(BIN_DEFAULT))
    args = parser.parse_args()
    if args.single_run:
        return single_run(Path(args.single_run))
    profiles_path = Path(args.profiles)
    binary = Path(args.binary)
    pki_dir = Path(args.pki_dir)
    if args.create_passport:
        profiles_doc, _ = load_profiles(profiles_path)
        frozen = args.frozen_utc or dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        passport = create_passport(profiles_doc, profiles_path, pki_dir, binary, frozen)
        passport["passport_file"] = display_path(Path(args.create_passport))
        Path(args.create_passport).write_text(json.dumps(passport, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print("wrote", args.create_passport, "runs", len(passport["run_plan"]))
        return 0
    evidence_dir = Path(args.evidence_dir)
    if not evidence_dir.is_absolute():
        evidence_dir = ROOT / evidence_dir
    return generate_evidence(
        evidence_dir,
        Path(args.passport),
        profiles_path,
        pki_dir,
        binary,
    )


if __name__ == "__main__":
    raise SystemExit(main())
