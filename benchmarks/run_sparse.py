#!/usr/bin/env python3
"""Run the predeclared exactly-10,000-session sparse-activity comparison.

One fresh broker process is shared by an independent idle-session generator and, for
the sparse profiles, an independent active Q0 generator. The runner only records raw
commands, exit codes and resource samples; the separate reconcile_sparse.py performs
the scientific checks from the raw journals.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import re
from pathlib import Path
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("q0_runner", Path(__file__).with_name("run_q0.py"))
Q0 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(Q0)


def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def git_extended():
    status = subprocess.run(["git", "status", "--porcelain=v1"], cwd=ROOT,
                            capture_output=True, text=True)
    tracked = subprocess.run(["git", "status", "--porcelain=v1", "--untracked-files=no"],
                             cwd=ROOT, capture_output=True, text=True)
    return {
        "git_status": [line for line in status.stdout.splitlines() if line],
        "tracked_tree_clean": tracked.returncode == 0 and not tracked.stdout.strip(),
    }


def load_profiles(path):
    data = json.loads(Path(path).read_text())
    if data.get("schema") != "rovqet-sparse-activity-profiles-v1":
        raise ValueError("unexpected profile schema")
    return data["profiles"]


def profile_total(profile):
    return (int(profile.get("idle_connections", 0))
            + int(profile.get("active_publishers", 0))
            + int(profile.get("active_subscribers", 0)))


def validate_profile(name, profile, canonical=True):
    total = profile_total(profile)
    if total != int(profile.get("total_sessions", total)):
        raise ValueError(f"{name}: total_sessions disagrees with idle+active")
    if canonical and total != 10_000:
        raise ValueError(f"{name}: expected exactly 10,000 total sessions, got {total}")
    if int(profile.get("broker_max_connections", 0)) != total:
        raise ValueError(f"{name}: broker_max_connections must equal total sessions")
    kind = profile.get("kind")
    if kind not in ("idle", "sparse"):
        raise ValueError(f"{name}: unknown kind")
    if kind == "idle":
        if int(profile.get("active_publishers", 0)) or int(profile.get("active_subscribers", 0)):
            raise ValueError(f"{name}: idle profile must not declare active sessions")
        if int(profile.get("idle_connections", 0)) != total:
            raise ValueError(f"{name}: idle profile must hold every session idle")
    else:
        if int(profile.get("active_publishers", 0)) <= 0:
            raise ValueError(f"{name}: sparse profile needs active publishers")
        if int(profile.get("active_subscribers", 0)) <= 0:
            raise ValueError(f"{name}: sparse profile needs active subscribers")
        if canonical and int(profile.get("messages", 0)) != 6000:
            raise ValueError(f"{name}: expected exactly 6,000 measured offers")
        if canonical and int(profile.get("rate", 0)) != 100:
            raise ValueError(f"{name}: expected 100 offers/s")
        if canonical and int(profile.get("payload_bytes", 0)) != 256:
            raise ValueError(f"{name}: expected 256-byte payloads")
        if canonical and int(profile.get("expected_copies", 0)) != 30_000:
            raise ValueError(f"{name}: expected exactly 30,000 copies")
        if int(profile.get("warmup_messages", 0)) <= 0:
            raise ValueError(f"{name}: explicit warm-up is required")
        if int(profile.get("drain_ms", 0)) <= 0:
            raise ValueError(f"{name}: bounded drain is required")
    if int(profile.get("idle_hold_secs", 0)) <= 0:
        raise ValueError(f"{name}: idle hold must be positive")


def idle_command(profile, endpoint, seed, output, testkit, backend):
    command = [str(testkit), "--endpoint", endpoint, "--seed", str(seed),
               "--output", str(output),
               "--idle-connections", str(profile["idle_connections"]),
               "--duration-secs", str(profile["idle_hold_secs"])]
    if backend == "nats":
        command += ["--backend", "nats"]
    return command


def load_command(profile, endpoint, seed, output, testkit, backend):
    command = [str(testkit), "--endpoint", endpoint, "--seed", str(seed),
               "--output", str(output),
               "--publishers", str(profile["active_publishers"]),
               "--subscribers", str(profile["active_subscribers"]),
               "--messages", str(profile["messages"]),
               "--rate", str(profile["rate"]),
               "--payload-bytes", str(profile["payload_bytes"]),
               "--warmup-messages", str(profile["warmup_messages"]),
               "--drain-ms", str(profile["drain_ms"])]
    if backend == "nats":
        command += ["--backend", "nats"]
    return command


def read_jsonl_event(path, predicate, deadline):
    """Poll a live append-only journal for one matching event."""
    path = Path(path)
    while time.monotonic() < deadline:
        if path.is_file():
            try:
                for line in path.read_text().splitlines():
                    if not line:
                        continue
                    event = json.loads(line)
                    if predicate(event):
                        return event
            except (OSError, ValueError):
                pass
        time.sleep(0.05)
    return None


def wait_for_hold_start(path, process, deadline):
    marker = "hold_start"
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"idle generator exited before {marker} with code {process.returncode}")
        event = read_jsonl_event(
            path,
            lambda item: item.get("event") == "idle_sessions" and item.get("phase") == marker,
            min(deadline, time.monotonic() + 0.05),
        )
        if event is not None:
            return event
    raise RuntimeError(f"idle generator did not emit {marker} before the deadline")


def run_one(name, profile, seed, output, broker_binary, testkit_binary,
            nats_server, backend, timeout_seconds, sample_interval, canonical=True):
    validate_profile(name, profile, canonical=canonical)
    output.mkdir(parents=True, exist_ok=False)
    metadata = {
        "schema": "rovqet-sparse-activity-run-v1",
        "profile": name,
        "profile_config": profile,
        "seed": seed,
        "backend": backend,
        "environment": Q0.environment(),
        **Q0.git_info(),
        **git_extended(),
        "status": "INCOMPLETE",
        "binaries": {
            "broker": {"path": str(broker_binary), "sha256": sha256(broker_binary)},
            "testkit": {"path": str(testkit_binary), "sha256": sha256(testkit_binary)},
        },
        "nats_server": None,
    }
    if backend == "nats":
        version = subprocess.run([str(nats_server), "--version"], capture_output=True,
                                 text=True, timeout=10)
        metadata["nats_server"] = {
            "path": str(nats_server),
            "version": version.stdout.strip(),
            "sha256": sha256(nats_server),
        }
        if version.returncode != 0 or version.stdout.strip() != "nats-server: v2.11.10":
            raise ValueError("NATS baseline requires pinned nats-server v2.11.10")
    budget, skip_reason = Q0.connection_budget(profile, metadata["environment"])
    if skip_reason:
        metadata.update(status="NOT_RUN", reason=skip_reason, wall_seconds=0)
        (output / "run.json").write_text(json.dumps(metadata, indent=2) + "\n")
        return metadata

    broker_command = [str(broker_binary), "--listen", "127.0.0.1:0",
                      "--max-connections", str(profile["broker_max_connections"]),
                      "--metrics-interval-ms", "250"]
    if budget is not None:
        broker_command += ["--connection-budget-bytes", str(budget)]
    metadata["broker_command"] = broker_command

    broker = idle = load = None
    stderr_thread = None
    drain_errors = []
    opened = []
    sampler = Q0.ResourceSampler(output / "resources.jsonl", sample_interval)
    socket_sampler = Q0.SocketSampler(output / "sockets.jsonl", 1.0)
    started = time.monotonic()
    try:
        if backend == "nats":
            broker_command, version, config_source = Q0.nats_command(nats_server, profile, output)
            metadata.update(
                broker_command=broker_command,
                server_version=version,
                nats_config_source=str(config_source),
                nats_config_sha256=hashlib.sha256((output / "nats.conf").read_bytes()).hexdigest(),
            )
        broker_error = (output / "broker.stderr").open("x")
        broker_out = (output / "broker.stdout").open("x")
        opened.extend([broker_error, broker_out])
        broker = subprocess.Popen(broker_command, stdout=broker_out,
                                  stderr=subprocess.PIPE, text=True, bufsize=1)
        sampler.broker_pid = broker.pid
        sampler.start()
        endpoint = Q0.await_readiness(broker, broker_error, backend=backend)
        host, port_text = endpoint.rsplit(":", 1)
        socket_sampler.broker_pid = broker.pid
        socket_sampler.broker_port = int(port_text)
        if backend == "nats":
            startup = (output / "broker.stderr").read_text()
            monitor = re.search(r"Starting http monitor on (127\.0\.0\.1:\d+)", startup)
            if monitor is None:
                metadata["nats_monitor_status"] = "UNAVAILABLE: no http monitor in this config"
            else:
                metadata["nats_monitor_endpoint"] = monitor.group(1)
                socket_sampler.monitor_url = (
                    f"http://{monitor.group(1)}/connz?auth=1&subs=0&limit=20000")
        socket_sampler.started = time.monotonic_ns()
        socket_sampler.start()

        def drain_stderr():
            try:
                for line in broker.stderr:
                    broker_error.write(line)
                broker_error.flush()
            except Exception as exc:
                drain_errors.append(str(exc))

        import threading
        stderr_thread = threading.Thread(target=drain_stderr, daemon=True)
        stderr_thread.start()

        metadata["endpoint"] = endpoint
        idle_out = (output / "generator-idle.stdout").open("x")
        idle_err = (output / "generator-idle.stderr").open("x")
        opened.extend([idle_out, idle_err])
        metadata["idle_command"] = idle_command(
            profile, endpoint, seed, output / "generator-idle", testkit_binary, backend)
        metadata["idle_started_ns"] = time.monotonic_ns() - sampler.started
        metadata["idle_started_unix_ns"] = time.time_ns()
        idle = subprocess.Popen(metadata["idle_command"], stdout=idle_out, stderr=idle_err)
        sampler.set_process("generator_idle", idle.pid)
        hold = wait_for_hold_start(
            output / "generator-idle/events.jsonl", idle,
            time.monotonic() + min(timeout_seconds, 90.0))
        retained = int(hold.get("retained", -1))
        established = int(hold.get("established", -1))
        metadata["idle_hold_start"] = hold
        if retained != int(profile["idle_connections"]) or established != int(profile["idle_connections"]):
            raise RuntimeError(
                f"idle setup incomplete: established={established} retained={retained} "
                f"requested={profile['idle_connections']}")

        if int(profile.get("active_publishers", 0)) > 0:
            load_out = (output / "generator-load.stdout").open("x")
            load_err = (output / "generator-load.stderr").open("x")
            opened.extend([load_out, load_err])
            metadata["load_command"] = load_command(
                profile, endpoint, seed, output / "generator-load", testkit_binary, backend)
            metadata["load_started_ns"] = time.monotonic_ns() - sampler.started
            metadata["load_started_unix_ns"] = time.time_ns()
            load = subprocess.Popen(metadata["load_command"], stdout=load_out, stderr=load_err)
            sampler.set_process("generator_load", load.pid)
            metadata["load_exit"] = load.wait(timeout=timeout_seconds)
        metadata["idle_exit"] = idle.wait(timeout=max(timeout_seconds, 180))
        if metadata["idle_exit"] != 0:
            metadata["status"] = "INVALID"
        if metadata.get("load_exit", 0) != 0:
            metadata["status"] = "INVALID"
        if metadata["status"] == "INCOMPLETE":
            metadata["status"] = "COMPLETE"
    except Exception as exc:
        metadata["status"] = "INVALID"
        metadata["error"] = str(exc)
    finally:
        Q0.stop_process(load)
        Q0.stop_process(idle)
        Q0.stop_process(broker, signal_first=True)
        if broker is not None:
            metadata["broker_exit"] = broker.returncode
            if broker.returncode != 0:
                metadata["status"] = "INVALID"
        if stderr_thread:
            stderr_thread.join(timeout=5)
            if stderr_thread.is_alive() or drain_errors:
                metadata["status"] = "INVALID"
                metadata["stderr_error"] = drain_errors or ["drain thread did not finish"]
        if broker is not None and broker.stderr is not None:
            broker.stderr.close()
        if sampler.thread.ident is not None:
            try:
                sampler.stop()
            except Exception as exc:
                metadata["status"] = "INVALID"
                metadata["sampler_error"] = str(exc)
        if socket_sampler.thread.ident is not None:
            try:
                socket_sampler.stop()
            except Exception as exc:
                metadata["status"] = "INVALID"
                metadata["socket_sampler_error"] = str(exc)
        for file in opened:
            file.close()
        metadata["wall_seconds"] = time.monotonic() - started
        if (output / "resources.jsonl").exists():
            try:
                metadata["resources"] = Q0.summarize_resources(
                    output / "resources.jsonl", sample_interval)
            except (OSError, ValueError, KeyError, TypeError) as exc:
                metadata.update(status="INVALID", resource_error=str(exc))
        write_json = output / "run.json"
        write_json.write_text(json.dumps(metadata, indent=2) + "\n")
    return metadata


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile-file", type=Path,
                        default=ROOT / "benchmarks/sparse-activity-profiles.json")
    parser.add_argument("--profiles", default="S-A-idle-10000,S-B-95p-5s-9900idle")
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--backend", choices=("rovqet", "nats"), default="rovqet")
    parser.add_argument("--broker", type=Path, default=ROOT / "target/release/rovqet")
    parser.add_argument("--testkit", type=Path, default=ROOT / "target/release/rovqet-testkit")
    parser.add_argument("--nats-server", type=Path,
                        default=Path("/tmp/rovqet-nats-server-2.11.10"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--timeout", type=int, default=300)
    parser.add_argument("--sample-interval", type=float, default=0.1)
    parser.add_argument("--allow-noncanonical", action="store_true",
                        help="permit a reduced smoke profile; canonical evidence must not use this")
    parser.add_argument("--run-name",
                        help="optional exact run-directory name (for a seed-ordered campaign)")
    return parser.parse_args()


def main():
    args = parse_args()
    profiles = load_profiles(args.profile_file)
    chosen = args.profiles.split(",")
    unknown = [name for name in chosen if name not in profiles]
    if unknown:
        raise SystemExit(f"unknown profiles: {unknown}")
    args.output.mkdir(parents=True, exist_ok=True)
    manifest_path = args.output / "manifest.json"
    manifest = {
        "schema": "rovqet-sparse-activity-manifest-v1",
        "profile_file": str(args.profile_file.resolve()),
        "profile_file_sha256": sha256(args.profile_file),
        "backend": args.backend,
        "repetitions": args.repetitions,
        "base_seed": args.seed,
        "runs": [],
    }
    if manifest_path.exists():
        manifest = json.loads(manifest_path.read_text())
    else:
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    for name in chosen:
        for index in range(args.repetitions):
            seed = args.seed + index
            run_name = args.run_name if args.repetitions == 1 and args.run_name else f"{name}-r{index + 1}"
            run_dir = args.output / run_name
            result = run_one(name, profiles[name], seed, run_dir, args.broker,
                             args.testkit, args.nats_server, args.backend,
                             args.timeout, args.sample_interval,
                             canonical=not args.allow_noncanonical)
            manifest["runs"].append({
                "directory": run_dir.name,
                "profile": name,
                "seed": seed,
                "backend": args.backend,
                "status": result.get("status"),
                "reason": result.get("reason") or result.get("error"),
            })
            manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
            (run_dir / "result.json").write_text(json.dumps(result, indent=2) + "\n")
            print(json.dumps({"profile": name, "seed": seed, "backend": args.backend,
                              "status": result.get("status"),
                              "reason": result.get("reason") or result.get("error")}))
            if result.get("status") == "NOT_RUN":
                continue
    return 0


if __name__ == "__main__":
    sys.exit(main())
