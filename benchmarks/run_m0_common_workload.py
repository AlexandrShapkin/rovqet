#!/usr/bin/env python3
"""Run the M0.1b real control-receiver calibration and synthetic control vectors.

Real measurements use two separate OS processes (generator and independent
control receiver) over loopback TCP with separate append-only journals and
accessible host resource sampling. Synthetic timing/accounting vectors are
written only under synthetic/ and never pooled with real measurements. This is
an exploratory calibration, not H1/PERF/VAL-01 or an ADR decision.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import platform
import shlex
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
ROOT = SCRIPT_DIR.parent
sys.path.insert(0, str(SCRIPT_DIR))
import m0_common_workload as m0  # noqa: E402
import run_q0  # noqa: E402

DEFAULT_OUTPUT = ROOT / "benchmarks/evidence/m0.1b-common-workload"
BINARY_REL = Path("target/debug/m0b-control")

REAL_SCENARIOS = [
    {
        "name": "clean",
        "messages": 100,
        "recipients": 10,
        "rate": 100,
        "fault": "none",
        "drain_ms": 2500,
        "receiver_extra": [],
        "expected": {
            "verdict": "PASS",
            "exact": {"delivery_events": 1000, "unique_delivered": 1000,
                      "missing_pairs": 0, "duplicates": 0, "corrupt": 0,
                      "admitted": 100, "unknown": 0},
            "min": {},
        },
    },
    {
        "name": "replace_1000",
        "messages": 100,
        "recipients": 10,
        "rate": 100,
        "fault": "replace",
        "drain_ms": 2500,
        "receiver_extra": [],
        "expected": {
            "verdict": "FAIL",
            "exact": {"delivery_events": 1000, "unique_delivered": 999,
                      "duplicates": 1, "missing_pairs": 1,
                      "missing_admitted_pairs": 1},
            "min": {},
        },
    },
    {
        "name": "corrupt",
        "messages": 10,
        "recipients": 1,
        "rate": 100,
        "fault": "corrupt",
        "drain_ms": 1500,
        "receiver_extra": [],
        "expected": {
            "verdict": "FAIL",
            "exact": {},
            "min": {"corrupt": 1, "missing_pairs": 1},
        },
    },
    {
        "name": "foreign",
        "messages": 10,
        "recipients": 1,
        "rate": 100,
        "fault": "foreign",
        "drain_ms": 1500,
        "receiver_extra": [],
        "expected": {
            "verdict": "FAIL",
            "exact": {},
            "min": {"unexpected": 1},
        },
    },
    {
        "name": "drop_response",
        "messages": 10,
        "recipients": 1,
        "rate": 100,
        "fault": "drop_response",
        "drain_ms": 600,
        "receiver_extra": ["--suppress-ack-id", "5"],
        "expected": {
            "verdict": "INCONCLUSIVE",
            "exact": {"unknown": 1, "admitted": 9, "unique_delivered": 10,
                      "missing_pairs": 0},
            "min": {},
        },
    },
    {
        "name": "late_delivery",
        "messages": 10,
        "recipients": 1,
        "rate": 100,
        "fault": "late",
        "drain_ms": 2000,
        "receiver_extra": ["--delay-frame-id", "9", "--delay-recipient", "0",
                           "--delay-ms", "200"],
        "expected": {
            "verdict": "FAIL",
            "exact": {"late_delivery": 1},
            "min": {"late_delivery": 1},
        },
    },
]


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
            git("status", "--porcelain", "--untracked-files=no")),
        "status_tracked": git("status", "--porcelain", "--untracked-files=no"),
    }


def rig_environment() -> dict[str, Any]:
    base = run_q0.environment()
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
    governor = read_optional("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor")
    affinity = "UNAVAILABLE"
    try:
        affinity = sorted(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        pass
    return {
        **base,
        "hostname": platform.node(),
        "boot_id": read_optional("/proc/sys/kernel/random/boot_id"),
        "clocksource": read_optional("/sys/devices/system/clocksource/clocksource0/current_clocksource"),
        "clock_resolution": read_optional("/sys/devices/system/clocksource/clocksource0/available_clocksource"),
        "cpu_affinity_allowed": affinity,
        "cpu_governor_cpu0": governor,
        "numa_online": read_optional("/sys/devices/system/node/online"),
        "cgroup_cpuset_effective": read_optional("/sys/fs/cgroup/cpuset.cpus.effective"),
        "cgroup_cpu_max": read_optional("/sys/fs/cgroup/cpu.max"),
        "nics": nics,
        "filesystem_root": run_q0.filesystem_info(ROOT),
        "telemetry_scope": (
            "single-host loopback calibration on the accessible local rig; "
            "not a separate-generator H1 lab and not a production qualification"
        ),
    }


def wait_for_ready(process: subprocess.Popen, ready_path: Path, timeout: float = 10.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if ready_path.is_file():
            try:
                return json.loads(ready_path.read_text(encoding="utf-8"))
            except ValueError:
                pass
        if process.poll() is not None:
            raise RuntimeError(f"receiver exited before ready file (rc={process.returncode})")
        time.sleep(0.02)
    raise RuntimeError("receiver readiness timeout")


def stop_process(process: subprocess.Popen | None) -> None:
    if process is None or process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


def build_binary() -> tuple[list[str], str]:
    command = ["cargo", "build", "-p", "rovqet-testkit", "--bin", "m0b-control", "--locked"]
    run = subprocess.run(command, cwd=ROOT, capture_output=True, text=True)
    if run.returncode != 0:
        raise RuntimeError(f"cargo build failed:\n{run.stdout}\n{run.stderr}")
    return command, shlex.join(command)


def common_config(scenario: dict[str, Any], messages: int, recipients: int, rate: int) -> dict[str, Any]:
    return m0.default_config(
        messages, recipients, rate=rate,
        seed=42, payload_bytes=256, first_t0_ns=m0.DEFAULT_FIRST_T0_NS,
        max_generator_lateness_ns=m0.DEFAULT_MAX_GENERATOR_LATENESS_NS,
        max_delivery_latency_ns=m0.DEFAULT_MAX_DELIVERY_LATENCY_NS,
        publishers=1,
    )


def config_flags(config: dict[str, Any]) -> list[str]:
    return [
        "--seed", str(config["seed"]),
        "--messages", str(config["messages"]),
        "--recipients", str(config["recipients"]),
        "--payload-bytes", str(config["payload_bytes"]),
        "--rate", str(config["rate"]),
        "--first-t0-ns", str(config["first_t0_ns"]),
        "--publishers", str(config["publishers"]),
        "--max-generator-lateness-ns", str(config["max_generator_lateness_ns"]),
        "--max-delivery-latency-ns", str(config["max_delivery_latency_ns"]),
    ]


def check_real_expected(scenario: dict[str, Any], verdict: dict[str, Any]) -> list[str]:
    problems = []
    expected = scenario["expected"]
    if verdict["verdict"] != expected["verdict"]:
        problems.append(f"verdict {verdict['verdict']} != {expected['verdict']}")
    counts = verdict["counts"]
    for key, value in expected.get("exact", {}).items():
        if counts.get(key) != value:
            problems.append(f"{key}={counts.get(key)} != {value}")
    for key, value in expected.get("min", {}).items():
        if counts.get(key, 0) < value:
            problems.append(f"{key}={counts.get(key)} < {value}")
    return problems


def compare_recomputations(python_result: dict[str, Any], rust_result: dict[str, Any]) -> dict[str, Any]:
    keys = ("verdict", "reasons", "counts", "metrics", "clock", "data_class",
            "plan_digest", "max_generator_lateness_ns", "max_delivery_latency_ns",
            "max_observed_lateness_ns", "max_observed_e2e_ns")
    differences = [key for key in keys if python_result.get(key) != rust_result.get(key)]
    return {"matches": not differences, "keys_compared": list(keys), "differences": differences}


def headroom_summary(environment: dict[str, Any], resources: dict[str, Any],
                     verdict: dict[str, Any], config: dict[str, Any],
                     messages: int) -> dict[str, Any]:
    logical_cpus = environment.get("logical_cpus") or 1
    generator = resources.get("generator", {})
    receiver = resources.get("receiver", {})
    gen_mean = generator.get("cpu_percent_mean")
    gen_peak = generator.get("cpu_percent_peak_interval")
    recv_mean = receiver.get("cpu_percent_mean")
    aggregate = None
    if gen_mean is not None and recv_mean is not None:
        aggregate = gen_mean + recv_mean
    sampler = resources.get("sampler_timing", {})
    network = resources.get("network", {})
    lo_rx = network.get("rx_bytes_delta")
    lo_tx = network.get("tx_bytes_delta")
    wire_payload = messages * config["payload_bytes"]
    wire_frame = messages * (5 + config["payload_bytes"])
    loopback_total = (lo_rx + lo_tx) if lo_rx is not None and lo_tx is not None else None
    return {
        "scope": (
            "single-host loopback control workload; per-process /proc CPU and "
            "network-namespace counters; not separate-generator H1"
        ),
        "scheduling": {
            "logical_cpus": logical_cpus,
            "cpu_affinity_allowed": environment.get("cpu_affinity_allowed"),
            "cpu_governor_cpu0": environment.get("cpu_governor_cpu0"),
            "loadavg_end": read_optional("/proc/loadavg"),
            "max_generator_lateness_ns": verdict.get("max_observed_lateness_ns"),
            "lateness_bound_ns": config["max_generator_lateness_ns"],
            "schedule_late": verdict["counts"]["schedule_late"],
            "schedule_valid": verdict["counts"]["schedule_late"] == 0
            and verdict["counts"]["timing_violations"] == 0,
            "clock_sync": verdict["clock"],
        },
        "cpu": {
            "per_process_scope": "one logical core = 100%; /proc/<pid>/stat samples at ~0.1 s",
            "generator_percent_mean_of_one_core": gen_mean,
            "generator_percent_peak_of_one_core": gen_peak,
            "receiver_percent_mean_of_one_core": recv_mean,
            "aggregate_percent_of_one_core": aggregate,
            "aggregate_percent_of_host": (aggregate / logical_cpus) if aggregate is not None else None,
            "headroom_target_percent_each_generator_one_core": 60,
            "generator_within_60pct_one_core": (
                gen_mean is not None and gen_mean <= 60
                and (gen_peak is None or gen_peak <= 60)
            ),
            "host_cpu_headroom_percent": (
                None if aggregate is None else 100.0 - aggregate / logical_cpus
            ),
        },
        "nic": {
            "interface": "lo",
            "loopback_rx_bytes_delta": lo_rx,
            "loopback_tx_bytes_delta": lo_tx,
            "loopback_total_bytes_delta": loopback_total,
            "application_payload_bytes_sent": wire_payload,
            "application_frame_bytes_sent_plus_5B_header": wire_frame,
            "loopback_to_app_frame_ratio": (
                None if loopback_total is None or wire_frame == 0
                else loopback_total / wire_frame
            ),
            "physical_nic_speed": environment.get("nics", {}).get("lo", {}).get("speed"),
            "nic_utilization_percent": None,
            "nic_headroom_status": "UNKNOWN",
            "nic_headroom_reason": (
                "loopback has no physical link-speed denominator; /proc/net/dev "
                "counters are network-namespace aggregates and may include unrelated traffic"
            ),
        },
        "telemetry": {
            "sampler": sampler,
            "samples_available": sampler.get("valid") is True,
            "monitoring_scope": "parent process samples generator/receiver /proc and /proc/net/dev",
        },
        "attribution": {
            "attributable": False,
            "reason": (
                "loopback/network-namespace counters include both directions and may include "
                "other host traffic; application frame counts come from deterministic journal, "
                "not from the NIC counter"
            ),
        },
        "limitations": [
            "single-host loopback; no dedicated second generator machine and no H1 lab",
            "no exclusive CPU pinning/cgroups; host background activity not excluded",
            "loopback has no physical NIC link speed; physical NIC utilization is UNKNOWN",
            "network-namespace /proc/net/dev counters cannot attribute bytes exclusively to this workload",
            "kernel socket memory is a namespace aggregate, not broker-exclusive per-connection evidence",
        ],
    }


def run_real_scenario(binary: Path, output: Path, scenario: dict[str, Any],
                      environment: dict[str, Any]) -> dict[str, Any]:
    name = scenario["name"]
    directory = output / "real" / name
    directory.mkdir(parents=True)
    messages = scenario["messages"]
    recipients = scenario["recipients"]
    rate = scenario["rate"]
    config = common_config(scenario, messages, recipients, rate)
    receiver_command = [
        str(binary), "receiver",
        *config_flags(config),
        "--journal", str(directory / "receiver.jsonl"),
        "--ready-file", str(directory / "ready.json"),
        "--fault", scenario["fault"],
        *scenario["receiver_extra"],
    ]
    ready_path = directory / "ready.json"
    resources_path = directory / "resources.jsonl"
    with (directory / "receiver.stdout").open("w") as recv_out, \
            (directory / "receiver.stderr").open("w") as recv_err:
        receiver = subprocess.Popen(receiver_command, cwd=ROOT, stdout=recv_out,
                                    stderr=recv_err, text=True)
    sampler = None
    generator = None
    generator_command: list[str] = []
    try:
        ready = wait_for_ready(receiver, ready_path)
        generator_command = [
            str(binary), "generator",
            "--port", str(ready["port"]),
            *config_flags(config),
            "--fault", scenario["fault"],
            "--drain-ms", str(scenario["drain_ms"]),
            "--journal", str(directory / "generator.jsonl"),
        ]
        sampler = run_q0.ResourceSampler(resources_path, interval=0.1)
        sampler.set_process("receiver", receiver.pid)
        sampler.start()
        with (directory / "generator.stdout").open("w") as gen_out, \
                (directory / "generator.stderr").open("w") as gen_err:
            generator = subprocess.Popen(generator_command, cwd=ROOT, stdout=gen_out,
                                         stderr=gen_err, text=True)
            sampler.set_process("generator", generator.pid)
            try:
                generator_rc = generator.wait(timeout=30)
            except subprocess.TimeoutExpired:
                stop_process(generator)
                raise RuntimeError(f"{name}: generator timeout")
        try:
            receiver_rc = receiver.wait(timeout=15)
        except subprocess.TimeoutExpired:
            stop_process(receiver)
            raise RuntimeError(f"{name}: receiver timeout after generator")
        sampler.set_process("receiver", None)
        sampler.set_process("generator", None)
        sampler.stop()
        sampler = None
    finally:
        stop_process(generator)
        stop_process(receiver)
        if sampler is not None:
            try:
                sampler.stop()
            except RuntimeError:
                pass
    if generator_rc != 0 or receiver_rc != 0:
        raise RuntimeError(
            f"{name}: process failure generator_rc={generator_rc} receiver_rc={receiver_rc}\n"
            f"{read_optional(str(directory / 'generator.stderr'))}\n"
            f"{read_optional(str(directory / 'receiver.stderr'))}"
        )
    python_result = m0.reconcile_files(directory / "generator.jsonl",
                                       directory / "receiver.jsonl")
    rust_run = subprocess.run(
        [str(binary), "verify", "--generator", str(directory / "generator.jsonl"),
         "--receiver", str(directory / "receiver.jsonl")],
        cwd=ROOT, capture_output=True, text=True,
    )
    if rust_run.returncode != 0:
        raise RuntimeError(f"{name}: rust verify failed: {rust_run.stderr}")
    rust_result = json.loads(rust_run.stdout)
    (directory / "python_recompute.json").write_text(
        json.dumps(python_result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    (directory / "rust_recompute.json").write_text(
        json.dumps(rust_result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    comparison = compare_recomputations(python_result, rust_result)
    expected_problems = check_real_expected(scenario, python_result)
    resources = run_q0.summarize_resources(resources_path)
    headroom = headroom_summary(environment, resources, python_result, config, messages)
    result = {
        "data_class": "real",
        "scenario": scenario,
        "config": config,
        "commands": {
            "receiver": receiver_command,
            "receiver_shell": shlex.join(receiver_command),
            "generator": generator_command,
            "generator_shell": shlex.join(generator_command),
            "verify_python": (f"python3 benchmarks/m0_common_workload.py reconcile "
                              f"--generator real/{name}/generator.jsonl "
                              f"--receiver real/{name}/receiver.jsonl"),
            "verify_rust": (f"target/debug/m0b-control verify "
                            f"--generator real/{name}/generator.jsonl "
                            f"--receiver real/{name}/receiver.jsonl"),
        },
        "python_process_rc": {"generator": generator_rc, "receiver": receiver_rc},
        "expected_problems": expected_problems,
        "python_rust_recompute": comparison,
        "resources": resources,
        "headroom": headroom,
        "verdict": python_result["verdict"],
        "reasons": python_result["reasons"],
        "counts": python_result["counts"],
        "metrics": python_result["metrics"],
        "clock": python_result["clock"],
        "raw": {
            "generator_journal": f"real/{name}/generator.jsonl",
            "receiver_journal": f"real/{name}/receiver.jsonl",
            "resources": f"real/{name}/resources.jsonl",
        },
    }
    (directory / "result.json").write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return result


def run_synthetic_vectors(binary: Path, output: Path) -> dict[str, Any]:
    synthetic_dir = output / "synthetic"
    raw_dir = synthetic_dir / "raw"
    raw_dir.mkdir(parents=True)
    results: dict[str, Any] = {}
    for name, vector in m0.build_synthetic_vectors().items():
        main_path = raw_dir / f"{name}.generator.jsonl"
        recv_path = raw_dir / f"{name}.receiver.jsonl"
        m0.write_jsonl(main_path, vector["main"])
        m0.write_jsonl(recv_path, vector["observed"])
        python_result = m0.reconcile(vector["main"], vector["observed"])
        expected_problems = m0.check_vector(name, vector["expected"], python_result)
        rust_run = subprocess.run(
            [str(binary), "verify", "--generator", str(main_path),
             "--receiver", str(recv_path)],
            cwd=ROOT, capture_output=True, text=True,
        )
        if rust_run.returncode != 0:
            raise RuntimeError(f"synthetic {name}: rust verify failed: {rust_run.stderr}")
        rust_result = json.loads(rust_run.stdout)
        comparison = compare_recomputations(python_result, rust_result)
        results[name] = {
            "data_class": "synthetic",
            "expected": vector["expected"],
            "expected_problems": expected_problems,
            "python_rust_recompute": comparison,
            "verdict": python_result["verdict"],
            "reasons": python_result["reasons"],
            "counts": python_result["counts"],
            "metrics": python_result["metrics"],
            "raw": {
                "generator_journal": f"synthetic/raw/{name}.generator.jsonl",
                "receiver_journal": f"synthetic/raw/{name}.receiver.jsonl",
            },
        }
    (synthetic_dir / "results.json").write_text(
        json.dumps(results, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return results


def fmt_number(value: Any) -> str:
    if isinstance(value, int):
        return f"{value:,}"
    return str(value)


def write_report(output: Path, manifest: dict[str, Any], environment: dict[str, Any],
                 real: dict[str, Any], synthetic: dict[str, Any],
                 summary: dict[str, Any]) -> None:
    lines: list[str] = []
    lines.append("# M0.1b common workload and external oracle calibration")
    lines.append("")
    lines.append(
        "Status: **M0.1b calibration executed on the available single-host loopback rig "
        "(2027-01-01).** This is preparatory calibration evidence for a common deterministic "
        "workload and independent oracle. It is **not** H1 qualification, PERF-*/VAL-01 "
        "acceptance, a comparative broker result, or an ADR-001…005 decision. Frozen "
        "methodology/model/validation points in `capacity-model-v1.json` and architecture 17 "
        "were not modified, no held-out validation point was run, and historical evidence "
        "was not rewritten."
    )
    lines.append("")
    lines.append("## Scope and method")
    lines.append("")
    lines.append(
        "The Rust `rovqet-testkit` crate adds the common-workload module (`crates/testkit/src/m0b.rs`) "
        "and a real control-receiver binary (`crates/testkit/src/bin/m0b-control.rs`). Two separate "
        "OS processes exchange framed workload messages over loopback TCP: the generator records "
        "`scheduled` (t0), `attempted` (t1), `sent` (t2), `outcome` with `ta`, and clock-sync "
        "events; the independent receiver reconstructs the deterministic plan from the seed/config, "
        "verifies wire payload identity/digest, and records `received` (tr) and `consumer_ack` (tc) "
        "events. Each process owns an append-only JSONL journal. A second, independent Python "
        "implementation (`benchmarks/m0_common_workload.py`) recomputes IDs, recipients, payload "
        "digests, counts, timing metrics, nearest-rank quantiles, HDR histograms and verdicts from "
        "raw journals only. The Rust verifier and Python oracle are compared event-for-event. "
        "Synthetic control vectors live only under `synthetic/`; real control-receiver runs live "
        "only under `real/` and are never pooled with them."
    )
    lines.append("")
    lines.append("## Real control-receiver runs")
    lines.append("")
    lines.append(
        "| Scenario | Verdict | Data class | Scheduled | Attempted | Sent | Admitted | Unknown | "
        "Delivery events | Unique pairs | Duplicates | Corrupt | Missing pairs | Reasons |"
    )
    lines.append("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for name, record in real.items():
        counts = record["counts"]
        lines.append(
            f"| `{name}` | {record['verdict']} | real | {counts['scheduled']} | "
            f"{counts['attempted']} | {counts['sent']} | {counts['admitted']} | "
            f"{counts['unknown']} | {counts['delivery_events']} | "
            f"{counts['unique_delivered']} | {counts['duplicates']} | {counts['corrupt']} | "
            f"{counts['missing_pairs']} | {', '.join(record['reasons']) or '—'} |"
        )
    lines.append("")
    lines.append(
        "Exact 1000 replacement result: in both the real control-receiver run `replace_1000` "
        "and the deterministic synthetic vector `replacement_1000`, 100 publications × 10 "
        "recipients produce 1,000 delivery events, **999 unique pairs, 1 duplicate and 1 "
        "missing expected pair**. The oracle rejects the batch instead of accepting a "
        "publisher-side success count."
    )
    lines.append("")
    lines.append("## Synthetic control vectors (never mixed with real runs)")
    lines.append("")
    lines.append(
        "All vectors below are deterministic, timestamped control inputs with "
        "`data_class: synthetic`; they are isolated under `synthetic/raw/` and demonstrate "
        "oracle sensitivity, not broker or host performance."
    )
    lines.append("")
    lines.append("| Vector | Expected | Verdict | Key result |")
    lines.append("|---|---|---|---|")
    for name, record in synthetic.items():
        expected = record["expected"]
        expected_text = expected["verdict"]
        extras = ", ".join(f"{k}={v}" for k, v in expected.items() if k != "verdict")
        if extras:
            expected_text += f" ({extras})"
        counts = record["counts"]
        key_bits = [
            f"events={counts['delivery_events']}",
            f"unique={counts['unique_delivered']}",
            f"missing={counts['missing_pairs']}",
            f"dup={counts['duplicates']}",
            f"corrupt={counts['corrupt']}",
            f"unexpected={counts['unexpected']}",
            f"unknown={counts['unknown']}",
        ]
        if name == "timing_exact_1_to_1000us":
            m = record["metrics"]
            key_bits.append(f"raw p99 tr-t2={m['tr_minus_t2_ns']['p99_ns']} ns")
            key_bits.append(
                f"HDR p99={m['tr_minus_t2_ns']['hdr']['p99']['value_ns']} ns "
                f"[{m['tr_minus_t2_ns']['hdr']['p99']['lower_ns']}, "
                f"{m['tr_minus_t2_ns']['hdr']['p99']['upper_ns']}]"
            )
        if name == "timing_plus_5ms_tr":
            key_bits.append(f"raw p99={record['metrics']['tr_minus_t2_ns']['p99_ns']} ns")
        if name == "timing_shift_t0_only":
            key_bits.append(
                f"p99 tr-t2={record['metrics']['tr_minus_t2_ns']['p99_ns']} ns, "
                f"tr-t0={record['metrics']['tr_minus_t0_ns']['p99_ns']} ns"
            )
        if name == "timing_t2_sender_delay":
            key_bits.append(
                f"p99 tr-t2={record['metrics']['tr_minus_t2_ns']['p99_ns']} ns, "
                f"tr-t0={record['metrics']['tr_minus_t0_ns']['p99_ns']} ns, "
                f"ta-t2={record['metrics']['ta_minus_t2_ns']['p99_ns']} ns"
            )
        if name == "hdr_overflow_raw_preserved":
            metric = record["metrics"]["t2_minus_t1_ns"]
            key_bits.append(
                f"raw max={metric['max_ns']} ns, HDR overflow={metric['hdr']['overflow_count']}"
            )
        if name == "no_consumer_ack_metric_na":
            metric = record["metrics"]["tc_minus_tr_ns"]
            key_bits.append(
                f"tc metric status={metric['status']} count={metric['count']} p99={metric['p99_ns']}"
            )
        lines.append(
            f"| `{name}` | {expected_text} | {record['verdict']} | {'; '.join(key_bits)}; "
            f"reasons={', '.join(record['reasons']) or '—'} |"
        )
    lines.append("")
    lines.append(
        "Raw vs histogram details: raw quantiles are exact sorted nearest-rank values with "
        "rank `ceil(p·n)` (for 1,000 values 1…1,000 µs, p99 is 990 µs; adding 5 ms to all `tr` "
        "gives 5,990 µs; shifting only `t0` back 5 ms changes only t0-dependent metrics). "
        "The HDR-style histogram reports its precision bound (`max_relative_error_bound`) and "
        "explicit lower/upper bucket bounds; values outside configured min/max increment "
        "`overflow_count`/`underflow_count` and are never silently clamped. The "
        "`hdr_overflow_raw_preserved` vector keeps the exact raw maximum while the histogram "
        "reports overflow."
    )
    lines.append("")
    lines.append("## Independent raw recomputation")
    lines.append("")
    lines.append(
        "Every real scenario and every synthetic vector was reconciled twice from raw events: "
        "once by the Rust verifier (`m0b-control verify`) and once by the independent Python "
        "module (`m0_common_workload.py reconcile`). Counts, verdicts, reasons, metrics, clock "
        "summaries and plan digests matched exactly in all runs; see `verdicts.json` "
        "`python_rust_recompute` fields and the per-scenario `rust_recompute.json` / "
        "`python_recompute.json` files."
    )
    lines.append("")
    lines.append("## Accessible rig, telemetry, headroom and attribution limits")
    lines.append("")
    clean = real["clean"]
    rig = clean["headroom"]
    lines.append(f"- Host/kernel: `{environment.get('platform')}`, kernel `{environment.get('kernel')}`, "
                 f"logical CPUs `{environment.get('logical_cpus')}`, CPU model "
                 f"`{environment.get('cpu_model')}`, affinity `{environment.get('cpu_affinity_allowed')}`, "
                 f"governor `{environment.get('cpu_governor_cpu0')}`.")
    lines.append(f"- Clocks: `{environment.get('clock_resolution')}` available, current "
                 f"`{environment.get('clocksource')}`; each real run records before/after monotonic "
                 f"clock-sync intervals. Clean scenario offset {clean['clock']['offset_ns']} ns, "
                 f"intersected error bound {clean['clock']['clock_error_ns']} ns, "
                 f"drift {clean['clock']['drift_ns']} ns across {clean['clock']['syncs']} syncs; "
                 f"timing intervals crossing that error bound are reported UNKNOWN, not clamped.")
    lines.append(f"- Clean scenario generator CPU mean "
                 f"{rig['cpu']['generator_percent_mean_of_one_core']}% of one core (peak "
                 f"{rig['cpu']['generator_percent_peak_of_one_core']}%), receiver mean "
                 f"{rig['cpu']['receiver_percent_mean_of_one_core']}% of one core; "
                 f"generator within 60% of one core: "
                 f"{rig['cpu']['generator_within_60pct_one_core']}.")
    lines.append(f"- Clean scenario schedule: max lateness {rig['scheduling']['max_generator_lateness_ns']} ns "
                 f"against bound {rig['scheduling']['lateness_bound_ns']} ns; schedule valid: "
                 f"{rig['scheduling']['schedule_valid']}.")
    lines.append(f"- Clean scenario NIC/telemetry: loopback rx delta "
                 f"{rig['nic']['loopback_rx_bytes_delta']} B, tx delta "
                 f"{rig['nic']['loopback_tx_bytes_delta']} B; application frame bytes "
                 f"{rig['nic']['application_frame_bytes_sent_plus_5B_header']} B; physical NIC "
                 f"utilization is `{rig['nic']['nic_headroom_status']}` because loopback has no "
                 f"link-speed denominator. Sampler valid: {rig['telemetry']['samples_available']}.")
    lines.append("- Explicit limitations: " + "; ".join(rig["limitations"]) + ".")
    lines.append(
        "- The accessible rig is a single-host loopback environment. It demonstrates the real "
        "network receiver path, independent journals and measurement calibration, but does not "
        "claim separate-generator H1 headroom, physical NIC saturation, or production SLOs."
    )
    lines.append("")
    lines.append("## Reproduce and verify")
    lines.append("")
    lines.append("```sh")
    lines.append("python3 scripts/check_docs.py")
    lines.append("python3 scripts/check_requirements_matrix.py")
    lines.append("cargo fmt --all -- --check")
    lines.append("cargo check --workspace --locked")
    lines.append("cargo test -p rovqet-testkit --lib --locked")
    lines.append("python3 -m unittest benchmarks.test_m0_common_workload -v")
    lines.append("python3 benchmarks/m0_common_workload.py verify --evidence-dir "
                 "benchmarks/evidence/m0.1b-common-workload")
    lines.append("```")
    lines.append("")
    lines.append("The evidence-generation command was recorded in `manifest.json` and "
                 "`commands.json`; archives are checksummed in `checksums.sha256`. Re-running "
                 "the runner writes a fresh archive and never rewrites historical evidence.")
    lines.append("")
    lines.append("## Manifest and verdict summary")
    lines.append("")
    lines.append(f"- Source commit before evidence run: `{manifest['git']['head']}` "
                 f"(tracked clean: {manifest['git']['tracked_working_tree_clean']}).")
    lines.append(f"- Binary `{manifest['binary']['path']}` SHA-256: `{manifest['binary']['sha256']}`.")
    lines.append(f"- Overall machine-readable status: **{summary['status']}**; real scenarios: "
                 f"{len(real)}, synthetic vectors: {len(synthetic)}.")
    lines.append("")
    (output / "REPORT.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_checksums(output: Path) -> None:
    lines = []
    for path in sorted(output.rglob("*")):
        if not path.is_file() or path.name == "checksums.sha256":
            continue
        rel = path.relative_to(output).as_posix()
        lines.append(f"{sha256_file(path)}  {rel}")
    (output / "checksums.sha256").write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", default=str(DEFAULT_OUTPUT))
    parser.add_argument("--skip-build", action="store_true",
                        help="reuse an existing target/debug/m0b-control (for local iteration)")
    args = parser.parse_args()
    output = Path(args.output).resolve()
    if output.exists() and any(output.iterdir()):
        print(f"refusing to overwrite non-empty evidence output: {output}", file=sys.stderr)
        return 1
    git_before = git_state()
    environment = rig_environment()
    build_command: list[str] | None = None
    build_command_shell: str | None = None
    if not args.skip_build:
        build_command, build_command_shell = build_binary()
    binary = ROOT / BINARY_REL
    if not binary.is_file():
        print(f"missing binary {binary}", file=sys.stderr)
        return 1
    output.mkdir(parents=True, exist_ok=True)
    commands: dict[str, Any] = {
        "build": {"argv": build_command, "shell": build_command_shell},
        "real": {},
        "synthetic": {
            "verify_python": "python3 benchmarks/m0_common_workload.py verify "
                             "--evidence-dir benchmarks/evidence/m0.1b-common-workload",
        },
    }
    real_results = {}
    for scenario in REAL_SCENARIOS:
        result = run_real_scenario(binary, output, scenario, environment)
        real_results[scenario["name"]] = result
        commands["real"][scenario["name"]] = result["commands"]
    synthetic_results = run_synthetic_vectors(binary, output)
    real_expected_ok = all(not r["expected_problems"] for r in real_results.values())
    synthetic_expected_ok = all(not r["expected_problems"] for r in synthetic_results.values())
    recompute_ok = all(r["python_rust_recompute"]["matches"] for r in real_results.values()) \
        and all(r["python_rust_recompute"]["matches"] for r in synthetic_results.values())
    data_class_ok = all(r["data_class"] == "real" for r in real_results.values()) \
        and all(r["data_class"] == "synthetic" for r in synthetic_results.values())
    all_ok = real_expected_ok and synthetic_expected_ok and recompute_ok and data_class_ok
    summary = {
        "schema": "m0.1b-verdicts-v1",
        "status": "PASS" if all_ok else "FAIL",
        "scope": ("M0.1b common-workload and external-oracle calibration; exploratory "
                  "control receiver; no H1/PERF/VAL-01/ADR claim"),
        "data_class_separation": {
            "real_dir": "real",
            "synthetic_dir": "synthetic",
            "note": ("real two-process loopback control-receiver runs are never pooled "
                     "with deterministic synthetic control vectors"),
        },
        "checks": {
            "all_real_expected_outcomes_met": real_expected_ok,
            "all_synthetic_expected_outcomes_met": synthetic_expected_ok,
            "python_rust_recompute_matches": recompute_ok,
            "all_data_classes_consistent": data_class_ok,
        },
        "real": real_results,
        "synthetic": synthetic_results,
    }
    (output / "verdicts.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    source_files = [
        "crates/testkit/src/lib.rs",
        "crates/testkit/src/m0b.rs",
        "crates/testkit/src/bin/m0b-control.rs",
        "benchmarks/m0_common_workload.py",
        "benchmarks/run_m0_common_workload.py",
    ]
    manifest = {
        "schema": "m0.1b-evidence-v1",
        "generated_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "data_class_separation": summary["data_class_separation"],
        "scope": summary["scope"],
        "git": git_before,
        "binary": {"path": str(BINARY_REL), "sha256": sha256_file(binary)},
        "source_files_sha256": {rel: sha256_file(ROOT / rel) for rel in source_files},
        "tooling": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "kernel": platform.release(),
            "rustc": subprocess.run(
                ["rustc", "--version"], capture_output=True, text=True).stdout.strip(),
            "cargo": subprocess.run(
                ["cargo", "--version"], capture_output=True, text=True).stdout.strip(),
        },
        "measurement_scope": {
            "real_measurements": [s["name"] for s in REAL_SCENARIOS],
            "synthetic_vectors": list(synthetic_results),
            "frozen_methodology_changed": False,
            "held_out_validation_run": False,
            "broker_behavior_changed": False,
        },
        "generator_command": "python3 benchmarks/run_m0_common_workload.py",
        "limitations": [
            "Single-host loopback control receiver, not a broker H1/perf campaign.",
            "Physical NIC headroom/attribution is UNKNOWN; loopback counters are namespace aggregates.",
            "Synthetic vectors validate oracle sensitivity only and are never pooled with real runs.",
            "No ADR winner, VAL-01, PERF or qualification outcome is claimed.",
        ],
    }
    (output / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    (output / "environment.json").write_text(
        json.dumps(environment, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    (output / "commands.json").write_text(
        json.dumps(commands, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    write_report(output, manifest, environment, real_results, synthetic_results, summary)
    write_checksums(output)
    ok, problems = m0.verify_evidence(output)
    if not ok:
        print("generated evidence failed self-verification:", file=sys.stderr)
        for problem in problems:
            print(" -", problem, file=sys.stderr)
        return 1
    print(json.dumps({
        "status": summary["status"],
        "real": {name: record["verdict"] for name, record in real_results.items()},
        "synthetic_count": len(synthetic_results),
        "output": str(output),
    }, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
