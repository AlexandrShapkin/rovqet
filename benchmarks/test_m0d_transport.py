#!/usr/bin/env python3
"""Boundary regression tests for the M0.1d transport journals and oracle."""
from __future__ import annotations

import copy
import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
import m0_common_workload as m0  # noqa: E402
import m0d_oracle as oracle  # noqa: E402


def base_config(transport: str = "tcp_tls13", mode: str = "workload") -> dict:
    return {
        "run": "synthetic-run",
        "profile": "synthetic",
        "mode": mode,
        "transport": transport,
        "address_family": "ipv4",
        "seed": 42,
        "messages": 2 if mode == "workload" else 0,
        "recipients": 1 if mode == "workload" else 0,
        "publishers": 1,
        "payload_bytes": 64,
        "rate": 10,
        "interval_ns": 100_000_000,
        "first_t0_ns": 50_000_000,
        "idle_connections": 0,
        "clients": 1,
        "reconnect_attempts": 1,
        "reconnect_backoff_ms": 0,
        "max_generator_lateness_ns": 5_000_000,
        "max_delivery_latency_ns": 100_000_000,
        "max_frame_bytes": 70000,
        "queue_depth": 64,
        "max_sessions": 16,
        "max_inflight": 4,
        "setup_concurrency": 4,
        "quic_max_concurrent_bidi_streams": 4,
        "quic_max_concurrent_uni_streams": 0,
        "quic_receive_window": 1048576,
        "quic_send_window": 1048576,
        "quic_datagram_receive_buffer_bytes": 65536,
        "quic_datagram_send_buffer_bytes": 65536,
        "tcp_recv_buffer_bytes": 262144,
        "tcp_send_buffer_bytes": 262144,
        "handshake_timeout_ms": 5000,
        "io_timeout_ms": 5000,
        "drain_ms": 100,
        "rebind_after_id": None,
    }


def run_start(role: str, config: dict, at: int = 1000) -> dict:
    return {
        "event": "run_start",
        "run": config["run"],
        "role": role,
        "transport": config["transport"],
        "address_family": config["address_family"],
        "mode": config["mode"],
        "profile": config["profile"],
        "data_class": "real",
        "schema": 1,
        "at_local_ns": at,
        "config": copy.deepcopy(config),
    }


def session(side: str, session_id: int, transport: str, recipient=None, peer_cert=None) -> dict:
    return {
        "event": "session",
        "session_id": session_id,
        "side": side,
        "transport": transport,
        "address_family": "ipv4",
        "remote_addr": "127.0.0.1:40000" if side == "client" else "127.0.0.1:50000",
        "local_port": 40000 if side == "client" else 50000,
        "connect_start_ns": 100,
        "handshake_start_ns": 150,
        "handshake_complete_ns": 300,
        "success": True,
        "tls_version": "TLSv1_3",
        "alpn": "rovqet-m0d/1",
        "server_name": "localhost" if side == "client" else None,
        "peer_cert_sha256": peer_cert,
        "failure_kind": None,
        "attempt_index": None,
        "client_id": None,
        "recipient": recipient,
        "idle": False,
    }


def run_end(cpu: int, rss: int, starttime: int, sessions: int | None = None) -> dict:
    return {
        "event": "run_end",
        "at_local_ns": 4000,
        "frames_expected": None,
        "frames_received": None,
        "sessions_expected": sessions,
        "sessions_established": sessions,
        "note": None,
        "cpu_user_ticks": cpu,
        "cpu_system_ticks": 0,
        "max_rss_kb": rss,
        "process_starttime_ticks": starttime,
    }


def clock_events() -> list[dict]:
    events = []
    for phase in ("before", "after"):
        events.append({
            "event": "clock_sync",
            "phase": phase,
            "t_g_send_ns": 1000,
            "t_g_recv_ns": 2000,
            "t_r_recv_ns": 1500,
            "t_r_send_ns": 1500,
            "rtt_ns": 1000,
            "offset_ns": 0,
            "max_error_ns": 500,
        })
    return events


def build_reliable_fixture(root: Path, transport: str = "tcp_tls13") -> dict:
    config = base_config(transport)
    cfg_keys = (
        "seed", "messages", "recipients", "payload_bytes", "rate", "interval_ns",
        "first_t0_ns", "publishers", "max_generator_lateness_ns", "max_delivery_latency_ns",
    )
    plan = m0.build_plan({k: config[k] for k in cfg_keys})
    gen = [run_start("generator", config), session("client", 2, transport, peer_cert="a" * 64)]
    gen.extend(clock_events())
    server = [run_start("server", config), session("server", 1, transport, recipient=0), session("server", 2, transport)]
    receiver = [run_start("receiver", config), session("client", 1, transport, recipient=0, peer_cert="a" * 64), {
        "event": "subscribed", "recipient": 0, "transport": transport, "at_local_ns": 500,
    }]
    gen.append({"event": "workload_start", "at_local_ns": 0})
    for idx, m in enumerate(plan["messages"]):
        t0 = m["t0_ns"]
        t1 = t0 + 100
        t2i = t1 + 100
        t2c = t2i + 100
        tr = t2c - 10  # signed negative observation within clock error
        gen.extend([
            {"event": "scheduled", "id": m["id"], "publisher": m["publisher"],
             "recipients": m["recipients"], "digest": m["digest"],
             "payload_bytes": m["payload_bytes"], "t0_ns": t0},
            {"event": "attempted", "id": m["id"], "attempt": 0, "t1_ns": t1},
            {"event": "send_invocation", "id": m["id"], "attempt": 0, "t2_invoke_ns": t2i},
            {"event": "send_completion", "id": m["id"], "attempt": 0,
             "status": "completed", "t2_complete_ns": t2c, "error": None},
            {"event": "outcome", "id": m["id"], "attempt": 0, "outcome": "admitted",
             "ta_ns": t2c + 20, "note": None},
        ])
        server.append({
            "event": "admission", "id": m["id"], "attempt": 0, "outcome": "admitted",
            "at_local_ns": 5000 + idx, "recipients": 1, "note": None,
        })
        receiver.append({
            "event": "received", "id": m["id"], "publisher": m["publisher"],
            "recipient": 0, "tr_local_ns": tr, "digest": m["digest"],
            "payload_bytes": m["payload_bytes"], "identity_ok": True, "complete": True,
        })
    gen.append(run_end(2, 1000, 111))
    server.append(run_end(3, 2000, 222, sessions=2))
    receiver.append(run_end(4, 3000, 333, sessions=1))
    return {
        "config": config,
        "journals": {"generator.jsonl": gen, "receiver.jsonl": receiver, "server.jsonl": server},
        "resources": [
            {"t_ns": 100, "pid": 10, "role": "server", "cpu_user_ticks": 0,
             "cpu_system_ticks": 0, "rss_kb": 2000, "fd_count": 3,
             "process_starttime_ticks": 222},
            {"t_ns": 100, "pid": 11, "role": "receiver", "cpu_user_ticks": 0,
             "cpu_system_ticks": 0, "rss_kb": 3000, "fd_count": 3,
             "process_starttime_ticks": 333},
            {"t_ns": 100, "pid": 12, "role": "generator", "cpu_user_ticks": 0,
             "cpu_system_ticks": 0, "rss_kb": 1000, "fd_count": 3,
             "process_starttime_ticks": 111},
        ],
    }


def build_datagram_fixture(root: Path, with_receipt: bool = True) -> dict:
    config = base_config("quic_datagram")
    cfg_keys = (
        "seed", "messages", "recipients", "payload_bytes", "rate", "interval_ns",
        "first_t0_ns", "publishers", "max_generator_lateness_ns", "max_delivery_latency_ns",
    )
    plan = m0.build_plan({k: config[k] for k in cfg_keys})
    gen = [run_start("generator", config), session("client", 2, "quic_datagram")]
    gen.extend(clock_events())
    server = [run_start("server", config), session("server", 1, "quic_datagram", recipient=0),
              session("server", 2, "quic_datagram")]
    receiver = [run_start("receiver", config), session("client", 1, "quic_datagram", recipient=0),
                {"event": "subscribed", "recipient": 0, "transport": "quic_datagram", "at_local_ns": 500}]
    first = plan["messages"][0]
    gen.append({"event": "workload_start", "at_local_ns": 0})
    for m in plan["messages"]:
        gen.extend([
            {"event": "scheduled", "id": m["id"], "publisher": m["publisher"],
             "recipients": m["recipients"], "digest": m["digest"],
             "payload_bytes": m["payload_bytes"], "t0_ns": m["t0_ns"]},
            {"event": "attempted", "id": m["id"], "attempt": 0, "t1_ns": m["t0_ns"] + 10},
            {"event": "send_invocation", "id": m["id"], "attempt": 0, "t2_invoke_ns": m["t0_ns"] + 20},
            {"event": "send_completion", "id": m["id"], "attempt": 0, "status": "completed",
             "t2_complete_ns": m["t0_ns"] + 30, "error": None},
            {"event": "outcome", "id": m["id"], "attempt": 0, "outcome": "unknown",
             "ta_ns": None, "note": "unreliable_datagram_no_ack"},
        ])
    if with_receipt:
        receiver.append({
            "event": "datagram_received", "id": first["id"],
            "publisher": first["publisher"], "recipient": 0,
            "tr_local_ns": first["t0_ns"] + 35, "digest": first["digest"],
            "payload_bytes": first["payload_bytes"], "identity_ok": True,
            "complete": True, "declared_length_ok": True,
        })
    gen.append(run_end(2, 1000, 111))
    server.append(run_end(3, 2000, 222, sessions=2))
    receiver.append(run_end(4, 3000, 333, sessions=1))
    return {
        "config": config,
        "journals": {"generator.jsonl": gen, "receiver.jsonl": receiver, "server.jsonl": server},
        "resources": [
            {"t_ns": 100, "pid": 10, "role": "server", "cpu_user_ticks": 0,
             "cpu_system_ticks": 0, "rss_kb": 2000, "fd_count": 3,
             "process_starttime_ticks": 222},
            {"t_ns": 100, "pid": 11, "role": "receiver", "cpu_user_ticks": 0,
             "cpu_system_ticks": 0, "rss_kb": 3000, "fd_count": 3,
             "process_starttime_ticks": 333},
            {"t_ns": 100, "pid": 12, "role": "generator", "cpu_user_ticks": 0,
             "cpu_system_ticks": 0, "rss_kb": 1000, "fd_count": 3,
             "process_starttime_ticks": 111},
        ],
    }


def write_fixture(root: Path, fixture: dict) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    (root / "config.json").write_text(json.dumps(fixture["config"], indent=1) + "\n", encoding="utf-8")
    for name, events in fixture["journals"].items():
        (root / name).write_text(
            "".join(json.dumps(e) + "\n" for e in events), encoding="utf-8"
        )
    (root / "resources.jsonl").write_text(
        "".join(json.dumps(s) + "\n" for s in fixture["resources"]), encoding="utf-8"
    )
    (root / "network.json").write_text(json.dumps({
        "clk_tck": 100,
        "page_size": 4096,
        "qdisc_command": None,
        "qdisc_applied": False,
        "qdisc_after": "",
        "lo_before": {"rx_bytes": 0, "tx_bytes": 0, "rx_packets": 0, "tx_packets": 0},
        "lo_after": {"rx_bytes": 1000, "tx_bytes": 1000, "rx_packets": 10, "tx_packets": 10},
        "sockstat_before": "TCP: inuse 1 mem 0\nUDP: inuse 1 mem 0\n",
        "sockstat_after": "TCP: inuse 2 mem 1\nUDP: inuse 2 mem 1\n",
    }, indent=1) + "\n", encoding="utf-8")
    (root / "result.json").write_text(json.dumps({
        "orchestration_completed": True,
        "orchestration_ok": True,
        "exit_codes": {"server": 0, "receiver": 0, "generator": 0},
    }) + "\n", encoding="utf-8")
    return root


class TransportOracleBoundaryTests(unittest.TestCase):
    def test_signed_negative_e2e_is_retained_and_ambiguous_not_clamped(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = write_fixture(Path(tmp) / "run", build_reliable_fixture(Path(tmp)))
            verdict = oracle.reconcile_run(root)
            self.assertTrue(verdict["valid"], verdict["reasons"])
            e2e = verdict["timing"]["e2e_send_completion_to_complete_receipt"]
            self.assertEqual(e2e["negative_count"], 2)
            self.assertEqual(e2e["min"], -10)
            self.assertEqual(verdict["timing"]["negative_e2e_within_clock_error"], 2)

    def test_receipt_before_invocation_beyond_clock_error_is_invalid(self):
        with tempfile.TemporaryDirectory() as tmp:
            fixture = build_reliable_fixture(Path(tmp))
            fixture["journals"]["receiver.jsonl"][3]["tr_local_ns"] = 1
            root = write_fixture(Path(tmp) / "run", fixture)
            verdict = oracle.reconcile_run(root)
            self.assertFalse(verdict["valid"])
            self.assertTrue(any("invocation" in r for r in verdict["reasons"]))

    def test_reliable_unknown_outcome_and_failed_send_do_not_pass(self):
        with tempfile.TemporaryDirectory() as tmp:
            fixture = build_reliable_fixture(Path(tmp))
            for event in fixture["journals"]["generator.jsonl"]:
                if event["event"] == "outcome" and event["id"] == 0:
                    event["outcome"] = "unknown"
                    event["ta_ns"] = None
            root = write_fixture(Path(tmp) / "run", fixture)
            verdict = oracle.reconcile_run(root)
            self.assertFalse(verdict["valid"])
            self.assertTrue(any("unknown" in r for r in verdict["reasons"]))

    def test_send_invocation_and_completion_are_distinct_boundary(self):
        with tempfile.TemporaryDirectory() as tmp:
            fixture = build_reliable_fixture(Path(tmp))
            for event in fixture["journals"]["generator.jsonl"]:
                if event["event"] == "send_completion" and event["id"] == 0:
                    event["status"] = "failed"
                    event["t2_complete_ns"] = None
                    event["error"] = "synthetic write failure"
            # Make receipt absent for id 0 as well; outcome still admitted.
            receiver = fixture["journals"]["receiver.jsonl"]
            fixture["journals"]["receiver.jsonl"] = [
                e for e in receiver if not (e["event"] == "received" and e["id"] == 0)
            ]
            root = write_fixture(Path(tmp) / "run", fixture)
            verdict = oracle.reconcile_run(root)
            self.assertFalse(verdict["valid"])
            self.assertTrue(any("reliable send not completed" in r for r in verdict["reasons"]))

    def test_completion_before_invocation_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            fixture = build_reliable_fixture(Path(tmp))
            for event in fixture["journals"]["generator.jsonl"]:
                if event["event"] == "send_completion" and event["id"] == 0:
                    event["t2_complete_ns"] = 1
            root = write_fixture(Path(tmp) / "run", fixture)
            verdict = oracle.reconcile_run(root)
            self.assertFalse(verdict["valid"])
            self.assertTrue(any("completion precedes" in r for r in verdict["reasons"]))

    def test_corrupt_or_partial_complete_payload_receipt_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            fixture = build_reliable_fixture(Path(tmp))
            for event in fixture["journals"]["receiver.jsonl"]:
                if event["event"] == "received" and event["id"] == 0:
                    event["identity_ok"] = False
            root = write_fixture(Path(tmp) / "run", fixture)
            verdict = oracle.reconcile_run(root)
            self.assertFalse(verdict["valid"])
            self.assertTrue(any("corrupt" in r for r in verdict["reasons"]))
        with tempfile.TemporaryDirectory() as tmp:
            fixture = build_reliable_fixture(Path(tmp))
            for event in fixture["journals"]["receiver.jsonl"]:
                if event["event"] == "received" and event["id"] == 0:
                    event["complete"] = False
            root = write_fixture(Path(tmp) / "run", fixture)
            self.assertFalse(oracle.reconcile_run(root)["valid"])

    def test_missing_reliable_pair_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            fixture = build_reliable_fixture(Path(tmp))
            receiver = fixture["journals"]["receiver.jsonl"]
            fixture["journals"]["receiver.jsonl"] = [
                e for e in receiver if not (e["event"] == "received" and e["id"] == 1)
            ]
            root = write_fixture(Path(tmp) / "run", fixture)
            verdict = oracle.reconcile_run(root)
            self.assertFalse(verdict["valid"])
            self.assertTrue(any("missing reliable" in r for r in verdict["reasons"]))

    def test_duplicate_and_foreign_receipts_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            fixture = build_reliable_fixture(Path(tmp))
            receiver = fixture["journals"]["receiver.jsonl"]
            received = [e for e in receiver if e["event"] == "received"][0]
            receiver.insert(-1, copy.deepcopy(received))
            root = write_fixture(Path(tmp) / "run", fixture)
            verdict = oracle.reconcile_run(root)
            self.assertFalse(verdict["valid"])
            self.assertTrue(any("duplicate" in r for r in verdict["reasons"]))

    def test_clock_sync_math_mismatch_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            fixture = build_reliable_fixture(Path(tmp))
            for event in fixture["journals"]["generator.jsonl"]:
                if event["event"] == "clock_sync":
                    event["offset_ns"] = 999
                    break
            root = write_fixture(Path(tmp) / "run", fixture)
            verdict = oracle.reconcile_run(root)
            self.assertFalse(verdict["valid"])
            self.assertTrue(any("clock_sync offset" in r for r in verdict["reasons"]))

    def test_missing_trailing_newline_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            fixture = build_reliable_fixture(Path(tmp))
            root = write_fixture(Path(tmp) / "run", fixture)
            path = root / "generator.jsonl"
            path.write_text(path.read_text(encoding="utf-8").rstrip("\n"), encoding="utf-8")
            verdict = oracle.reconcile_run(root)
            self.assertFalse(verdict["valid"])
            self.assertTrue(any("trailing newline" in r for r in verdict["reasons"]))

    def test_datagram_missing_is_unreliable_observation_not_reliable_loss(self):
        with tempfile.TemporaryDirectory() as tmp:
            fixture = build_datagram_fixture(Path(tmp), with_receipt=True)
            root = write_fixture(Path(tmp) / "run", fixture)
            verdict = oracle.reconcile_run(root)
            self.assertTrue(verdict["valid"], verdict["reasons"])
            self.assertEqual(verdict["counts"]["outcome_unknown"], 2)
            self.assertEqual(verdict["counts"]["observed_pairs"], 1)
            self.assertEqual(verdict["counts"]["potential_pairs"], 2)
            self.assertAlmostEqual(verdict["counts"]["observed_coverage"], 0.5)
        with tempfile.TemporaryDirectory() as tmp:
            fixture = build_datagram_fixture(Path(tmp), with_receipt=False)
            root = write_fixture(Path(tmp) / "run", fixture)
            verdict = oracle.reconcile_run(root)
            self.assertTrue(verdict["valid"], verdict["reasons"])
            self.assertEqual(verdict["counts"]["observed_receipts"], 0)

    def test_datagram_cannot_carry_reliable_receipt_or_definite_outcome(self):
        with tempfile.TemporaryDirectory() as tmp:
            fixture = build_datagram_fixture(Path(tmp))
            receiver = fixture["journals"]["receiver.jsonl"]
            receiver.insert(3, {
                "event": "received", "id": 0, "publisher": 0, "recipient": 0,
                "tr_local_ns": 1000, "digest": "a" * 64, "payload_bytes": 64,
                "identity_ok": True, "complete": True,
            })
            root = write_fixture(Path(tmp) / "run", fixture)
            verdict = oracle.reconcile_run(root)
            self.assertFalse(verdict["valid"])
            self.assertTrue(any("wrong transport mode" in r for r in verdict["reasons"]))
        with tempfile.TemporaryDirectory() as tmp:
            fixture = build_datagram_fixture(Path(tmp))
            for event in fixture["journals"]["generator.jsonl"]:
                if event["event"] == "outcome" and event["id"] == 0:
                    event["outcome"] = "admitted"
                    event["ta_ns"] = 100
            root = write_fixture(Path(tmp) / "run", fixture)
            verdict = oracle.reconcile_run(root)
            self.assertFalse(verdict["valid"])
            self.assertTrue(any("explicit unknown" in r for r in verdict["reasons"]))

    def test_datagram_received_in_reliable_mode_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            fixture = build_reliable_fixture(Path(tmp))
            receiver = fixture["journals"]["receiver.jsonl"]
            receiver.insert(3, {
                "event": "datagram_received", "id": 0, "publisher": 0,
                "recipient": 0, "tr_local_ns": 1000, "digest": fixture["journals"]["generator.jsonl"][2]["digest"]
                if False else "a" * 64, "payload_bytes": 64, "identity_ok": True,
                "complete": True, "declared_length_ok": True,
            })
            root = write_fixture(Path(tmp) / "run", fixture)
            verdict = oracle.reconcile_run(root)
            self.assertFalse(verdict["valid"])
            self.assertTrue(any("wrong transport mode" in r for r in verdict["reasons"]))

    def test_manifest_and_checksum_verification_roundtrip_and_tamper(self):
        with tempfile.TemporaryDirectory() as tmp:
            evidence = Path(tmp) / "evidence"
            run = write_fixture(evidence / "runs/000", build_reliable_fixture(Path(tmp)))
            verdict = oracle.reconcile_run(run)
            verdict["run_dir"] = "runs/000"
            verdict["block"] = 0
            verdict["seed"] = 42
            (evidence / "verdicts.json").write_text(
                json.dumps({"schema": "m0d-verdicts-v1", "runs": [verdict]}, indent=1, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            passport = {"state": "FROZEN_BEFORE_COMPARATIVE_MEASUREMENTS"}
            (evidence / "campaign_passport.json").write_text(json.dumps(passport) + "\n", encoding="utf-8")
            files = sorted(
                p for p in evidence.rglob("*")
                if p.is_file() and p.name not in ("manifest.json", "checksums.sha256")
            )
            manifest_files = [
                {"path": str(p.relative_to(evidence)),
                 "sha256": hashlib.sha256(p.read_bytes()).hexdigest(), "bytes": p.stat().st_size}
                for p in files
            ]
            (evidence / "manifest.json").write_text(
                json.dumps({"schema": "m0d-evidence-manifest-v1", "files": manifest_files}, indent=1, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            lines = [f"{f['sha256']}  {f['path']}" for f in manifest_files]
            lines.append(
                f"{hashlib.sha256((evidence / 'manifest.json').read_bytes()).hexdigest()}  manifest.json"
            )
            lines.sort(key=lambda line: line.split("  ", 1)[1])
            (evidence / "checksums.sha256").write_text("\n".join(lines) + "\n", encoding="utf-8")
            ok, errors = oracle.verify_evidence(evidence)
            self.assertTrue(ok, errors)
            (evidence / "environment.json").write_text("{}\n", encoding="utf-8")
            ok, errors = oracle.verify_evidence(evidence)
            self.assertFalse(ok)

    def test_live_socket_memory_is_attributed_per_role_and_connection(self):
        with tempfile.TemporaryDirectory() as tmp:
            fixture = build_reliable_fixture(Path(tmp))
            root = write_fixture(Path(tmp) / "run", fixture)
            network = json.loads((root / "network.json").read_text(encoding="utf-8"))
            network["live_socket_memory"] = {
                "schema": "m0d-live-socket-memory-v1",
                "availability": "MEASURED",
                "checkpoints": [{
                    "phase": "live_before_stop",
                    "at_t_ns": 100,
                    "roles": {"server": 10, "receiver": 11},
                    "data_port": 50000,
                    "ss_tcp": {
                        "command": ["ss", "-tinmp"], "returncode": 0, "stderr": "",
                        "stdout": (
                            "State Recv-Q Send-Q Local Address:Port Peer Address:Port\n"
                            'ESTAB 0 0 127.0.0.1:50000 127.0.0.1:40000 users:(("m0d-transport",pid=10,fd=4))\n'
                            "\t skmem:(r100,rb131072,t0,tb1000,f20,w30,o0,bl0,d0)\n"
                            'ESTAB 0 0 127.0.0.1:40000 127.0.0.1:50000 users:(("m0d-transport",pid=11,fd=4))\n'
                            "\t skmem:(r200,rb131072,t0,tb1000,f40,w50,o0,bl0,d0)\n"
                            'ESTAB 0 0 127.0.0.1:40001 127.0.0.1:60000 users:(("m0d-transport",pid=11,fd=5))\n'
                            "\t skmem:(r999,rb999,t0,tb999,f999,w999,o0,bl0,d0)\n"
                        ),
                    },
                    "ss_udp": {"command": ["ss", "-uanmp"], "returncode": 0, "stdout": "", "stderr": ""},
                }],
            }
            (root / "network.json").write_text(json.dumps(network) + "\n", encoding="utf-8")
            verdict = oracle.reconcile_run(root)
            self.assertTrue(verdict["valid"], verdict["reasons"])
            live = verdict["resources"]["live_socket_memory"]
            self.assertEqual(live["availability"], "MEASURED")
            self.assertEqual(live["server_kernel_socket_allocated_bytes_per_connection"], 150.0)
            self.assertEqual(live["server_kernel_socket_buffer_limit_bytes_per_connection"], 132072.0)
            self.assertEqual(live["roles"]["receiver"]["allocated_bytes"], 290)

    def test_live_socket_memory_missing_socket_or_skmem_field_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            fixture = build_reliable_fixture(Path(tmp))
            root = write_fixture(Path(tmp) / "run", fixture)
            network = json.loads((root / "network.json").read_text(encoding="utf-8"))
            network["live_socket_memory"] = {
                "schema": "m0d-live-socket-memory-v1",
                "availability": "MEASURED",
                "checkpoints": [{
                    "phase": "live_before_stop",
                    "roles": {"server": 10, "receiver": 11},
                    "data_port": 50000,
                    "ss_tcp": {
                        "command": ["ss", "-tinmp"], "returncode": 0, "stderr": "",
                        "stdout": (
                            'ESTAB 0 0 127.0.0.1:50000 127.0.0.1:40000 users:(("m0d-transport",pid=10,fd=4))\n'
                            "\t skmem:(r100,rb131072,t0,tb1000,f20,w30,o0,bl0,d0)\n"
                            'ESTAB 0 0 127.0.0.1:40000 127.0.0.1:50000 users:(("m0d-transport",pid=11,fd=4))\n'
                            "\t skmem:(r200,rb131072,t0)\n"
                        ),
                    },
                    "ss_udp": {"command": ["ss", "-uanmp"], "returncode": 0, "stdout": "", "stderr": ""},
                }],
            }
            (root / "network.json").write_text(json.dumps(network) + "\n", encoding="utf-8")
            verdict = oracle.reconcile_run(root)
            self.assertFalse(verdict["valid"])
            self.assertTrue(
                any("live_socket_memory" in reason and "skmem" in reason for reason in verdict["reasons"]),
                verdict["reasons"],
            )

    def test_tc_command_is_isolated_loopback_netem_only(self):
        import run_m0d_transport as runner
        self.assertIsNone(runner.build_tc_command({"qdisc": "none"}))
        cmd = runner.build_tc_command({
            "qdisc": "netem", "loss_percent": 0.1, "delay_ms": 10,
            "jitter_ms": 2, "rate_mbps": 20,
        })
        self.assertEqual(cmd[:7], ["tc", "qdisc", "replace", "dev", "lo", "root", "netem"])
        self.assertIn("0.1%", cmd)
        self.assertIn("20mbit", cmd)
        self.assertIn("lo", cmd)
        self.assertIn("netem", cmd)
        with self.assertRaises(ValueError):
            runner.build_tc_command({"qdisc": "route"})


if __name__ == "__main__":
    unittest.main()
