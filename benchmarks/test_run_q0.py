"""Focused resource parsing, evidence integrity, and process cleanup tests."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

SPEC = importlib.util.spec_from_file_location("run_q0", Path(__file__).with_name("run_q0.py"))
RUNNER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNNER)


class SamplingTests(unittest.TestCase):
    def test_proc_stat_parses_parenthesized_process_name(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            process = root / "42"
            process.mkdir()
            (process / "fd").mkdir()
            (process / "fd/0").touch()
            fields = ["0"] * 22
            fields[0] = "S"
            fields[11] = "50"
            fields[12] = "25"
            fields[21] = "10"
            (process / "stat").write_text("42 (a (nested) name) " + " ".join(fields))
            sample = RUNNER.process_sample(42, root)
            self.assertEqual(sample["rss_bytes"], 10 * RUNNER.PAGE)
            self.assertEqual(sample["cpu_seconds"], 75 / RUNNER.HZ)
            self.assertEqual(sample["fd_count"], 1)
            self.assertEqual(RUNNER.process_sample(99, root)["status"], "UNAVAILABLE")

    def test_network_sampling_labels_namespace_and_memory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "net").mkdir()
            (root / "net/dev").write_text("lo: 100 1 0 0 0 0 0 0 200 1 0 0 0 0 0 0\n")
            (root / "net/sockstat").write_text("TCP: inuse 3 orphan 0 tw 2 alloc 5 mem 7\n")
            sample = RUNNER.network_sample(root)
            self.assertEqual(sample["rx_bytes"], 100)
            self.assertEqual(sample["tx_bytes"], 200)
            self.assertEqual(sample["tcp_socket_memory_bytes"], 7 * RUNNER.PAGE)
            self.assertIn("host activity", sample["scope"])

    def test_cpu_and_resource_summary_retains_units(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "samples.jsonl"
            data = []
            for n in range(3):
                data.append({"time_mono_ns": n * 1_000_000_000,
                             "broker": {"rss_bytes": 100 + n, "cpu_seconds": n / 2, "fd_count": n + 1},
                             "network": {"rx_bytes": n * 10, "tx_bytes": n * 20, "tcp_socket_memory_bytes": n * 100}})
            path.write_text("".join(json.dumps(row) + "\n" for row in data))
            result = RUNNER.summarize_resources(path)
            self.assertEqual(result["broker"]["cpu_percent_mean"], 50)
            self.assertEqual(result["broker"]["rss_max_bytes"], 102)
            self.assertEqual(result["network"]["rx_bytes_delta"], 20)
            self.assertEqual(result["generator"]["status"], "UNAVAILABLE")

    def test_environment_records_background_pressure(self):
        environment = RUNNER.environment()
        self.assertIn("loadavg", environment)
        self.assertIn("uptime_seconds", environment)

    def test_high_density_requires_measured_memory_headroom(self):
        env = {"linux": {"memory": "MemAvailable: 1000000 kB", "memory_limit": "UNAVAILABLE", "memory_current": "UNAVAILABLE"}}
        budget, reason = RUNNER.connection_budget({"broker_max_connections": 10000}, env)
        self.assertIsNone(budget)
        self.assertIn("exceeds", reason)
        env["linux"]["memory"] = "MemAvailable: 40000000 kB"
        budget, reason = RUNNER.connection_budget({"broker_max_connections": 2000}, env)
        self.assertEqual(budget, 2000 * 1380352)
        self.assertIsNone(reason)
        env["linux"].update(memory_limit="1000000000", memory_current="900000000")
        self.assertIsNotNone(RUNNER.connection_budget({"broker_max_connections": 2000}, env)[1])

    def test_invalid_binary_records_incomplete_evidence_without_leak(self):
        with tempfile.TemporaryDirectory() as directory:
            result = RUNNER.one_run("bad", {}, 1, Path(directory) / "run", Path("/missing/broker"), Path("/missing/testkit"))
            self.assertEqual(result["status"], "INVALID")
            saved = json.loads((Path(directory) / "run/run.json").read_text())
            self.assertIn("error", saved)

    def test_broker_socket_sample_intersects_pid_fds_with_tcp_table(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fd = root / "42/fd"
            fd.mkdir(parents=True)
            (root / "net").mkdir()
            (fd / "3").symlink_to("socket:[123]")
            (fd / "4").symlink_to("pipe:[9]")
            (root / "net/tcp").write_text(
                "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n"
                "   0: 0100007F:1F90 0100007F:ABCD 01 00000000:00000000 00:00000000 00000000 1000 0 123 1 0 100 0 0 10 0\n"
                "   1: 0100007F:1F90 0100007F:ABCE 06 00000000:00000000 00:00000000 00000000 1000 0 124 1 0 100 0 0 10 0\n"
            )
            sample = RUNNER.broker_socket_sample(42, 0x1F90, root)
            self.assertEqual(sample["status"], "AVAILABLE")
            self.assertEqual(sample["established"], 1)
            self.assertEqual(sample["remote_ports_distinct"], 1)
            self.assertEqual(sample["socket_fds"], 1)
            self.assertIn("PID", sample["scope"])

    def test_phase_summary_rejects_missing_or_stretched_samples(self):
        base = {"broker": {"rss_bytes": 1, "cpu_seconds": 0.1, "fd_count": 2}}
        records = [{"time_mono_ns": 0, **base}, {"time_mono_ns": 100_000_000, **base}]
        valid = RUNNER.phase_window_summary(records, "broker", 0, 100_000_000, 0.1)
        self.assertTrue(valid["valid_timing"])
        stretched = [{"time_mono_ns": 0, **base}, {"time_mono_ns": 2_000_000_000, **base}]
        invalid = RUNNER.phase_window_summary(stretched, "broker", 0, 2_000_000_000, 0.1)
        self.assertFalse(invalid["valid_timing"])
        missing = RUNNER.phase_window_summary(records[:1], "broker", 0, 100_000_000, 0.1)
        self.assertEqual(missing["status"], "UNAVAILABLE")

    def idle_fixture(self, root, backend="nats", requested=2):
        generator = root / "generator"
        generator.mkdir()
        events = []
        for session in range(requested):
            events.append({"event": "connection", "client": f"idle-{session}",
                           "connected": True, "authenticated": True, "at_ns": session,
                           "elapsed_ns": 1,
                           "identity": (f"client_id:{session + 1}" if backend == "nats"
                                        else "principal:1"),
                           "auth_required": True if backend == "nats" else None})
        for phase in ("hold_start", "hold_sample", "hold_end"):
            events.append({"event": "idle_sessions", "backend": backend, "phase": phase,
                           "requested": requested, "established": requested,
                           "retained": requested, "at_ns": 1})
        (generator / "events.jsonl").write_text(
            "".join(json.dumps(event) + "\n" for event in events))
        summary = {"mode": "idle", "requested_connections": requested,
                   "established_connections": requested, "connection_failures": 0,
                   "not_attempted": 0, "min_retained_connections": requested,
                   "end_retained_connections": requested}
        available = {"status": "AVAILABLE", "valid_timing": True}
        phase = {"phases": {name: {"broker": dict(available), "generator": dict(available)}
                            for name in ("setup", "idle", "drain")},
                 "kernel": {
                     "broker_sockets": {"status": "AVAILABLE", "established_min": requested,
                                        "remote_ports_distinct_min": requested},
                     "nats_connz": ({"status": "AVAILABLE", "connections_min": requested,
                                     "distinct_client_ids_min": requested,
                                     "authorized_users": {"rovqet": requested}}
                                    if backend == "nats" else {"status": "UNAVAILABLE"}),
                 }}
        return summary, phase

    def test_idle_evidence_requires_identities_retention_and_accounting(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary, phase = self.idle_fixture(root)
            evidence = RUNNER.validate_idle_evidence(root, {"idle_connections": 2}, summary, phase, "nats")
            self.assertEqual(evidence["authenticated"], 2)
            self.assertEqual(evidence["identities"], 2)

            phase["phases"]["idle"]["broker"]["valid_timing"] = False
            with self.assertRaisesRegex(ValueError, "sampler timing"):
                RUNNER.validate_idle_evidence(root, {"idle_connections": 2}, summary, phase, "nats")
            phase["phases"]["idle"]["broker"]["valid_timing"] = True

            phase["kernel"]["broker_sockets"]["established_min"] = 1
            with self.assertRaisesRegex(ValueError, "socket evidence"):
                RUNNER.validate_idle_evidence(root, {"idle_connections": 2}, summary, phase, "nats")
            phase["kernel"]["broker_sockets"]["established_min"] = 2

            summary["min_retained_connections"] = 1
            with self.assertRaisesRegex(ValueError, "minimum retained"):
                RUNNER.validate_idle_evidence(root, {"idle_connections": 2}, summary, phase, "nats")
            summary["min_retained_connections"] = 2

            events = (root / "generator/events.jsonl").read_text().replace('"identity": "client_id:2"', '"identity": null')
            (root / "generator/events.jsonl").write_text(events)
            with self.assertRaisesRegex(ValueError, "identity evidence"):
                RUNNER.validate_idle_evidence(root, {"idle_connections": 2}, summary, phase, "nats")

    def test_idle_evidence_rejects_truncated_journal_and_rovqet_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary, phase = self.idle_fixture(root, backend="rovqet")
            RUNNER.validate_idle_evidence(root, {"idle_connections": 2}, summary, phase, "rovqet")
            path = root / "generator/events.jsonl"
            path.write_bytes(path.read_bytes().rstrip(b"\n"))
            with self.assertRaisesRegex(ValueError, "truncated"):
                RUNNER.validate_idle_evidence(root, {"idle_connections": 2}, summary, phase, "rovqet")

    def test_profile_command_preserves_boolean_and_excludes_broker_config(self):
        command = RUNNER.command_for({"messages": 3, "check_order": False, "broker_max_connections": 2000}, "127.0.0.1:1", 9, Path("out"), Path("testkit"))
        self.assertIn("--check-order", command)
        self.assertIn("false", command)
        self.assertNotIn("--broker-max-connections", command)


if __name__ == "__main__":
    unittest.main()
