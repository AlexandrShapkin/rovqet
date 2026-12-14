"""Focused unit tests for the sparse-activity profile/command contract."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

SPEC = importlib.util.spec_from_file_location("sparse_runner", Path(__file__).with_name("run_sparse.py"))
RUNNER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNNER)


class SparseProfileTests(unittest.TestCase):
    def profiles(self):
        return RUNNER.load_profiles(Path(__file__).with_name("sparse-activity-profiles.json"))

    def test_canonical_profiles_are_exactly_ten_thousand(self):
        profiles = self.profiles()
        for name in ("S-A-idle-10000", "S-B-95p-5s-9900idle", "S-C-495p-5s-9500idle"):
            profile = profiles[name]
            self.assertEqual(RUNNER.profile_total(profile), 10_000)
            RUNNER.validate_profile(name, profile, canonical=True)
        self.assertEqual(profiles["S-A-idle-10000"]["idle_hold_secs"], 60)
        self.assertEqual(profiles["S-B-95p-5s-9900idle"]["messages"], 6000)
        self.assertEqual(profiles["S-B-95p-5s-9900idle"]["expected_copies"], 30_000)
        self.assertEqual(profiles["S-C-495p-5s-9500idle"]["active_publishers"], 495)

    def test_noncanonical_profile_is_rejected_without_the_smoke_override(self):
        profile = {
            "kind": "sparse", "total_sessions": 999, "idle_connections": 949,
            "active_publishers": 45, "active_subscribers": 5,
            "broker_max_connections": 999, "messages": 6000, "rate": 100,
            "expected_copies": 30_000, "payload_bytes": 256,
            "warmup_messages": 600, "drain_ms": 2000, "idle_hold_secs": 100,
        }
        with self.assertRaises(ValueError):
            RUNNER.validate_profile("bad", profile, canonical=True)
        RUNNER.validate_profile("smoke", profile, canonical=False)

    def test_commands_keep_idle_and_active_generators_separate(self):
        profile = {
            "idle_connections": 9900, "idle_hold_secs": 100,
            "active_publishers": 95, "active_subscribers": 5,
            "messages": 6000, "rate": 100, "payload_bytes": 256,
            "warmup_messages": 600, "drain_ms": 2000,
        }
        idle = RUNNER.idle_command(profile, "127.0.0.1:1", 42, Path("out"), Path("testkit"), "rovqet")
        load = RUNNER.load_command(profile, "127.0.0.1:1", 42, Path("out"), Path("testkit"), "rovqet")
        self.assertEqual(idle[idle.index("--idle-connections") + 1], "9900")
        self.assertEqual(idle[idle.index("--duration-secs") + 1], "100")
        self.assertNotIn("--publishers", idle)
        self.assertEqual(load[load.index("--publishers") + 1], "95")
        self.assertEqual(load[load.index("--subscribers") + 1], "5")
        self.assertEqual(load[load.index("--messages") + 1], "6000")
        self.assertEqual(load[load.index("--warmup-messages") + 1], "600")
        self.assertNotIn("--idle-connections", load)
        nats = RUNNER.load_command(profile, "127.0.0.1:1", 42, Path("out"), Path("testkit"), "nats")
        self.assertEqual(nats[-2:], ["--backend", "nats"])


if __name__ == "__main__":
    unittest.main()
