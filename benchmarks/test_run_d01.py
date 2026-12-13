"""Focused D-01 runner/oracle plan tests; no live broker is started."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

SPEC = importlib.util.spec_from_file_location("run_d01", Path(__file__).with_name("run_d01.py"))
D01 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(D01)


class D01RunnerTests(unittest.TestCase):
    def test_lane_total_uses_the_same_ceil_as_the_generator(self):
        profile = {"q0": {"rate": 1000}}
        self.assertEqual(D01.lane_total(profile, "q0", 0.2, 0.5), 700)
        self.assertEqual(D01.lane_total(profile, "q0", 0.0, 0.0), 0)
        self.assertEqual(D01.lane_total({"q0": {"rate": 0}}, "q0", 1, 1), 0)

    def test_q1_manifest_record_count_rejects_unknown_magic(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest = bytearray(80)
            manifest[:8] = b"RQWM\x00\x01\x00\x00"
            manifest[69:77] = (17).to_bytes(8, "big")
            (root / "MANIFEST").write_bytes(manifest)
            self.assertEqual(D01.q1_manifest_records(root), 17)
            manifest[:8] = b"BAD!"
            (root / "MANIFEST").write_bytes(manifest)
            self.assertIsNone(D01.q1_manifest_records(root))

    def test_q1_segment_inventory_counts_only_segment_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "segment-00000000000000000000.wal").write_bytes(b"a")
            (root / "segment-00000000000000000001.wal").write_bytes(b"bb")
            (root / "MANIFEST").write_bytes(b"m")
            (root / "notes.txt").write_text("not a segment")
            result = D01.q1_segments(root)
            self.assertEqual(result["segment_count"], 2)
            self.assertEqual(result["segment_bytes"], 3)
            self.assertEqual(result["manifest_bytes"], 1)

    def test_missing_data_path_is_not_a_persistent_disk_claim(self):
        result = D01.Q0.filesystem_info("/definitely/missing/d01/path")
        self.assertEqual(result["fstype"], "UNAVAILABLE")
        self.assertEqual(result["persistent_disk_claim"], "NO")

    def test_profiles_keep_p5_boundary_and_p6_composition_honest(self):
        profiles = json.loads(D01.PROFILE_FILE.read_text())["profiles"]
        self.assertEqual(profiles["P5-baseline"]["q0"]["rate"], 500)
        self.assertEqual(profiles["P5-pressure-low"]["q0"]["rate"], 2500)
        self.assertEqual(profiles["P5-pressure-high"]["q0"]["rate"], 5000)
        for name in ("P5-pressure-low", "P5-pressure-high"):
            self.assertEqual(profiles[name]["evidence_class"], "pressure_only")
            self.assertIn("not a sustainable sample", profiles[name]["label"])
            self.assertTrue(profiles[name]["q0_allow_pressure"])
            for key in ("publishers", "subscribers", "payload_bytes"):
                self.assertEqual(profiles[name]["q0"][key], profiles["P5-baseline"]["q0"][key])
        self.assertEqual(profiles["P5-scheduler-isolation"]["status"], "NOT_RUN")
        self.assertEqual(profiles["P6"]["compose"], ["P6-idle", "P6-active"])
        self.assertEqual(profiles["P6-active"]["idle_connections"], 2000)
        self.assertEqual(profiles["P6-active"]["q0"]["rate"], 1000)
        for name in ("P1", "P2", "P3", "P4"):
            self.assertEqual(profiles[name]["topology"], "three-broker")
            self.assertNotIn("status", profiles[name])
        self.assertTrue(profiles["Q0-overload"]["q0_allow_pressure"])
        self.assertEqual(profiles["Q0-overload"]["evidence_class"], "pressure_only")
        self.assertEqual(profiles["Q0-moderate"]["q0"]["rate"], 2000)
        for name in ("P4-long", "P4-long-conservative", "Q0-moderate-long"):
            self.assertEqual(profiles[name]["evidence_class"], "sustained-confirmation")
            self.assertEqual(profiles[name]["warmup_secs"], 5.0)
            self.assertEqual(profiles[name]["steady_secs"], 25.0)
            self.assertEqual(profiles[name]["max_inflight"], 2048)

    def test_matched_generator_command_uses_identical_lane_settings(self):
        profiles = json.loads(D01.PROFILE_FILE.read_text())["profiles"]
        command = D01.generator_command(profiles["P4"], "127.0.0.1:1", 42,
                                        Path("/tmp/out"), 1.0, 3.0, 3000)
        for expected in (
            "--q0-rate", "1000", "--q1-rate", "50", "--q2-rate", "10",
            "--q1-topic", "durable", "--q2-topic", "durable-q2",
            "--q2-voters", "3", "--q2-healthy", "true",
            "--q0-allow-pressure", "false",
        ):
            self.assertIn(expected, command)
        self.assertEqual(command.count("--q0-publishers"), 1)
        self.assertEqual(command.count("--q1-publishers"), 1)
        self.assertEqual(command.count("--q2-publishers"), 1)


if __name__ == "__main__":
    unittest.main()
