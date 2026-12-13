"""D-02 predeclared-shape, provenance and honesty fixtures; no live broker."""
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

SPEC = importlib.util.spec_from_file_location("run_d02", Path(__file__).with_name("run_d02.py"))
RUNNER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNNER)


def executable(path, body):
    path.write_text(f"#!{sys.executable}\n" + body)
    path.chmod(0o755)
    return path


class D02RunnerTests(unittest.TestCase):
    def test_predeclared_n1_to_n5_windows_and_shapes(self):
        document = json.loads(RUNNER.PROFILE_FILE.read_text())
        self.assertEqual(document["warmup_secs"], 5.0)
        self.assertEqual(document["steady_secs"], 25.0)
        self.assertEqual(document["drain_ms"], 12000)
        self.assertEqual(document["repetitions"], 3)
        shapes = document["shapes"]
        for name in ("N1-low", "N1-moderate", "N1-fanout", "N1-overload", "N1-slow", "N4-mixed"):
            self.assertIn(name, shapes)
            self.assertIn(name, document["main_shapes"])
        self.assertEqual(shapes["N1-low"]["q0"]["rate"], 1000)
        self.assertEqual(shapes["N1-moderate"]["q0"]["rate"], 2000)
        self.assertEqual(shapes["N1-fanout"]["q0"]["subscribers"], 1000)
        self.assertEqual(shapes["N1-overload"]["evidence_class"], "pressure_only")
        self.assertEqual(shapes["N1-slow"]["q0"]["slow_ms"], 20)
        self.assertEqual(shapes["N4-mixed"]["q0"]["rate"], 500)
        self.assertEqual(shapes["N4-mixed"]["q1"]["rate"], 50)
        self.assertEqual(shapes["N4-mixed"]["q2"]["rate"], 10)
        self.assertEqual([lane["replicas"] for lane in shapes["N4-mixed"]["jetstream_lanes"]], [1, 3])
        for name in ("N2", "N3", "N5", "M1"):
            self.assertTrue(shapes[name]["historical_smoke_only"])
            self.assertTrue(shapes[name]["not_in_main_matrix"])
        isolated = document["isolated_shapes"]
        self.assertEqual(isolated, ["N4-isolated-rf1", "N4-isolated-rf3"])
        mixed = shapes["N4-mixed"]
        for name, lane in (("N4-isolated-rf1", "q1"), ("N4-isolated-rf3", "q2")):
            shape = shapes[name]
            self.assertEqual(shape["cluster_nodes"], 3)
            self.assertEqual(shape["rovqet_topology"], "three-broker")
            for key in ("publishers", "rate", "payload_bytes"):
                self.assertEqual(shape[lane][key], mixed[lane][key])
            self.assertEqual(shape["replicas"], 1 if lane == "q1" else 3)
            self.assertEqual(len(RUNNER.shape_lanes(shape)), 1)

    def test_core_profile_matches_d01_ceil_and_windows(self):
        shapes = json.loads(RUNNER.PROFILE_FILE.read_text())["shapes"]
        profile = RUNNER.derive_core_profile(shapes["N1-low"], 5.0, 25.0, 12000)
        self.assertEqual(profile["warmup_messages"], 5000)
        self.assertEqual(profile["messages"], 25000)
        self.assertEqual(profile["drain_ms"], 12000)
        self.assertEqual(profile["rate"], 1000)
        fanout = RUNNER.derive_core_profile(shapes["N1-fanout"], 5.0, 25.0, 12000)
        self.assertEqual(fanout["warmup_messages"], 100)
        self.assertEqual(fanout["messages"], 500)
        self.assertEqual(fanout["subscribers"], 1000)

    def test_memory_or_overlay_store_is_refused(self):
        with mock.patch.object(RUNNER, "mount_type", return_value="tmpfs"):
            with self.assertRaisesRegex(RuntimeError, "cannot support a persistent"):
                RUNNER.require_persistent("/tmp/not-persistent", "store")
        with mock.patch.object(RUNNER, "mount_type", return_value="overlay"):
            with self.assertRaises(RuntimeError):
                RUNNER.require_persistent("/tmp/not-persistent", "store")
        with mock.patch.object(RUNNER, "mount_type", return_value="ext4"):
            self.assertEqual(RUNNER.require_persistent("/tmp/persistent", "store"), "ext4")

    def test_pinned_version_and_source_constants_are_exact(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            good = executable(root / "server", 'print("nats-server: v2.11.10")\n')
            with mock.patch.object(RUNNER.INSTALL, "BINARY_SHA256", RUNNER.sha256_file(good)):
                info = RUNNER.verify_pinned(good)
            self.assertEqual(info["binary"]["version"], "nats-server: v2.11.10")
            self.assertEqual(info["release_archive_sha256"], RUNNER.INSTALL.SHA256)
            self.assertEqual(info["source_archive_sha256"], RUNNER.INSTALL.SOURCE_SHA256)
            bad = executable(root / "bad", 'print("nats-server: v0.0.0")\n')
            with self.assertRaisesRegex(ValueError, "v2.11.10"):
                RUNNER.verify_pinned(bad)
            with mock.patch.object(RUNNER.INSTALL, "BINARY_SHA256", "0" * 64):
                with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
                    RUNNER.verify_pinned(good)

    def test_core_semantics_never_upgrade_local_enqueue(self):
        labels = RUNNER.core_semantics()
        self.assertTrue(labels["publication_ack"].startswith("NOT_COMPARABLE"))
        self.assertTrue(labels["consumer_ack"].startswith("NOT_COMPARABLE"))
        self.assertIn("local enqueue", labels["publication_ack"])
        self.assertIn("no durable stream", labels["durability"])

    def test_core_pair_requires_actual_received_identities(self):
        shape = {"name": "N1", "kind": "core"}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for side in ("rovqet", "nats"):
                (root / side).mkdir()
            oracle = {
                "missing_admitted": 0, "duplicates": 0, "corrupt": 0,
                "unique_delivered": 100, "expected_fanout_deliveries": 100,
                "unconfirmed_expected_fanout": 100, "unconfirmed_unreceived": 0,
            }
            for side in ("rovqet", "nats"):
                (root / side / "run.json").write_text(json.dumps({
                    "generator_result": {"oracle": oracle},
                }))
            pair = RUNNER.pair_summary(
                shape,
                {"status": "COMPLETE", "run_json": str(root / "rovqet/run.json")},
                {"status": "COMPLETE", "run_json": str(root / "nats/run.json")},
            )
            self.assertEqual(pair["metric_delivery"], "MATCHED")
            self.assertEqual(pair["publication_ack"], "NOT_COMPARABLE")

            oracle["unconfirmed_unreceived"] = 1
            (root / "nats/run.json").write_text(json.dumps({"generator_result": {"oracle": oracle}}))
            pair = RUNNER.pair_summary(
                shape,
                {"status": "COMPLETE", "run_json": str(root / "rovqet/run.json")},
                {"status": "COMPLETE", "run_json": str(root / "nats/run.json")},
            )
            self.assertEqual(pair["metric_delivery"], "NOT_COMPARABLE")

    def test_durable_pair_cannot_claim_more_than_nats_sample_evidence(self):
        shape = {"name": "N5", "kind": "jetstream", "replicas": 3}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for side in ("rovqet", "nats"):
                (root / side).mkdir()
            (root / "rovqet/summary.json").write_text(json.dumps({
                "lanes": {"q2": {"missing_measured_deliveries": 0,
                                 "duplicate_deliveries": 0,
                                 "corrupt_deliveries": 0}},
            }))
            (root / "nats/summary.json").write_text(json.dumps({
                "comparability": {"metric_delivery": "MATCHED",
                                  "publication_ack": "PARTIAL",
                                  "consumer_ack": "PARTIAL",
                                  "replication_factor": "MATCHED",
                                  "durability": "PARTIAL",
                                  "reasons": ["not per-ACK fsync proof"]},
            }))
            pair = RUNNER.pair_summary(
                shape,
                {"status": "COMPLETE", "run_json": str(root / "rovqet/run.json")},
                {"status": "COMPLETE", "run_json": str(root / "nats/run.json")},
            )
            self.assertEqual(pair["metric_delivery"], "MATCHED")
            self.assertEqual(pair["publication_ack"], "PARTIAL")
            self.assertEqual(pair["durability"], "PARTIAL")
            self.assertIn("not per-ACK fsync proof", pair["reasons"])

    def test_missing_durable_evidence_downgrades_pair(self):
        shape = {"name": "N5", "kind": "jetstream", "replicas": 3}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for side in ("rovqet", "nats"):
                (root / side).mkdir()
            (root / "rovqet/summary.json").write_text(json.dumps({"lanes": {}}))
            (root / "nats/summary.json").write_text(json.dumps({}))
            pair = RUNNER.pair_summary(
                shape,
                {"status": "INVALID", "run_json": str(root / "rovqet/run.json")},
                {"status": "INVALID", "run_json": str(root / "nats/run.json")},
            )
            self.assertEqual(pair["metric_delivery"], "NOT_COMPARABLE")
            self.assertEqual(pair["publication_ack"], "NOT_COMPARABLE")
            self.assertEqual(pair["durability"], "NOT_COMPARABLE")


if __name__ == "__main__":
    unittest.main()
