"""Deterministic tests for the versioned M0.1a capacity model."""
from __future__ import annotations

import copy
import importlib.util
import json
from pathlib import Path
import unittest

SPEC = importlib.util.spec_from_file_location(
    "capacity_model", Path(__file__).with_name("capacity_model.py")
)
cm = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(cm)


def base_scenario() -> dict:
    return {
        "id": "unit-test",
        "host": {
            "ram_bytes": 1_000_000_000_000,
            "cpu_cores": 1_000.0,
            "fd_limit": 10_000_000,
            "nic_ingress_bytes_per_sec": 1_000_000_000_000,
            "nic_egress_bytes_per_sec": 1_000_000_000_000,
            "disk_bytes_per_sec": 1_000_000_000_000,
            "disk_iops": 1_000_000_000,
            "disk_parallelism": 1,
            "fsync_p99_budget_ms": 500.0,
            "durable_backlog_budget_bytes": 1_000_000_000_000,
        },
        "workload": {
            "connections": 1,
            "idle_connections": 1,
            "tls_enabled": False,
            "cluster_nodes": 1,
            "active_subscriptions": 1,
            "q0": {
                "offered_rate": 1,
                "recipients": 1,
                "payload_bytes": 1000,
                "partitions": 4,
                "inflight_messages": 1,
            },
            "q1": {
                "committed_rate": 0,
                "payload_bytes": 256,
                "partitions": 0,
                "group_commit_batch": 1,
                "aux_durable_syncs_per_sec": 0,
                "aux_durable_bytes_per_sec": 0,
                "consumer_delivery_copies_per_sec": 0,
            },
            "q2": {
                "committed_rate": 0,
                "payload_bytes": 256,
                "replication_factor": 3,
                "shards": 1,
                "leader": True,
                "history_entries": 0,
                "consumer_delivery_copies_per_sec": 0,
            },
        },
        "assumptions": {"kernel_socket_bytes_per_connection": 1000},
    }


class CapacityModelTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.model = cm.load_model()

    def test_model_schema_and_evidence_paths(self):
        self.assertEqual(self.model["schema_version"], 1)
        self.assertTrue(self.model["model_version"].startswith("capacity-model-v1"))
        statuses = {entry["status"] for entry in self.model["coefficients"].values()}
        self.assertEqual(statuses, {"measured", "assumed", "unknown"})
        for name, entry in self.model["coefficients"].items():
            if entry["status"] == "unknown":
                self.assertIsNone(entry["value"], name)
            else:
                self.assertIsInstance(entry["value"], (int, float), name)
        for path in self.model["evidence_refs"]:
            self.assertTrue((cm.ROOT / path).is_file(), path)
        self.assertEqual(self.model["validation_acceptance"]["relative_error_bound"], 0.25)
        ids = [p["id"] for p in self.model["validation_points"]]
        self.assertEqual(len(ids), len(set(ids)))
        for point in self.model["validation_points"]:
            self.assertTrue(point["frozen"])
            self.assertTrue(point["calibration_disjoint_reason"])

    def test_units_formula_and_provenance_classes(self):
        result = cm.evaluate(self.model, base_scenario())
        self.assertEqual(result["admission"]["decision"], "ADMIT")
        self.assertEqual(result["admission"]["violations"], [])
        self.assertEqual(result["rates"]["q0_offered_per_sec"], 1.0)
        self.assertEqual(result["rates"]["q0_admitted_per_sec"], 1.0)
        self.assertEqual(result["rates"]["q0_delivered_copies_per_sec"], 1.0)
        # payload 1000 + assumed wire overhead 128 bytes
        self.assertEqual(result["resources"]["nic_ingress"]["required"], 1128.0)
        self.assertEqual(result["resources"]["nic_egress"]["required"], 1128.0)
        self.assertEqual(result["resources"]["disk_write_bytes"]["required"], 0.0)
        comps = result["resources"]["ram"]["components"]
        self.assertEqual(comps["connection_user_rss_bytes"]["bytes"], 10517)
        self.assertEqual(comps["kernel_socket_bytes"]["bytes"], 1000)
        self.assertEqual(comps["tls_state_bytes"]["bytes"], 0.0)
        # measured, assumed and unknown classes are separately visible
        self.assertIn("connection_user_rss_bytes", result["provenance"]["measured"])
        self.assertIn("subscription_state_bytes_per_subscription", result["provenance"]["assumed"])
        self.assertIn("kernel_socket_bytes_per_connection", result["provenance"]["unknown"])
        self.assertTrue(result["provenance"]["unknown"]["kernel_socket_bytes_per_connection"]["resolved"])
        self.assertIn("kernel_socket_bytes_per_connection", result["provenance"]["assumed"])
        self.assertEqual(result["prediction_status"], "PREDICTED")

    def test_monotonicity_for_connections_fanout_payload_and_durable_rates(self):
        baseline = cm.evaluate(self.model, self.model["worked_example"])

        more_conn = copy.deepcopy(self.model["worked_example"])
        more_conn["workload"]["connections"] += 1000
        more_conn["workload"]["idle_connections"] += 1000
        r_more_conn = cm.evaluate(self.model, more_conn)
        self.assertGreater(r_more_conn["resources"]["ram"]["required"],
                           baseline["resources"]["ram"]["required"])
        self.assertGreater(r_more_conn["resources"]["cpu"]["required"],
                           baseline["resources"]["cpu"]["required"])
        self.assertGreater(r_more_conn["resources"]["file_descriptors"]["required"],
                           baseline["resources"]["file_descriptors"]["required"])

        more_fanout = copy.deepcopy(self.model["worked_example"])
        more_fanout["workload"]["q0"]["recipients"] = 10
        more_fanout["workload"]["active_subscriptions"] = 10
        r_fanout = cm.evaluate(self.model, more_fanout)
        self.assertGreater(r_fanout["resources"]["nic_egress"]["required"],
                           baseline["resources"]["nic_egress"]["required"])
        self.assertGreater(r_fanout["resources"]["cpu"]["required"],
                           baseline["resources"]["cpu"]["required"])
        self.assertGreater(r_fanout["rates"]["q0_delivered_copies_per_sec"],
                           baseline["rates"]["q0_delivered_copies_per_sec"])

        more_rate = copy.deepcopy(self.model["worked_example"])
        more_rate["workload"]["q0"]["offered_rate"] = 200
        r_rate = cm.evaluate(self.model, more_rate)
        self.assertGreater(r_rate["resources"]["nic_ingress"]["required"],
                           baseline["resources"]["nic_ingress"]["required"])
        self.assertGreater(r_rate["resources"]["nic_egress"]["required"],
                           baseline["resources"]["nic_egress"]["required"])
        self.assertGreater(r_rate["resources"]["cpu"]["required"],
                           baseline["resources"]["cpu"]["required"])

        bigger_payload = copy.deepcopy(self.model["worked_example"])
        bigger_payload["workload"]["q0"]["payload_bytes"] = 512
        bigger_payload["workload"]["q1"]["payload_bytes"] = 512
        bigger_payload["workload"]["q2"]["payload_bytes"] = 512
        r_payload = cm.evaluate(self.model, bigger_payload)
        self.assertGreater(r_payload["resources"]["nic_egress"]["required"],
                           baseline["resources"]["nic_egress"]["required"])
        self.assertGreater(r_payload["resources"]["disk_write_bytes"]["required"],
                           baseline["resources"]["disk_write_bytes"]["required"])

        more_q1 = copy.deepcopy(self.model["worked_example"])
        more_q1["workload"]["q1"]["committed_rate"] = 100
        r_q1 = cm.evaluate(self.model, more_q1)
        self.assertGreater(r_q1["resources"]["disk_service"]["required_seconds_per_second"],
                           baseline["resources"]["disk_service"]["required_seconds_per_second"])
        self.assertGreater(r_q1["resources"]["disk_write_bytes"]["required"],
                           baseline["resources"]["disk_write_bytes"]["required"])
        self.assertGreater(r_q1["resources"]["disk_iops"]["required"],
                           baseline["resources"]["disk_iops"]["required"])

        more_q2 = copy.deepcopy(self.model["worked_example"])
        more_q2["workload"]["q2"]["committed_rate"] = 20
        r_q2 = cm.evaluate(self.model, more_q2)
        self.assertGreater(r_q2["resources"]["disk_service"]["required_seconds_per_second"],
                           baseline["resources"]["disk_service"]["required_seconds_per_second"])
        self.assertGreater(r_q2["resources"]["nic_egress"]["required"],
                           baseline["resources"]["nic_egress"]["required"])

    def test_over_budget_and_shed_rejection(self):
        tiny_ram = copy.deepcopy(self.model["worked_example"])
        tiny_ram["host"]["ram_bytes"] = 50_000_000
        result = cm.evaluate(self.model, tiny_ram)
        self.assertFalse(result["admission"]["permitted"])
        self.assertEqual(result["admission"]["decision"], "REJECT_OVER_BUDGET")
        self.assertEqual(result["admission"]["overload_state"], "SHED")
        self.assertEqual(result["rates"]["q0_admitted_per_sec"], 0.0)
        self.assertEqual(result["rates"]["q1_committed_per_sec"], 0.0)
        self.assertIn(("ram", "OVER_BUDGET"),
                      {(v["resource"], v["reason"]) for v in result["admission"]["violations"]})

        tiny_nic = copy.deepcopy(self.model["worked_example"])
        tiny_nic["host"]["nic_egress_bytes_per_sec"] = 1000
        result = cm.evaluate(self.model, tiny_nic)
        self.assertEqual(result["admission"]["decision"], "REJECT_OVER_BUDGET")
        self.assertIn(("nic_egress", "OVER_BUDGET"),
                      {(v["resource"], v["reason"]) for v in result["admission"]["violations"]})

        shed_only = copy.deepcopy(self.model["worked_example"])
        shed_only["host"]["cpu_cores"] = 0.33
        # Required CPU ~0.278; usable 0.33*0.9=0.297 -> utilization ~0.936, above SHED.
        result = cm.evaluate(self.model, shed_only)
        self.assertEqual(result["admission"]["decision"], "REJECT_SHED")
        self.assertEqual(result["admission"]["overload_state"], "SHED")
        self.assertFalse(result["admission"]["permitted"])

    def test_missing_unknown_inputs_fail_closed_and_are_not_zero(self):
        no_kernel = copy.deepcopy(self.model["worked_example"])
        no_kernel["assumptions"].pop("kernel_socket_bytes_per_connection")
        result = cm.evaluate(self.model, no_kernel)
        self.assertEqual(result["admission"]["decision"], "UNDECIDABLE_UNKNOWN_INPUT")
        self.assertFalse(result["admission"]["permitted"])
        self.assertIsNone(result["resources"]["ram"]["required"])
        self.assertIsNone(result["resources"]["ram"]["components"]["kernel_socket_bytes"]["bytes"])
        self.assertEqual(result["resources"]["ram"]["components"]["connection_user_rss_bytes"]["bytes"], 10517 * 10000)
        self.assertIsNone(result["rates"]["q0_admitted_per_sec"])
        self.assertIn("kernel_socket_bytes_per_connection",
                      {m["name"] for m in result["admission"]["missing_inputs"]})
        self.assertFalse(result["provenance"]["unknown"]["kernel_socket_bytes_per_connection"]["resolved"])

        tls_missing = base_scenario()
        tls_missing["workload"]["tls_enabled"] = True
        result = cm.evaluate(self.model, tls_missing)
        names = {m["name"] for m in result["admission"]["missing_inputs"]}
        self.assertIn("tls_state_bytes_per_connection", names)
        self.assertIn("tls_cpu_cores_per_connection", names)
        self.assertIsNone(result["resources"]["ram"]["required"])
        self.assertIsNone(result["resources"]["cpu"]["required"])

        durable_missing = copy.deepcopy(self.model["worked_example"])
        durable_missing["assumptions"].pop("q1_cpu_cores_per_commit")
        durable_missing["assumptions"].pop("q2_cpu_cores_per_commit")
        result = cm.evaluate(self.model, durable_missing)
        names = {m["name"] for m in result["admission"]["missing_inputs"]}
        self.assertIn("q1_cpu_cores_per_commit", names)
        self.assertIn("q2_cpu_cores_per_commit", names)
        self.assertIsNone(result["resources"]["cpu"]["required"])

    def test_missing_q2_history_is_diagnosed(self):
        scenario = copy.deepcopy(self.model["worked_example"])
        scenario["workload"]["q2"]["history_entries"] = None
        result = cm.evaluate(self.model, scenario)
        self.assertEqual(result["admission"]["decision"], "UNDECIDABLE_UNKNOWN_INPUT")
        self.assertIn("workload.q2.history_entries",
                      {m["name"] for m in result["admission"]["missing_inputs"]})
        self.assertIsNone(result["queues"]["durable_backlog_bound_bytes"])
        self.assertIsNone(result["resources"]["ram"]["required"])

    def test_measured_coefficients_cannot_be_overridden_by_scenario(self):
        scenario = base_scenario()
        scenario["assumptions"]["connection_user_rss_bytes"] = 1
        with self.assertRaises(cm.ModelError):
            cm.evaluate(self.model, scenario)
        bad = base_scenario()
        bad["assumptions"]["kernel_socket_bytes_per_connection"] = 0
        with self.assertRaises(cm.ModelError):
            cm.evaluate(self.model, bad)
        missing = base_scenario()
        del missing["host"]["ram_bytes"]
        with self.assertRaises(cm.ModelError):
            cm.evaluate(self.model, missing)

    def test_derived_limits_reserves_and_thresholds(self):
        result = cm.evaluate(self.model, self.model["worked_example"])
        self.assertEqual(result["admission_limits"]["max_connections"], 10000)
        self.assertGreater(result["admission_limits"]["max_q0_offers_per_sec"], 0)
        self.assertGreater(result["admission_limits"]["max_q1_commits_per_sec"], 0)
        self.assertGreater(result["admission_limits"]["max_q2_commits_per_sec"], 0)
        self.assertEqual(result["reserves"]["protected_control_ram_bytes"], 10000 * 4096)
        self.assertEqual(result["reserves"]["scheduler_control_reserve_messages"], 1)
        self.assertEqual(result["resources"]["ram"]["components"]["q1_shard_buffers_bytes"]["bytes"],
                         2 * 4 * 1024 * 1024)
        self.assertEqual(result["admission"]["fsync_p99_floor_ms"], 29.5)
        self.assertEqual(result["thresholds"]["ram_pressure_bytes"],
                         result["resources"]["ram"]["usable_budget"] * 0.70)
        self.assertAlmostEqual(result["queues"]["durable_backlog_bound_bytes"],
                               8 * 1024 * 1024 + 250 * 1684)

    def test_frozen_validation_points_evaluate_deterministically(self):
        decisions = {}
        for point in self.model["validation_points"]:
            first = cm.evaluate(self.model, point["scenario"])
            second = cm.evaluate(self.model, point["scenario"])
            self.assertEqual(json.dumps(first, sort_keys=True), json.dumps(second, sort_keys=True))
            self.assertIn(first["admission"]["decision"],
                          {"ADMIT", "ADMIT_PRESSURE", "REJECT_SHED",
                           "REJECT_OVER_BUDGET", "UNDECIDABLE_UNKNOWN_INPUT"})
            decisions[point["id"]] = first["admission"]["decision"]
        self.assertEqual(decisions["V1-idle-6400"], "ADMIT")
        self.assertEqual(decisions["V2-sparse-6400"], "ADMIT")
        self.assertEqual(decisions["V3-fanout-250x50"], "ADMIT")
        self.assertEqual(decisions["V4-mixed-durable-3200"], "ADMIT")
        self.assertEqual(decisions["V5-overload-fanout-1000x30"], "REJECT_OVER_BUDGET")


if __name__ == "__main__":
    unittest.main()
