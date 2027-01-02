import copy
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(Path(__file__).resolve().parent))
import m0f_oracle as oracle  # noqa: E402


class M0fOracleTests(unittest.TestCase):
    def test_nearest_rank_and_quantiles(self):
        self.assertEqual(oracle.nearest_rank([], 99), None)
        self.assertEqual(oracle.nearest_rank([5], 99), 5)
        self.assertEqual(oracle.nearest_rank([1, 2, 3, 4, 5], 50), 3)
        self.assertEqual(oracle.nearest_rank([1, 2, 3, 4, 5], 99), 5)
        self.assertEqual(oracle.nearest_rank(list(range(100)), 99), 98)
        summary = oracle.quantile_summary([10, 20, 30])
        self.assertEqual(summary["count"], 3)
        self.assertEqual(summary["min"], 10)
        self.assertEqual(summary["max"], 30)

    def test_schedule_formula_and_offered_count(self):
        capacity, percent, duration = 20000, 30, 100_000_000
        first = oracle.scheduler_schedules(42, capacity, percent, duration)
        second = oracle.scheduler_schedules(42, capacity, percent, duration)
        self.assertEqual(first, second)
        self.assertEqual(first[0], 0)
        self.assertTrue(all(a <= b for a, b in zip(first, first[1:])))
        self.assertTrue(all(value < duration for value in first))
        self.assertTrue(500 < len(first) < 700)
        self.assertNotEqual(first, oracle.scheduler_schedules(43, capacity, percent, duration))

    def test_class_mix_and_payload(self):
        counts = [0, 0, 0, 0]
        for item_id in range(20):
            counts[oracle.class_for(42, item_id)] += 1
        self.assertEqual(counts, [1, 3, 6, 10])
        payload = oracle.workload_payload(42, 7, 64)
        self.assertEqual(len(payload), 64)
        self.assertEqual(payload[:8], (7).to_bytes(8, "big"))
        self.assertEqual(oracle.sha256_bytes(payload), oracle.payload_digest(42, 7, 64))
        self.assertNotEqual(payload, oracle.workload_payload(42, 8, 64))
        self.assertNotEqual(payload, oracle.workload_payload(43, 7, 64))

    def test_planned_runs_order_and_rotation(self):
        profiles = {
            "seeds": [42, 43],
            "blocks_per_profile": 2,
            "profile_order": ["p1", "p2"],
            "experiment_defaults": {
                "scheduler": {"candidates": ["a", "b", "c"], "capacity": 1},
            },
            "profiles": {
                "p1": {"experiment": "scheduler", "settings": {}},
                "p2": {"experiment": "scheduler", "settings": {}},
            },
        }
        passport = {"profile_order": ["p1", "p2"], "expected_runs": 12}
        runs = oracle.planned_runs(profiles, passport)
        self.assertEqual(len(runs), 12)
        first_profile_blocks = [r for r in runs if r["profile"] == "p1"]
        self.assertEqual([r["block"] for r in first_profile_blocks], [0, 0, 0, 1, 1, 1])
        self.assertEqual([r["candidate"] for r in first_profile_blocks[:3]], ["a", "b", "c"])
        # (profile_index=1, block=0) rotates by 1
        self.assertEqual([r["candidate"] for r in runs if r["profile"] == "p2" and r["block"] == 0], ["b", "c", "a"])
        with self.assertRaises(ValueError):
            oracle.planned_runs(profiles, {"profile_order": ["p2", "p1"], "expected_runs": 12})

    def test_placement_models_are_stable_and_rack_aware(self):
        nodes = [
            {"node": 1, "rack": "a"}, {"node": 2, "rack": "a"},
            {"node": 3, "rack": "b"}, {"node": 4, "rack": "b"},
            {"node": 5, "rack": "c"},
        ]
        all_alive = {1, 2, 3, 4, 5}
        for candidate in ("rendezvous", "consistent_ring"):
            owners, reps = oracle.desired_owners(candidate, nodes, all_alive, 16, 3, 16)
            for rep_set in reps:
                self.assertEqual(len(rep_set), 3)
                self.assertEqual(len({rack for _, rack in rep_set}), 3)
            reduced = {1, 2, 3, 4}
            reduced_owners, _ = oracle.desired_owners(candidate, nodes, reduced, 16, 3, 16)
            for pid in range(16):
                if owners[pid] != 5:
                    self.assertEqual(owners[pid], reduced_owners[pid])

    def test_placement_reconcile_static_and_negative(self):
        settings = {
            "nodes": [{"node": 1, "rack": "a"}, {"node": 2, "rack": "b"}, {"node": 3, "rack": "c"}],
            "partitions": 2, "replicas": 2, "requests": 2, "hot_fraction_percent": 80,
            "hot_partition": 0, "mode": "uniform", "duration_ms": 1000,
            "mutation_rate_per_sec": 1, "stale_transitions": 1, "stale_requests": 2,
            "stale_requests_per_transition": 2, "ring_vnodes": 8, "lease_valid_for_ms": 60000,
        }
        run = {"run_id": "u-b0-rendezvous", "profile": "placement-uniform", "candidate": "rendezvous", "block": 0, "seed": 42, "experiment": "placement", "settings": settings}
        alive = {1, 2, 3}
        owners, reps = oracle.desired_owners("rendezvous", settings["nodes"], alive, 2, 2, 8)
        events = [
            {"event": "header", "campaign": oracle.CAMPAIGN, "profile": run["profile"], "candidate": run["candidate"], "seed": 42, "block": 0, "experiment": "placement", "settings": settings},
        ]
        for node in settings["nodes"]:
            events.append({"event": "metadata_install", "revision": 1, "node": node["node"], "validate_ns": 1, "install_ns": 2})
        for pid in range(2):
            events.append({"event": "partition", "partition": pid, "owner": owners[pid], "epoch": 1, "replicas": [n for n, _ in reps[pid]], "racks": [r for _, r in reps[pid]]})
        for item_id in range(2):
            pid = oracle.placement_request_partition(settings, 42, item_id, False)
            entry = oracle.placement_entry_node(settings, alive, 42, item_id)
            owner = owners[pid]
            events.append({
                "event": "request", "id": item_id, "partition": pid, "hot": False,
                "entry_node": entry, "owner": owner, "epoch": 1,
                "decision": "local" if entry == owner else "forward", "target_node": owner,
                "hops": 0 if entry == owner else 1, "served": True, "route_ns": 10,
            })
        events.extend([
            {"event": "proc", "before": {"io": None, "stats": {}}, "after": {"io": None, "stats": {}}},
            {"event": "summary", "wall_ns": 100, "partitions": 2, "nodes": 3, "mode": "uniform"},
        ])
        verdict = oracle.reconcile_placement(run, events)
        self.assertEqual(verdict["status"], "PASS", verdict["failures"])
        bad = copy.deepcopy(events)
        for event in bad:
            if event.get("event") == "request":
                event["owner"] = 99
                break
        self.assertEqual(oracle.reconcile_placement(run, bad)["status"], "FAIL")

    def test_scheduler_reconcile_valid_and_negative(self):
        settings = {
            "load_percent": 100, "capacity": 4, "control_reserve": 1, "duration_ns": 200_000_000,
            "service_spin_iters": 1, "max_wait_ticks": 8, "measured_capacity_per_sec": 10,
            "overhead_samples": 2, "overhead_ops_per_sample": 4,
        }
        # 10/s * 0.2s = 2 offered items
        run = {"run_id": "s-b0-wrr_existing", "profile": "sched-100", "candidate": "wrr_existing", "block": 0, "seed": 40, "experiment": "scheduler", "settings": settings}
        schedules = oracle.scheduler_schedules(40, 10, 100, settings["duration_ns"])
        self.assertEqual(len(schedules), 3)
        events = [
            {"event": "header", "campaign": oracle.CAMPAIGN, "profile": run["profile"], "candidate": run["candidate"], "seed": 40, "block": 0, "experiment": "scheduler", "settings": settings},
        ]
        class_counts = [0, 0, 0, 0]
        for item_id, scheduled in enumerate(schedules):
            class_index = oracle.class_for(40, item_id)
            class_counts[class_index] += 1
            wait = 10 + item_id
            events.append({"event": "served", "id": item_id, "class": oracle.CLASS_NAMES[class_index], "enqueue_ns": scheduled, "dequeue_ns": scheduled + wait, "wait_ns": wait, "depth_at_enqueue": 0})
        events.extend([
            {"event": "overhead", "ops_per_sample": 4, "sample_ns": [40, 44]},
            {"event": "proc", "before": {"io": None, "stats": {}}, "after": {"io": None, "stats": {}}},
            {"event": "summary", "offered": len(schedules), "admitted": len(schedules), "rejected": 0, "served": len(schedules),
             "class_served": class_counts, "class_admitted": class_counts, "class_rejected": [0, 0, 0, 0],
             "depth_max": 1, "workload_ns": 10, "wall_ns": 50, "service_spin_iters": 1, "capacity": 4, "control_reserve": 1},
        ])
        verdict = oracle.reconcile_scheduler(run, events)
        self.assertEqual(verdict["status"], "PASS", verdict["failures"])
        bad = copy.deepcopy(events)
        for event in bad:
            if event.get("event") == "served" and event["id"] == 1:
                event["class"] = "control"
        self.assertEqual(oracle.reconcile_scheduler(run, bad)["status"], "FAIL")
        bad2 = copy.deepcopy(events)
        bad2.insert(2, {"event": "served", "id": 1, "class": "bulk", "enqueue_ns": 1, "dequeue_ns": 2, "wait_ns": 1, "depth_at_enqueue": 0})
        self.assertEqual(oracle.reconcile_scheduler(run, bad2)["status"], "FAIL")
        bad3 = copy.deepcopy(events)
        for event in bad3:
            if event.get("event") == "served" and event["id"] == 0:
                event["enqueue_ns"] += 1
                event["dequeue_ns"] += 1
        self.assertEqual(oracle.reconcile_scheduler(run, bad3)["status"], "FAIL")

    def test_grouping_plan_and_q2_expected_writes(self):
        settings = {
            "layer": "q1", "mode": "hot_partition", "q1_partitions": 4, "q2_partitions": 4,
            "q1_candidates": [{"name": "q1-g1", "partitions_per_shard": 1}, {"name": "q1-g4", "partitions_per_shard": 4}],
            "q2_candidates": [{"name": "q2-g1", "partitions_per_shard": 1}, {"name": "q2-g4", "partitions_per_shard": 4}],
            "payload_bytes": 16, "q1_rounds": 2, "q1_hot_rounds": 2, "q1_hot_per_round": 2, "q1_cold_per_round": 2,
            "q2_uniform_writes": 4, "q2_hot_writes": 5, "q2_hot_fraction_percent": 80,
            "q2_catchup_initial_writes": 2, "q2_catchup_post_snapshot_writes": 2,
            "rf": 3, "election_timeout_ms": 100, "heartbeat_interval_ms": 50,
            "snapshot_logs_since_last": 4, "max_payload_entries": 8, "max_segment_bytes": 65536,
            "control_probe": False, "control_probe_interval_us": 1000, "lease_valid_for_ms": 1000,
        }
        group_size, rounds = oracle.q1_plan(settings, 42, "q1-g4")
        self.assertEqual(group_size, 4)
        self.assertEqual(len(rounds), 2)
        self.assertEqual(sum(len(r) for r in rounds), 8)
        logical = {}
        for round_messages in rounds:
            for message in round_messages:
                pid = message["partition"]
                self.assertEqual(message["logical_offset"], logical.get(pid, 0))
                logical[pid] = logical.get(pid, 0) + 1
        hot = sum(1 for r in rounds for m in r if m["partition"] == 0)
        self.assertEqual(hot, 4)
        uniform = oracle.q2_expected_writes(settings, "uniform", 4)
        self.assertEqual([pid for _, pid in uniform], [0, 1, 2, 3])
        hot_plan = oracle.q2_expected_writes(settings, "hot_partition", 4)
        self.assertEqual(sum(1 for _, pid in hot_plan if pid == 0), 4)
        catchup = oracle.q2_expected_writes(settings, "catchup_snapshot", 4)
        self.assertEqual(catchup, [(0, 0), (1, 1), (2, 0), (3, 1)])

    def test_seal_and_checksum_detection(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "a.txt").write_text("hello", encoding="utf-8")
            oracle.seal_evidence(root)
            self.assertTrue((root / "manifest.json").is_file())
            self.assertTrue((root / "checksums.sha256").is_file())
            checksums = (root / "checksums.sha256").read_text(encoding="utf-8")
            self.assertIn(oracle.sha256_file(root / "a.txt"), checksums)
            (root / "a.txt").write_text("tampered", encoding="utf-8")
            reasons = oracle.verify_evidence(root)
            self.assertTrue(any("checksum mismatch" in reason for reason in reasons))


if __name__ == "__main__":
    unittest.main()
