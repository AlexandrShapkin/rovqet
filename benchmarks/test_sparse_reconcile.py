"""Negative-fixture tests for the independent sparse-activity reconciler."""
import copy
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

SPEC = importlib.util.spec_from_file_location("reconcile_sparse", Path(__file__).with_name("reconcile_sparse.py"))
RECON = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RECON)

BASE = 1_700_000_000_000_000_000
IDLE = {"connections": 1, "requested": 1}
SPARSE = {"publishers": 1, "subscribers": 1, "messages": 2, "copies": 2}
PROFILE = {
    "kind": "sparse",
    "total_sessions": 3,
    "idle_connections": 1,
    "idle_hold_secs": 3,
    "active_publishers": 1,
    "active_subscribers": 1,
    "rate": 1,
    "measured_secs": 2,
    "messages": 2,
    "expected_copies": 2,
    "payload_bytes": 256,
    "warmup_messages": 0,
    "drain_ms": 100,
    "broker_max_connections": 3,
}


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2) + "\n")


def write_jsonl(path, events):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(event, separators=(",", ":")) + "\n" for event in events))


def dist(values):
    values = sorted(values)
    def pct(n, d):
        rank = max(1, -(-len(values) * n // d))
        return values[min(rank - 1, len(values) - 1)]
    return {
        "count": len(values),
        "p50_ns": pct(50, 100), "p95_ns": pct(95, 100), "p99_ns": pct(99, 100),
        "p999_ns": pct(999, 1000), "max_ns": max(values),
        "buckets_ns": {str(value): values.count(value) for value in sorted(set(values))},
    }


def idle_events():
    return [
        {"event": "connection", "client": "idle-0", "connected": True,
         "authenticated": True, "at_ns": 0, "elapsed_ns": 1,
         "identity": "principal:1", "auth_required": None},
        {"event": "idle_sessions", "backend": "rovqet", "phase": "hold_start",
         "requested": 1, "established": 1, "retained": 1, "at_ns": 0},
        *[{"event": "idle_sessions", "backend": "rovqet", "phase": "hold_sample",
           "requested": 1, "established": 1, "retained": 1,
           "at_ns": int(seconds * 1e9)} for seconds in (0.5, 1.0, 1.5, 2.0, 2.5)],
        {"event": "idle_sessions", "backend": "rovqet", "phase": "hold_end",
         "requested": 1, "established": 1, "retained": 1, "at_ns": 3_000_000_000},
        {"event": "connection", "client": "idle-0", "connected": False,
         "authenticated": True, "at_ns": 3_010_000_000, "elapsed_ns": 1,
         "identity": None, "auth_required": None},
    ]


def load_events():
    return [
        {"event": "connection", "client": "pub-0", "connected": True,
         "authenticated": True, "at_ns": 50_000_000, "elapsed_ns": 1,
         "identity": "principal:1", "auth_required": None},
        {"event": "connection", "client": "sub-0", "connected": True,
         "authenticated": True, "at_ns": 60_000_000, "elapsed_ns": 1,
         "identity": "principal:1", "auth_required": None},
        {"event": "offered", "id": 0, "publisher": 0, "at_ns": 500_000_000,
         "measured": True, "digest": RECON.payload_digest(42, 0, 0, 256)},
        {"event": "offered", "id": 1, "publisher": 0, "at_ns": 1_500_000_000,
         "measured": True, "digest": RECON.payload_digest(42, 1, 0, 256)},
        {"event": "sent", "id": 0, "at_ns": 510_000_000},
        {"event": "sent", "id": 1, "at_ns": 1_510_000_000},
        {"event": "ack", "id": 0, "at_ns": 530_000_000, "outcome": "admitted"},
        {"event": "ack", "id": 1, "at_ns": 1_530_000_000, "outcome": "admitted"},
        {"event": "delivery", "id": 0, "subscriber": 0, "at_ns": 550_000_000,
         "digest": RECON.payload_digest(42, 0, 0, 256)},
        {"event": "delivery", "id": 1, "subscriber": 0, "at_ns": 1_600_000_000,
         "digest": RECON.payload_digest(42, 1, 0, 256)},
    ]


def load_summary(events):
    offers = [event for event in events if event["event"] == "offered"]
    deliveries = [event for event in events if event["event"] == "delivery"]
    acks = [event for event in events if event["event"] == "ack"]
    sent = {event["id"]: event["at_ns"] for event in events if event["event"] == "sent"}
    offered_to_delivery = [event["at_ns"] - offers[event["id"]]["at_ns"] for event in deliveries]
    e2e = [event["at_ns"] - sent[event["id"]] for event in deliveries]
    ack_latency = [event["at_ns"] - sent[event["id"]] for event in acks]
    return {
        "origin_unix_ns": BASE,
        "valid": True,
        "error_events_or_invalid_records": 0,
        "event_queue_overflow": False,
        "config": {"seed": 42, "publishers": 1, "subscribers": 1, "messages": 2,
                   "rate": 1, "payload_bytes": 256, "warmup_messages": 0},
        "measurement": {
            "mode": "load", "authenticated_publishers": 1, "authenticated_subscribers": 1,
            "connection_failures": 0, "not_attempted": 0, "publishers_finished": True,
            "measured_offers": 2, "first_measured_offer_ns": 500_000_000,
            "last_measured_offer_ns": 1_500_000_000, "max_measured_offer_lateness_ns": 0,
            "late_measured_offers_over_1ms": 0,
        },
        "oracle": {
            "offered": 2, "delivered": 2, "unique_delivered": 2, "duplicates": 0,
            "corrupt": 0, "unexpected": 0, "admitted": 2, "published_unconfirmed": 0,
            "expected_fanout_deliveries": 2, "missing_admitted": 0,
            "deliveries_per_subscriber": [2], "client_dropped": 0, "rejected": 0,
            "unknown": 0, "incomplete_outcomes": 0, "incomplete": False,
            "offered_to_delivery_latency": dist(offered_to_delivery),
            "e2e_latency": dist(e2e), "ack_latency": dist(ack_latency),
        },
    }


def idle_summary():
    return {
        "origin_unix_ns": BASE,
        "valid": True,
        "measurement": {
            "mode": "idle", "requested_connections": 1, "established_connections": 1,
            "connection_failures": 0, "not_attempted": 0,
            "min_retained_connections": 1, "end_retained_connections": 1,
            "identity_distinct": 1, "hold_secs": 3.0,
            "heartbeats_sent": 0, "heartbeat_failures": 0,
            "connection_establishment_secs": 0.1, "disconnect_secs": 0.01,
        },
    }


def build_fixture(root):
    run = root / "run"
    write_json(run / "run.json", {
        "status": "COMPLETE", "profile": "FIXTURE", "profile_config": PROFILE,
        "backend": "rovqet", "seed": 42, "git_sha": "fixture",
        "working_tree_dirty": False, "tracked_tree_clean": True,
    })
    events = load_events()
    write_jsonl(run / "generator-load/events.jsonl", events)
    write_json(run / "generator-load/summary.json", load_summary(events))
    idle = idle_events()
    write_jsonl(run / "generator-idle/events.jsonl", idle)
    write_json(run / "generator-idle/summary.json", idle_summary())
    resources = []
    for index in range(26):
        at = index * 100_000_000
        resources.append({
            "time_mono_ns": at, "time_unix_ns": BASE + at,
            "broker": {"rss_bytes": 10_000_000 + index, "cpu_seconds": index * 0.001,
                       "fd_count": 100},
            "generator_idle": {"rss_bytes": 20_000_000, "cpu_seconds": index * 0.001,
                               "fd_count": 200},
            "generator_load": {"rss_bytes": 5_000_000, "cpu_seconds": index * 0.001,
                               "fd_count": 50},
        })
    write_jsonl(run / "resources.jsonl", resources)
    sockets = []
    for index in range(16):
        at = index * 200_000_000
        sockets.append({
            "time_mono_ns": at, "time_unix_ns": BASE + at,
            "broker_sockets": {"status": "AVAILABLE", "established": 3,
                               "remote_ports_distinct": 3, "socket_fds": 3,
                               "other_socket_fds": 0, "scope": "fixture"},
        })
    write_jsonl(run / "sockets.jsonl", sockets)
    return run


class SparseReconcileFixtures(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name)

    def tearDown(self):
        self.directory.cleanup()

    def assert_invalid(self, run, needle):
        result = RECON.reconcile_run(run, replay=False)
        self.assertEqual(result["status"], "INVALID", result["reasons"])
        self.assertTrue(any(needle in reason for reason in result["reasons"]),
                        result["reasons"])

    def test_valid_fixture_is_complete(self):
        result = RECON.reconcile_run(build_fixture(self.root), replay=False)
        self.assertEqual(result["status"], "COMPLETE", result["reasons"])
        self.assertEqual(result["checks"]["load"]["copies"], 2)
        self.assertEqual(result["checks"]["retention"]["min_in_window"], 1)

    def test_missing_identity_is_invalid(self):
        run = build_fixture(self.root)
        events = idle_events()[1:]
        write_jsonl(run / "generator-idle/events.jsonl", events)
        self.assert_invalid(run, "idle")

    def test_retained_below_requested_is_invalid(self):
        run = build_fixture(self.root)
        events = idle_events()
        events[2]["retained"] = 0
        write_jsonl(run / "generator-idle/events.jsonl", events)
        self.assert_invalid(run, "retained")

    def test_heartbeat_failure_is_invalid(self):
        run = build_fixture(self.root)
        summary = idle_summary()
        summary["measurement"]["heartbeat_failures"] = 1
        write_json(run / "generator-idle/summary.json", summary)
        self.assert_invalid(run, "heartbeat")

    def test_missing_resource_accounting_is_invalid(self):
        run = build_fixture(self.root)
        (run / "resources.jsonl").unlink()
        self.assert_invalid(run, "resources")

    def test_truncated_journal_is_invalid(self):
        run = build_fixture(self.root)
        path = run / "generator-load/events.jsonl"
        raw = path.read_bytes()
        path.write_bytes(raw[:-1])
        self.assert_invalid(run, "truncated")

    def test_invalid_sampler_timing_is_invalid(self):
        run = build_fixture(self.root)
        rows = [json.loads(line) for line in (run / "resources.jsonl").read_text().splitlines()]
        rows = [row for index, row in enumerate(rows) if index not in (6, 7, 8)]
        write_jsonl(run / "resources.jsonl", rows)
        self.assert_invalid(run, "sampler gap")

    def test_missing_copy_is_invalid(self):
        run = build_fixture(self.root)
        events = [event for event in load_events()
                  if not (event["event"] == "delivery" and event["id"] == 1)]
        write_jsonl(run / "generator-load/events.jsonl", events)
        self.assert_invalid(run, "deliveries")

    def test_wrong_digest_is_invalid(self):
        run = build_fixture(self.root)
        events = load_events()
        events[-1]["digest"] = "0" * 64
        write_jsonl(run / "generator-load/events.jsonl", events)
        self.assert_invalid(run, "digest mismatch")

    def test_duplicate_copy_is_invalid(self):
        run = build_fixture(self.root)
        events = load_events()
        events.append(copy.deepcopy(events[-1]))
        write_jsonl(run / "generator-load/events.jsonl", events)
        self.assert_invalid(run, "duplicate delivery")

    def test_schedule_below_threshold_is_invalid(self):
        run = build_fixture(self.root)
        events = load_events()
        events[3]["at_ns"] = 5_500_000_000
        write_jsonl(run / "generator-load/events.jsonl", events)
        self.assert_invalid(run, "actual measured offer rate")

    def test_admission_semantics_mislabel_is_invalid(self):
        run = build_fixture(self.root)
        events = load_events()
        events[6]["outcome"] = "published_unconfirmed"
        write_jsonl(run / "generator-load/events.jsonl", events)
        self.assert_invalid(run, "Rovqet admitted count")


if __name__ == "__main__":
    unittest.main()
