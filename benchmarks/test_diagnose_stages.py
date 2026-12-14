import json
import tempfile
import unittest
from pathlib import Path

import diagnose_stages


def event(**values):
    return values


def write_run(root: Path, events, summary=None, diagnostics=None):
    generator = root / "generator"
    generator.mkdir(parents=True)
    (generator / "events.jsonl").write_text(
        "".join(json.dumps(item) + "\n" for item in events), encoding="utf-8"
    )
    if summary is not None:
        (generator / "summary.json").write_text(json.dumps(summary), encoding="utf-8")
    if diagnostics is not None:
        (generator / "diagnostics.jsonl").write_text(
            "".join(json.dumps(item) + "\n" for item in diagnostics), encoding="utf-8"
        )


class StageDiagnosisTests(unittest.TestCase):
    def synthetic(self):
        return [
            event(event="run_start", at_ns=0, config={}),
            event(
                event="offer",
                lane="q1",
                id=0,
                publisher=0,
                sequence=0,
                measured=True,
                scheduled_ns=0,
                at_ns=10,
                digest="a" * 64,
            ),
            event(event="sent", lane="q1", id=0, at_ns=20),
            event(
                event="ack",
                lane="q1",
                id=0,
                at_ns=30,
                outcome="committed_local",
                offset=0,
                incarnation=1,
            ),
            event(
                event="delivery",
                lane="q1",
                id=0,
                subscriber=0,
                measured=True,
                at_ns=40,
                digest="a" * 64,
                offset=0,
                incarnation=1,
            ),
            event(
                event="consumer_ack",
                lane="q1",
                id=0,
                subscriber=0,
                at_ns=50,
                offset=0,
                incarnation=1,
                generation=1,
            ),
            event(event="run_end", at_ns=60, outcome="complete"),
        ]

    def test_exact_join_and_no_percentile_subtraction(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_run(root, self.synthetic())
            result = diagnose_stages.diagnose(root)
            lane = result["lanes"]["q1"]
            self.assertEqual(lane["violations"], {})
            self.assertEqual(lane["measured"]["offer_sent"]["p99"], 10)
            self.assertEqual(lane["measured"]["sent_ack"]["p99"], 10)
            self.assertEqual(lane["measured"]["offer_ack"]["p99"], 20)
            self.assertEqual(lane["measured"]["offer_delivery"]["p99"], 30)
            self.assertEqual(lane["measured"]["delivery_cack"]["p99"], 10)
            self.assertEqual(lane["measured"]["offer_cack"]["p99"], 40)
            self.assertEqual(lane["signs"]["ack_before_delivery"], 1)
            self.assertEqual(lane["signs"]["ack_before_cack"], 1)

    def test_duplicate_identity_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            events = self.synthetic()
            events.insert(2, dict(events[1]))
            write_run(root, events)
            with self.assertRaises(diagnose_stages.EvidenceError):
                diagnose_stages.diagnose(root)

    def test_summary_semantics_distinguish_legacy_send_receipt(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary = {
                "lanes": {
                    "q1": {
                        "e2e_latency": {"count": 1, "p99_ns": 20},
                    }
                }
            }
            write_run(root, self.synthetic(), summary=summary)
            result = diagnose_stages.diagnose(root)
            semantics = result["summary_semantics"]["lanes"]["q1"]
            self.assertTrue(semantics["matches_sent_delivery"])
            self.assertFalse(semantics["matches_offer_delivery"])

    def test_diagnostic_batch_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            diagnostics = [
                event(
                    event="run_start",
                    at_ns=0,
                    schema="rovqet-diagnostic-v1",
                    timebase="same_process_generator_monotonic_ns",
                    pid=1,
                    max_records=10,
                ),
                event(
                    event="fetch_batch",
                    at_ns=1,
                    lane="q1",
                    batch=1,
                    phase="begin",
                    requested_max=32,
                    received=None,
                ),
                event(
                    event="batch_member",
                    at_ns=2,
                    lane="q1",
                    batch=1,
                    index=0,
                    id=0,
                ),
                event(
                    event="fetch_batch",
                    at_ns=3,
                    lane="q1",
                    batch=1,
                    phase="end",
                    requested_max=32,
                    received=1,
                ),
                event(event="run_end", at_ns=4, emitted=4, truncated=False),
            ]
            write_run(root, self.synthetic(), diagnostics=diagnostics)
            result = diagnose_stages.diagnose(root)
            self.assertEqual(result["diagnostics"]["status"], "PRESENT")
            self.assertEqual(result["diagnostics"]["problems"], [])


    def multi_publisher(self, prior_ack_at, current_offer_at, current_sent_at):
        return [
            event(event="run_start", at_ns=0, config={}),
            event(event="offer", lane="q1", id=0, publisher=0, sequence=0,
                  measured=True, scheduled_ns=0, at_ns=0, digest="a" * 64),
            event(event="sent", lane="q1", id=0, at_ns=1),
            event(event="ack", lane="q1", id=0, at_ns=prior_ack_at,
                  outcome="committed_local", offset=0, incarnation=1),
            event(event="offer", lane="q1", id=1, publisher=1, sequence=0,
                  measured=True, scheduled_ns=0, at_ns=0, digest="b" * 64),
            event(event="sent", lane="q1", id=1, at_ns=1),
            event(event="ack", lane="q1", id=1, at_ns=300,
                  outcome="committed_local", offset=1, incarnation=1),
            event(event="offer", lane="q1", id=2, publisher=0, sequence=1,
                  measured=True, scheduled_ns=40, at_ns=current_offer_at,
                  digest="c" * 64),
            event(event="sent", lane="q1", id=2, at_ns=current_sent_at),
            event(event="ack", lane="q1", id=2, at_ns=current_sent_at + 10,
                  outcome="committed_local", offset=2, incarnation=1),
            event(event="run_end", at_ns=1000, outcome="complete"),
        ]

    def test_exact_multi_publisher_predecessor_positive(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            # id 2 (publisher 0, sequence 1) waits for id 0's ACK at 100 and is sent
            # at 200. The delayed publisher-1 ACK at 300 must not be used.
            write_run(root, self.multi_publisher(100_000_000, 50_000_000, 200_000_000))
            result = diagnose_stages.diagnose(root)
            blocked = result["lanes"]["q1"]["blocked_by_prior_ack"]
            self.assertEqual(blocked["count_gt_1ms"], 1)
            self.assertEqual(blocked["p99_send_delay"], 150_000_000)
            self.assertEqual(result["lanes"]["q1"]["per_publisher"]["0"]["blocked"], 1)
            self.assertEqual(result["lanes"]["q1"]["per_publisher"]["1"]["blocked"], 0)

    def test_exact_multi_publisher_predecessor_negative_gap(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            # Prior ACK is after the current send: no observed overlap.
            write_run(root, self.multi_publisher(300_000_000, 50_000_000, 200_000_000))
            result = diagnose_stages.diagnose(root)
            self.assertEqual(result["lanes"]["q1"]["blocked_by_prior_ack"]["count_gt_1ms"], 0)
            second = Path(directory) / "second"
            write_run(second, self.multi_publisher(10_000_000, 50_000_000, 200_000_000))
            result = diagnose_stages.diagnose(second)
            # A prior ACK before the offer is not a blocker either.
            self.assertEqual(result["lanes"]["q1"]["blocked_by_prior_ack"]["count_gt_1ms"], 0)

    def test_wrong_publisher_construction_does_not_create_blocker(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            # id - publisher would be id 1 (publisher 1), whose ACK is at 300. The
            # exact predecessor for publisher 0 is id 0, whose ACK is at 10.
            write_run(root, self.multi_publisher(10_000_000, 50_000_000, 200_000_000))
            result = diagnose_stages.diagnose(root)
            self.assertEqual(result["lanes"]["q1"]["blocked_by_prior_ack"]["count_gt_1ms"], 0)

    def test_missing_predecessor_does_not_create_blocker(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            events = self.multi_publisher(100, 50, 200)
            events = [item for item in events if not (item.get("event") == "offer" and item.get("id") == 0)]
            write_run(root, events)
            result = diagnose_stages.diagnose(root)
            self.assertEqual(result["lanes"]["q1"]["blocked_by_prior_ack"]["count_gt_1ms"], 0)


    def test_server_stage_lifecycle_allows_submit_race(self):
        events = [
            event(event="run_start", at_ns=0, schema="rovqet-stage-diagnostic-v1",
                  timebase="same_process_server_monotonic_ns", pid=1, role="q1", max_records=100),
            event(event="q1_route_receive", at_ns=10, request_id=7, message_id="1000000",
                  producer_id="100000", sequence=0, producer_epoch=0),
            event(event="q1_durable_stage", at_ns=20, stage="q1_append_begin",
                  message_id="1000000", producer_id="100000", sequence=0, producer_epoch=0),
            event(event="q1_durable_stage", at_ns=30, stage="q1_append_end",
                  message_id="1000000", producer_id="100000", sequence=0, producer_epoch=0),
            event(event="q1_partition_submit", at_ns=35, request_id=7,
                  message_id="1000000", producer_id="100000", sequence=0),
            event(event="q1_durable_stage", at_ns=40, stage="q1_sync_begin",
                  message_id="1000000", producer_id="100000", sequence=0, producer_epoch=0),
            event(event="q1_durable_stage", at_ns=50, stage="q1_sync_end",
                  message_id="1000000", producer_id="100000", sequence=0, producer_epoch=0),
            event(event="q1_partition_outcome", at_ns=60, request_id=7,
                  message_id="1000000", producer_id="100000", sequence=0,
                  outcome="committed_local", offset=0, incarnation="42"),
            event(event="run_end", at_ns=70, emitted=8, truncated=False, failed=False),
        ]
        result = diagnose_stages.validate_server_diagnostics(events)
        self.assertEqual(result["problems"], [])

    def test_server_stage_lifecycle_rejects_missing_sync_and_failed_end(self):
        events = [
            event(event="run_start", at_ns=0, schema="rovqet-stage-diagnostic-v1",
                  timebase="same_process_server_monotonic_ns", pid=1, role="q1", max_records=100),
            event(event="q1_route_receive", at_ns=10, request_id=7, message_id="1000000",
                  producer_id="100000", sequence=0, producer_epoch=0),
            event(event="q1_partition_submit", at_ns=20, request_id=7,
                  message_id="1000000", producer_id="100000", sequence=0),
            event(event="q1_durable_stage", at_ns=30, stage="q1_append_begin",
                  message_id="1000000", producer_id="100000", sequence=0, producer_epoch=0),
            event(event="q1_durable_stage", at_ns=40, stage="q1_append_end",
                  message_id="1000000", producer_id="100000", sequence=0, producer_epoch=0),
            event(event="q1_partition_outcome", at_ns=50, request_id=7,
                  message_id="1000000", producer_id="100000", sequence=0,
                  outcome="committed_local", offset=0, incarnation="42"),
            event(event="run_end", at_ns=60, emitted=7, truncated=False, failed=True),
        ]
        result = diagnose_stages.validate_server_diagnostics(events)
        self.assertTrue(any("failed or truncated" in problem for problem in result["problems"]))
        self.assertTrue(any("durable stages" in problem for problem in result["problems"]))


if __name__ == "__main__":
    unittest.main()
