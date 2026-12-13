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


if __name__ == "__main__":
    unittest.main()
