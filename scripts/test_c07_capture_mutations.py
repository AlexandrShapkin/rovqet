"""Regression tests against retained observations, never a reconstructed trace."""
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import q1_oracle as oracle


ROOT = oracle.EVIDENCE_ROOT
C04 = Path("c04-q2-publish/q2-publish.jsonl")
C03 = Path("c03-q2-raft/scenario-15.jsonl")
AUTHORITATIVE = ROOT / "c07-cluster-fault-gate/authoritative-verification"
LIVE = Path(os.environ.get("C07_MUTATION_JOURNAL", AUTHORITATIVE / "fault-gate.jsonl"))
F3 = "consumer-ack-refused-without-q2-majority"


def load(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


class Captures(unittest.TestCase):
    def test_retained_control(self):
        result = oracle.reconcile_cluster_fault_gate(load(LIVE))
        self.assertEqual(result["verdict"], oracle.PASS, result)

    def test_outage_identity_and_raw_observations(self):
        for mutation in ("stdout", "command", "delivery", "cursor", "retry"):
            with self.subTest(mutation=mutation):
                rows = load(LIVE)
                ack = next(r for r in rows if r.get("phase") == "surviving_two_voter_ack")
                if mutation == "stdout":
                    ack["stdout"] = ""
                elif mutation == "command":
                    ack["command"][3] = "0"
                elif mutation == "delivery":
                    next(r for r in rows if r.get("phase") == "post_failure"
                         and r["event"] == "consumer_delivery")["token"]["incarnation"] += 1
                elif mutation == "cursor":
                    next(r for r in rows[rows.index(ack):] if r.get("kind") == "group_cursor")["cursors"].pop("2")
                else:
                    next(r for r in rows[rows.index(ack):] if r["event"] == "publication_attempt")["producer"] += 1
                result = oracle.reconcile_cluster_fault_gate(rows)
                self.assertEqual(result["verdict"], oracle.INVALID, result)

    def test_f3_outage_cursor_cannot_use_a_later_ack(self):
        rows = load(LIVE)
        outage = next(r for r in rows if r.get("scenario") == F3
                      and r.get("phase") == "post_quorum_loss_attempt")
        ack = next(r for r in rows if r.get("scenario") == F3
                   and r.get("phase") == "post_restore_idempotency")
        before = json.dumps(ack, sort_keys=True)
        # The only change is the surviving cursor during the continuous outage;
        # the recovery ACK that later commits offset 0 stays byte-identical.
        outage["progress"]["1"]["cursor"] = 1
        self.assertEqual(json.dumps(ack, sort_keys=True), before)
        result = oracle.reconcile_cluster_fault_gate(rows)
        self.assertEqual(result["verdict"], oracle.FAIL, result)
        reasons = " | ".join(result["reasons"])
        self.assertIn("advanced to 1 during the outage", reasons)
        self.assertIn("outran the completed prefix 0", reasons)

    def test_f3_as_of_cursor_observation_is_required(self):
        rows = [r for r in load(LIVE) if not (r.get("scenario") == F3
                and r.get("phase") == "post_quorum_loss_attempt")]
        result = oracle.reconcile_cluster_fault_gate(rows)
        self.assertEqual(result["verdict"], oracle.INVALID, result)
        self.assertIn("as-of cursor observation during the minority interval",
                      " | ".join(result["reasons"]))

    def test_disjoint_stops_are_not_quorum_loss(self):
        rows = load(LIVE)
        cuts = [r for r in rows if r.get("event") == "voter_stop_observed" and
                r.get("scenario") == F3]
        first = rows.index(cuts[0])
        insertion = next(r for r in rows[first:] if r["event"] == "broker_killed" and r["node"] == 3)
        for event in ("broker_started", "voter_restarted_on_original_storage"):
            row = next(r for r in rows[first:] if r["event"] == event and r["node"] == 2)
            rows.remove(row)
            rows.insert(rows.index(insertion), row)
        result = oracle.reconcile_cluster_fault_gate(rows)
        self.assertNotEqual(result["verdict"], oracle.PASS, result)

    def test_f8_cited_journal_must_be_a_complete_run(self):
        rows = load(ROOT / C03)
        self.assertTrue(oracle._gate_case_witness("F8", 15, rows))
        for mutation in ("truncated", "shortened", "conclusion", "run", "seq"):
            with self.subTest(mutation=mutation):
                rows = load(ROOT / C03)
                if mutation == "truncated":
                    rows = rows[:-1]
                elif mutation == "shortened":
                    rows = rows[:-4]
                elif mutation == "conclusion":
                    rows[-1]["verdict"] = oracle.INVALID
                elif mutation == "run":
                    rows[3]["run"] = "another-run"
                else:
                    rows.pop(7)
                self.assertFalse(oracle._gate_case_witness("F8", 15, rows))

    def test_f8_corruption_refusal_and_majority_are_re_derived(self):
        def find(rows, event, **fields):
            return next(r for r in rows if r.get("event") == event
                        and all(r.get(k) == v for k, v in fields.items()))

        def set_refusal_exit(rows, value):
            for record in rows:
                if record.get("event") == "evidence" and type(record.get("exit_code")) is int:
                    record["exit_code"] = value

        def strip_refusal_text(rows):
            for record in rows:
                if record.get("event") == "evidence":
                    if isinstance(record.get("errors"), list):
                        record["errors"] = ["shard log damage"]
                    if "error_line" in record:
                        record["error_line"] = "{}"

        def summary(rows):
            return next(r for r in rows if isinstance(r.get("survivors"), dict))

        def strip_node(rows, node):
            rows[:] = [record for record in rows
                       if not (isinstance(record.get("live"), dict)
                               and record["live"].get("node") == node)]
            summary(rows)["survivors"].pop(str(node), None)

        def corrupt_node(rows, node):
            for record in rows:
                live = record.get("live")
                if isinstance(live, dict) and live.get("node") == node:
                    live["partition"]["chain"] = "0" * 64
            state = summary(rows)["survivors"].get(str(node))
            if isinstance(state, dict):
                state["partition"]["chain"] = "0" * 64

        mutations = {
            "offset_outside_record": lambda rows: find(
                rows, "corruption_injected").update(offset=900),
            "corruption_on_survivor": lambda rows: find(
                rows, "corruption_injected").update(node=1),
            "no_refusal_exit": lambda rows: set_refusal_exit(rows, 0),
            "no_checksum_text": strip_refusal_text,
            "mutated_survivor_chain": lambda rows: corrupt_node(rows, 3),
            "dropped_survivor_state": lambda rows: strip_node(rows, 3),
            "no_restart": lambda rows: rows.remove(
                find(rows, "process_restarted", node=2)),
        }
        for name, mutation in mutations.items():
            with self.subTest(mutation=name):
                rows = load(ROOT / C03)
                mutation(rows)
                self.assertFalse(oracle._gate_case_witness("F8", 15, rows), name)

    def test_every_cited_journal_must_be_a_complete_run(self):
        for case, path, source in (
            ("F4", C04, 12),
            ("F6", "c05-q2-consumer/consumer.jsonl", "consumer-crash-windows"),
            ("F9", "c02-safety-matrix/D2-pending-terminal-at-migration.jsonl",
             "D2-pending-terminal-at-migration"),
        ):
            with self.subTest(case=case):
                rows = load(ROOT / path)
                self.assertTrue(oracle._gate_case_witness(case, source, rows))
                self.assertFalse(oracle._gate_case_witness(case, source, rows[:-1]))
                self.assertFalse(oracle._gate_case_witness(case, source, rows[:-3]))

    def test_truncated_scenario15_citation_is_invalid(self):
        journal = load(LIVE)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "benchmarks/evidence"
            for relative in (C04, Path("c05-q2-consumer/consumer.jsonl"),
                             C03, Path("c02-safety-matrix/D2-pending-terminal-at-migration.jsonl"),
                             Path("c07-cluster-fault-gate/case-bound-run/native.json")):
                target = root / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes((ROOT / relative).read_bytes())
            truncated = root / C03
            truncated.write_bytes(b"".join(
                (ROOT / C03).read_bytes().splitlines(keepends=True)[:-1]))
            with patch.object(oracle, "REPOSITORY_ROOT", Path(tmp)), \
                    patch.object(oracle, "EVIDENCE_ROOT", root):
                result = oracle.reconcile_cluster_fault_gate(journal)
        self.assertEqual(result["verdict"], oracle.INVALID, result)
        self.assertIn("F8", " | ".join(result["reasons"]))

    def test_crash_windows(self):
        for case, number, lo, hi in (("F4", 12, 137, 164), ("F5", 14, 196, 256)):
            self.assertTrue(oracle._gate_case_witness(case, number, load(ROOT / C04)))
            for mutation in ("attempts", "restart", "kill", "identity", "offset"):
                with self.subTest(case=case, mutation=mutation):
                    rows = load(ROOT / C04)
                    window = [r for r in rows if lo < r["seq"] < hi]
                    barrier = next(r for r in window if r["event"].endswith("majority_barrier"))
                    msg = barrier["message_id"]
                    for r in window:
                        if mutation == "attempts" and r["event"] == "publication_attempt" and r["message_id"] == msg:
                            rows.remove(r)
                        elif mutation == "restart" and r["event"] == "broker_started" and r["seq"] > barrier["seq"]:
                            rows.remove(r)
                        elif mutation == "kill" and r["event"] == "broker_killed":
                            r["exit_code"] = 0
                        elif mutation == "identity" and r["event"] == "publication_unknown":
                            r["epoch"] += 1
                        elif mutation == "offset" and r["event"] == "publication_committed" and r["message_id"] == msg:
                            if case == "F5":
                                r["offset"] = 999
                            else:
                                r.pop("offset")
                    self.assertFalse(oracle._gate_case_witness(case, number, rows))

    def test_allowlisted_citation_errors(self):
        contents = (ROOT / C04).read_bytes()
        for name, data, reason in (("missing", None, "does not exist"), ("malformed", b"{bad", "malformed"),
                                   ("truncated", contents[:-8], "malformed"),
                                   ("incomplete", contents.splitlines(keepends=True)[0], "incomplete")):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp) / "benchmarks/evidence"
                path = root / C04
                path.parent.mkdir(parents=True)
                if data is not None:
                    path.write_bytes(data)
                with patch.object(oracle, "REPOSITORY_ROOT", Path(tmp)), patch.object(oracle, "EVIDENCE_ROOT", root):
                    result = oracle.reconcile_cluster_fault_gate(load(LIVE))
                self.assertEqual(result["verdict"], oracle.INVALID, result)
                self.assertTrue(any(str(C04) in s and reason in s for s in result["reasons"]), result)


class Provenance(unittest.TestCase):
    def test_authoritative_capture_matches_its_recorded_hashes(self):
        sums = {}
        for line in (AUTHORITATIVE / "SHA256SUMS").read_text().splitlines():
            digest, name = line.split(None, 1)
            sums[name.strip()] = digest
        staged = {path.name for path in AUTHORITATIVE.iterdir()
                  if path.is_file() and path.name != "SHA256SUMS"}
        self.assertEqual(set(sums), staged)
        for name, digest in sums.items():
            self.assertEqual(sha256(AUTHORITATIVE / name), digest, name)
        provenance = json.loads((AUTHORITATIVE / "provenance.json").read_text())
        self.assertRegex(provenance.get("repository_revision", ""), "^[0-9a-f]{40}$")
        self.assertIn("fault-gate.jsonl", provenance.get("files", {}))
        for name, digest in provenance["files"].items():
            self.assertEqual(sha256(AUTHORITATIVE / name), digest, name)
        harness = provenance.get("harness_sha256", {})
        self.assertEqual(set(harness), {"scripts/q1_oracle.py",
                                        "scripts/test_cluster_fault_gate.py"})
        for relative, digest in harness.items():
            self.assertEqual(sha256(oracle.REPOSITORY_ROOT / relative), digest, relative)
        for relative, digest in provenance.get("reused_sources", {}).items():
            path = (oracle.REPOSITORY_ROOT / relative).resolve()
            self.assertTrue(path.is_file(), relative)
            self.assertTrue(path.is_relative_to(ROOT))
            self.assertEqual(sha256(path), digest, relative)

    def test_authoritative_oracle_is_the_staged_journal_verdict(self):
        saved = json.loads((AUTHORITATIVE / "oracle.json").read_text())
        self.assertEqual(oracle.reconcile_cluster_fault_gate(load(LIVE)), saved)


if __name__ == "__main__":
    unittest.main(verbosity=2)
