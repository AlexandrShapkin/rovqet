"""Focused deterministic tests for the independent M0.1b common-workload oracle."""
from __future__ import annotations

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location(
    "m0_common_workload", Path(__file__).with_name("m0_common_workload.py")
)
m0 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(m0)

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / "benchmarks/evidence/m0.1b-common-workload"


class PayloadAndPlanTests(unittest.TestCase):
    def test_payload_identity_and_fixed_fixture(self):
        data = m0.payload(42, 7, 3, 256)
        self.assertEqual(data[:20], b"RQT1" + (7).to_bytes(8, "big") + (3).to_bytes(8, "big"))
        self.assertEqual(data[20:28], bytes([0xAE, 0xE9, 0x59, 0xB5, 0x5D, 0x88, 0x39, 0x27]))
        self.assertEqual(m0.payload_identity(data), (7, 3))
        self.assertEqual(
            m0.digest(m0.payload(42, 0, 0, 256)),
            "e52fa6ec8f73adcf53e4bf8c9bd9dee8d5846ec49736325d0dc194b5b63a6c0d",
        )
        with self.assertRaises(ValueError):
            m0.payload_identity(b"bad payload")

    def test_deterministic_plan_ids_recipients_digests_and_digest(self):
        config = m0.default_config(3, 2, rate=100)
        first = m0.build_plan(config)
        second = m0.build_plan(config)
        self.assertEqual(first, second)
        self.assertEqual([m["id"] for m in first["messages"]], [0, 1, 2])
        self.assertEqual(first["messages"][0]["recipients"], [0, 1])
        self.assertEqual(first["messages"][1]["t0_ns"], config["first_t0_ns"] + config["interval_ns"])
        self.assertEqual(first["messages"][0]["digest"], m0.digest(m0.payload(42, 0, 0, 256)))
        changed = dict(config)
        changed["seed"] = 43
        self.assertNotEqual(m0.build_plan(changed)["plan_digest"], first["plan_digest"])

    def test_config_validation_rejects_unsafe_or_inconsistent_bounds(self):
        for mutate in (
            lambda c: c.update(messages=0),
            lambda c: c.update(recipients=0),
            lambda c: c.update(payload_bytes=19),
            lambda c: c.update(rate=0),
            lambda c: c.update(interval_ns=0),
            lambda c: c.update(max_delivery_latency_ns=0),
            lambda c: c.update(publishers=0),
        ):
            config = m0.default_config(2, 1, rate=100)
            mutate(config)
            with self.assertRaises(ValueError):
                m0.build_plan(config)


class QuantileAndHistogramTests(unittest.TestCase):
    def test_raw_nearest_rank_exact_vectors(self):
        values = list(range(1, 1001))
        self.assertEqual(m0.nearest_rank(values, 50, 100), 500)
        self.assertEqual(m0.nearest_rank(values, 95, 100), 950)
        self.assertEqual(m0.nearest_rank(values, 99, 100), 990)
        self.assertEqual(m0.nearest_rank(values, 999, 1000), 999)
        self.assertEqual(m0.nearest_rank(values, 1000, 1000), 1000)
        self.assertIsNone(m0.nearest_rank([], 99, 100))
        self.assertIsNone(m0.nearest_rank(values, 0, 100))
        shifted = [v * 1000 + 5_000_000 for v in values]
        self.assertEqual(m0.nearest_rank(shifted, 99, 100), 5_990_000)

    def test_hdr_precision_bounds_boundaries_and_overflow(self):
        histogram = m0.HdrHistogram(3, 1, 10_000_000)
        self.assertLessEqual(histogram.max_relative_error_bound(), 1 / 1024)
        for value in [0, 1, 2, 1023, 2047, 2048, 2049, 4095, 4096, 100_000, 999_999]:
            index = histogram.index_for(value)
            _, low, high = histogram.representative(index)
            self.assertLessEqual(low, value)
            self.assertGreaterEqual(high, value)
        for value in range(1, 1001):
            histogram.record(value)
        quantile = histogram.quantile_info(99, 100)
        self.assertEqual(quantile["value_ns"], 990)
        self.assertEqual((quantile["lower_ns"], quantile["upper_ns"]), (990, 990))
        full = m0.summarize_metric(list(range(1, 1001)))
        self.assertEqual(full["p99_ns"], 990)
        self.assertEqual(full["hdr"]["p99"]["value_ns"], 990)
        self.assertEqual(full["hdr"]["overflow_count"], 0)
        histogram.record(10_000_001)
        self.assertEqual(histogram.overflow_count, 1)
        maximum = histogram.quantile_info(1000, 1000)
        self.assertTrue(maximum["overflow"])
        self.assertIsNone(maximum["value_ns"])
        underflow = m0.HdrHistogram(2, 64, 1000)
        underflow.record(32)
        self.assertEqual(underflow.underflow_count, 1)
        self.assertTrue(underflow.quantile_info(100, 100)["underflow"])
        summary = m0.summarize_metric([20_000_000_000])
        self.assertEqual(summary["max_ns"], 20_000_000_000)
        self.assertEqual(summary["hdr"]["overflow_count"], 1)
        self.assertTrue(summary["hdr"]["max"]["overflow"])
        for args in ((0, 1, 10), (3, 3, 10), (3, 1, 0)):
            with self.assertRaises(m0.HdrConfigError):
                m0.HdrHistogram(*args)

    def test_empty_metric_is_na_not_zero(self):
        summary = m0.summarize_metric([])
        self.assertEqual(summary["status"], "N/A")
        self.assertEqual(summary["count"], 0)
        for key in ("p50_ns", "p95_ns", "p99_ns", "p999_ns", "max_ns", "min_ns"):
            self.assertIsNone(summary[key])
        self.assertIsNone(summary["hdr"]["p99"])


class SyntheticVectorTests(unittest.TestCase):
    def test_all_positive_and_negative_vectors_match_expected(self):
        vectors = m0.build_synthetic_vectors()
        self.assertGreaterEqual(len(vectors), 20)
        for name, vector in vectors.items():
            verdict = m0.reconcile(vector["main"], vector["observed"])
            problems = m0.check_vector(name, vector["expected"], verdict)
            self.assertEqual(problems, [], name)
            self.assertEqual(verdict["data_class"], "synthetic", name)

    def test_exact_1000_replacement_result(self):
        verdict = m0.reconcile(*self._vector("replacement_1000"))
        counts = verdict["counts"]
        self.assertEqual(verdict["verdict"], "FAIL")
        self.assertEqual(counts["delivery_events"], 1000)
        self.assertEqual(counts["unique_delivered"], 999)
        self.assertEqual(counts["duplicates"], 1)
        self.assertEqual(counts["missing_pairs"], 1)
        self.assertIn("duplicate=1", verdict["reasons"])
        self.assertIn("missing_pairs=1", verdict["reasons"])

    def _vector(self, name):
        vector = m0.build_synthetic_vectors()[name]
        return vector["main"], vector["observed"]

    def test_timing_vectors_are_independent_per_metric(self):
        base = m0.reconcile(*self._vector("timing_exact_1_to_1000us"))
        plus = m0.reconcile(*self._vector("timing_plus_5ms_tr"))
        t0_shift = m0.reconcile(*self._vector("timing_shift_t0_only"))
        t2_delay = m0.reconcile(*self._vector("timing_t2_sender_delay"))
        self.assertEqual(base["metrics"]["tr_minus_t2_ns"]["p99_ns"], 990_000)
        self.assertEqual(base["metrics"]["tr_minus_t0_ns"]["p99_ns"], 990_000)
        self.assertEqual(plus["metrics"]["tr_minus_t2_ns"]["p99_ns"], 5_990_000)
        # Shifting only t0 back 5 ms changes t0-dependent metrics and not E2E.
        self.assertEqual(t0_shift["metrics"]["tr_minus_t2_ns"]["p99_ns"], 990_000)
        self.assertEqual(t0_shift["metrics"]["tr_minus_t0_ns"]["p99_ns"], 5_990_000)
        self.assertEqual(
            t0_shift["metrics"]["t1_minus_t0_ns"]["p99_ns"],
            base["metrics"]["t1_minus_t0_ns"]["p99_ns"] + 5_000_000,
        )
        self.assertEqual(t0_shift["metrics"]["ta_minus_t2_ns"]["p99_ns"],
                         base["metrics"]["ta_minus_t2_ns"]["p99_ns"])
        # Delaying the sender before t2 keeps E2E and PUB_ACK unchanged but shifts full latency.
        self.assertEqual(t2_delay["metrics"]["tr_minus_t2_ns"]["p99_ns"], 990_000)
        self.assertEqual(t2_delay["metrics"]["tr_minus_t0_ns"]["p99_ns"], 5_990_000)
        self.assertEqual(t2_delay["metrics"]["ta_minus_t2_ns"]["p99_ns"],
                         base["metrics"]["ta_minus_t2_ns"]["p99_ns"])

    def test_unknown_is_honest_and_never_zero_or_admitted(self):
        verdict = m0.reconcile(*self._vector("unknown_lost_response"))
        self.assertEqual(verdict["verdict"], "INCONCLUSIVE")
        self.assertEqual(verdict["counts"]["unknown"], 1)
        self.assertEqual(verdict["counts"]["admitted"], 9)
        self.assertEqual(verdict["counts"]["unknown"], verdict["reasons"].count("unknown_outcomes=1") or 1)
        self.assertIn("unknown_outcomes=1", verdict["reasons"])

    def test_retry_same_id_does_not_double_useful_work(self):
        verdict = m0.reconcile(*self._vector("retry_same_id"))
        counts = verdict["counts"]
        self.assertEqual(verdict["verdict"], "PASS")
        self.assertEqual(counts["scheduled"], 1)
        self.assertEqual(counts["attempts"], 2)
        self.assertEqual(counts["sent_attempts"], 2)
        self.assertEqual(counts["unique_delivered"], 1)
        self.assertEqual(counts["expected_pairs"], 1)
        self.assertEqual(counts["duplicates"], 0)


class JournalAndClockTests(unittest.TestCase):
    def test_load_rejects_malformed_truncated_oversized_and_schema_broken(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            cases = {
                "empty": b"",
                "no-newline": json.dumps({"event": "run_end"}).encode(),
                "bad-json": b"not-json\n",
                "oversized": b"x" * (m0.MAX_JSONL_LINE + 1) + b"\n",
                "unknown-event": b'{"event":"bogus"}\n',
                "missing-field": b'{"event":"run_end"}\n',
            }
            for name, content in cases.items():
                path = directory / f"{name}.jsonl"
                path.write_bytes(content)
                with self.assertRaises(ValueError, msg=name):
                    m0.load_events(path)

    def test_truncated_or_missing_run_end_reports_invalid(self):
        vector = m0.build_synthetic_vectors()["missing_run_end_invalid"]
        verdict = m0.reconcile(vector["main"], vector["observed"])
        self.assertEqual(verdict["verdict"], "INVALID")
        self.assertIn("missing run_end", " ".join(verdict["reasons"]))
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            gen = directory / "gen.jsonl"
            recv = directory / "recv.jsonl"
            m0.write_jsonl(gen, vector["main"])
            m0.write_jsonl(recv, vector["observed"])
            result = m0.reconcile_files(gen, recv)
            self.assertEqual(result["verdict"], "INVALID")

    def test_real_journal_requires_clock_sync_and_clock_interval_is_bounded(self):
        config = m0.default_config(1, 1, rate=100)
        main, observed = m0.make_events(config, data_class="real")
        verdict = m0.reconcile(main, observed)
        self.assertEqual(verdict["verdict"], "INVALID")
        self.assertIn("clock_sync", " ".join(verdict["reasons"]))
        sync = {"event": "clock_sync", "phase": "before", "t_g_send_ns": 0,
                "t_g_recv_ns": 1000, "t_r_recv_ns": 500, "t_r_send_ns": 500,
                "rtt_ns": 1000, "offset_ns": 0, "max_error_ns": 500}
        bad = dict(sync)
        bad["offset_ns"] = 1
        main_bad, observed_bad = m0.make_events(config, data_class="real", clock_syncs=[bad])
        self.assertEqual(m0.reconcile(main_bad, observed_bad)["verdict"], "INVALID")
        main_ok, observed_ok = m0.make_events(config, data_class="real", clock_syncs=[sync])
        # Synthetic timing with a real data_class is still rejected if timing violates
        # the clock interval; make delivery 100 ns before send within +/-500 ns error.
        t2 = next(e["t2_ns"] for e in main_ok if e["event"] == "sent")
        for event in observed_ok:
            if event["event"] == "received":
                event["tr_local_ns"] = t2 - 100
            if event["event"] == "consumer_ack":
                event["tc_local_ns"] = t2 + 10
        verdict = m0.reconcile(main_ok, observed_ok)
        self.assertEqual(verdict["verdict"], "INCONCLUSIVE")
        self.assertEqual(verdict["counts"]["timing_ambiguous"], 1)
        self.assertIn("unknown:delivery_timestamp_within_clock_error", verdict["reasons"])
        later = dict(sync)
        later.update({"phase": "after", "t_g_send_ns": 10000, "t_g_recv_ns": 11000,
                      "t_r_recv_ns": 10500, "t_r_send_ns": 10500})
        main_two, observed_two = m0.make_events(config, data_class="real",
                                                clock_syncs=[sync, later])
        self.assertEqual(m0.reconcile(main_two, observed_two)["clock"]["syncs"], 2)
        disjoint = dict(sync)
        disjoint.update({"phase": "after", "t_g_send_ns": 10000, "t_g_recv_ns": 11000,
                         "t_r_recv_ns": 15000, "t_r_send_ns": 15000,
                         "offset_ns": 4000, "max_error_ns": 500})
        valid_disjoint = dict(disjoint)
        # offset=(5000 + (15000-11000))/2=4500, not 4000; construct exact disjoint sample.
        valid_disjoint.update({"t_r_recv_ns": 14000, "t_r_send_ns": 14000,
                               "offset_ns": 3500, "max_error_ns": 500})
        main_bad2, observed_bad2 = m0.make_events(config, data_class="real",
                                                  clock_syncs=[sync, valid_disjoint])
        self.assertEqual(m0.reconcile(main_bad2, observed_bad2)["verdict"], "INVALID")

    def test_data_class_mismatch_and_generator_only_events_are_invalid(self):
        config = m0.default_config(1, 1, rate=100)
        main, observed = m0.make_events(config, data_class="synthetic")
        observed[0] = dict(observed[0])
        observed[0]["data_class"] = "real"
        self.assertEqual(m0.reconcile(main, observed)["verdict"], "INVALID")
        main, observed = m0.make_events(config, data_class="synthetic")
        observed.insert(1, {"event": "scheduled", "id": 0, "publisher": 0,
                            "recipients": [0], "digest": "0" * 64,
                            "payload_bytes": 256, "t0_ns": 0})
        self.assertEqual(m0.reconcile(main, observed)["verdict"], "INVALID")


class EvidenceTests(unittest.TestCase):
    def test_committed_evidence_archive_if_present(self):
        if not EVIDENCE.is_dir():
            self.skipTest("M0.1b evidence archive not generated yet")
        ok, problems = m0.verify_evidence(EVIDENCE)
        self.assertTrue(ok, problems)
        summary = json.loads((EVIDENCE / "verdicts.json").read_text(encoding="utf-8"))
        self.assertEqual(summary["schema"], "m0.1b-verdicts-v1")
        self.assertEqual(summary["status"], "PASS")
        self.assertTrue(all(value for value in summary["checks"].values()))
        self.assertEqual(summary["data_class_separation"]["real_dir"], "real")
        self.assertEqual(summary["data_class_separation"]["synthetic_dir"], "synthetic")
        self.assertEqual(summary["real"]["clean"]["verdict"], "PASS")
        self.assertEqual(summary["real"]["clean"]["counts"]["unique_delivered"], 1000)
        self.assertEqual(summary["real"]["replace_1000"]["counts"]["unique_delivered"], 999)
        self.assertEqual(summary["real"]["replace_1000"]["counts"]["duplicates"], 1)
        self.assertEqual(summary["real"]["replace_1000"]["counts"]["missing_pairs"], 1)
        self.assertEqual(summary["real"]["replace_1000"]["counts"]["delivery_events"], 1000)
        for name, record in summary["real"].items():
            self.assertEqual(record["data_class"], "real", name)
            self.assertTrue(record["python_rust_recompute"]["matches"], name)
        for name, record in summary["synthetic"].items():
            self.assertEqual(record["data_class"], "synthetic", name)
            self.assertTrue(record["python_rust_recompute"]["matches"], name)

    def test_verifier_rejects_missing_archive(self):
        ok, problems = m0.verify_evidence(Path("/nonexistent/m0.1b-evidence"))
        self.assertFalse(ok)
        self.assertTrue(problems)

    def test_runner_expected_checks_and_headroom_unknown_nic(self):
        spec = importlib.util.spec_from_file_location(
            "run_m0_common_workload", Path(__file__).with_name("run_m0_common_workload.py")
        )
        runner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(runner)
        scenario = runner.REAL_SCENARIOS[1]
        good = {"verdict": "FAIL", "counts": {"delivery_events": 1000,
                                             "unique_delivered": 999, "duplicates": 1,
                                             "missing_pairs": 1,
                                             "missing_admitted_pairs": 1}}
        self.assertEqual(runner.check_real_expected(scenario, good), [])
        bad = {"verdict": "PASS", "counts": {"delivery_events": 1000,
                                            "unique_delivered": 1000, "duplicates": 0,
                                            "missing_pairs": 0,
                                            "missing_admitted_pairs": 0}}
        self.assertTrue(runner.check_real_expected(scenario, bad))
        headroom = runner.headroom_summary(
            {"logical_cpus": 4, "nics": {"lo": {"speed": "UNAVAILABLE"}}},
            {"generator": {"cpu_percent_mean": 10, "cpu_percent_peak_interval": 20},
             "receiver": {"cpu_percent_mean": 5},
             "sampler_timing": {"valid": True},
             "network": {"rx_bytes_delta": 1000, "tx_bytes_delta": 1000}},
            {"clock": {}, "max_observed_lateness_ns": 0,
             "counts": {"schedule_late": 0, "timing_violations": 0}},
            {"payload_bytes": 256, "max_generator_lateness_ns": 5_000_000},
            10,
        )
        self.assertTrue(headroom["cpu"]["generator_within_60pct_one_core"])
        self.assertEqual(headroom["nic"]["nic_headroom_status"], "UNKNOWN")
        self.assertFalse(headroom["attribution"]["attributable"])


if __name__ == "__main__":
    unittest.main()
