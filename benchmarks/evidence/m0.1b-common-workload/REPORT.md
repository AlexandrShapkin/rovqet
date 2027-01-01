# M0.1b common workload and external oracle calibration

Status: **M0.1b calibration executed on the available single-host loopback rig (2027-01-01).** This is preparatory calibration evidence for a common deterministic workload and independent oracle. It is **not** H1 qualification, PERF-*/VAL-01 acceptance, a comparative broker result, or an ADR-001…005 decision. Frozen methodology/model/validation points in `capacity-model-v1.json` and architecture 17 were not modified, no held-out validation point was run, and historical evidence was not rewritten.

## Scope and method

The Rust `rovqet-testkit` crate adds the common-workload module (`crates/testkit/src/m0b.rs`) and a real control-receiver binary (`crates/testkit/src/bin/m0b-control.rs`). Two separate OS processes exchange framed workload messages over loopback TCP: the generator records `scheduled` (t0), `attempted` (t1), `sent` (t2), `outcome` with `ta`, and clock-sync events; the independent receiver reconstructs the deterministic plan from the seed/config, verifies wire payload identity/digest, and records `received` (tr) and `consumer_ack` (tc) events. Each process owns an append-only JSONL journal. A second, independent Python implementation (`benchmarks/m0_common_workload.py`) recomputes IDs, recipients, payload digests, counts, timing metrics, nearest-rank quantiles, HDR histograms and verdicts from raw journals only. The Rust verifier and Python oracle are compared event-for-event. Synthetic control vectors live only under `synthetic/`; real control-receiver runs live only under `real/` and are never pooled with them.

## Real control-receiver runs

| Scenario | Verdict | Data class | Scheduled | Attempted | Sent | Admitted | Unknown | Delivery events | Unique pairs | Duplicates | Corrupt | Missing pairs | Reasons |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `clean` | PASS | real | 100 | 100 | 100 | 100 | 0 | 1000 | 1000 | 0 | 0 | 0 | — |
| `replace_1000` | FAIL | real | 100 | 100 | 100 | 100 | 0 | 1000 | 999 | 1 | 0 | 1 | duplicate=1, fail:duplicate_receipt, fail:duplicate_receipts, fail:missing_delivery_for_accepted_publication, missing_admitted_pairs=1, missing_pairs=1 |
| `corrupt` | FAIL | real | 10 | 10 | 10 | 10 | 0 | 10 | 9 | 0 | 1 | 1 | consumer_ack_errors=1, corrupt=1, fail:consumer_ack_without_valid_receipt, fail:corrupt_receipt_digest, fail:corrupt_receipts, fail:missing_delivery_for_accepted_publication, missing_admitted_pairs=1, missing_pairs=1 |
| `foreign` | FAIL | real | 10 | 10 | 10 | 9 | 1 | 10 | 9 | 0 | 0 | 1 | consumer_ack_errors=1, fail:consumer_ack_without_valid_receipt, fail:received_unexpected_message_id, fail:unexpected_deliveries, missing_pairs=1, missing_unknown_pairs=1, unexpected=1, unknown:unknown_outcome_missing_delivery, unknown:unknown_outcomes_present, unknown_outcomes=1 |
| `drop_response` | INCONCLUSIVE | real | 10 | 10 | 10 | 9 | 1 | 10 | 10 | 0 | 0 | 0 | unknown:unknown_outcomes_present, unknown_outcomes=1 |
| `late_delivery` | FAIL | real | 10 | 10 | 10 | 10 | 0 | 10 | 10 | 0 | 0 | 0 | fail:late_delivery, late_delivery=1 |

Exact 1000 replacement result: in both the real control-receiver run `replace_1000` and the deterministic synthetic vector `replacement_1000`, 100 publications × 10 recipients produce 1,000 delivery events, **999 unique pairs, 1 duplicate and 1 missing expected pair**. The oracle rejects the batch instead of accepting a publisher-side success count.

## Synthetic control vectors (never mixed with real runs)

All vectors below are deterministic, timestamped control inputs with `data_class: synthetic`; they are isolated under `synthetic/raw/` and demonstrate oracle sensitivity, not broker or host performance.

| Vector | Expected | Verdict | Key result |
|---|---|---|---|
| `control_clean_100x10` | PASS (delivery_events=1000, unique_delivered=1000, missing_pairs=0, duplicates=0, corrupt=0) | PASS | events=1000; unique=1000; missing=0; dup=0; corrupt=0; unexpected=0; unknown=0; reasons=— |
| `timing_exact_1_to_1000us` | PASS (p99_tr_minus_t2_ns=990000, p99_tr_minus_t0_ns=990000) | PASS | events=1000; unique=1000; missing=0; dup=0; corrupt=0; unexpected=0; unknown=0; raw p99 tr-t2=990000 ns; HDR p99=989951 ns [989696, 990207]; reasons=— |
| `timing_plus_5ms_tr` | PASS (p99_tr_minus_t2_ns=5990000) | PASS | events=1000; unique=1000; missing=0; dup=0; corrupt=0; unexpected=0; unknown=0; raw p99=5990000 ns; reasons=— |
| `timing_shift_t0_only` | PASS (p99_tr_minus_t2_ns=990000, p99_tr_minus_t0_ns=5990000, p99_t1_minus_t0_ns=5000000) | PASS | events=1000; unique=1000; missing=0; dup=0; corrupt=0; unexpected=0; unknown=0; p99 tr-t2=990000 ns, tr-t0=5990000 ns; reasons=— |
| `timing_t2_sender_delay` | PASS (p99_tr_minus_t2_ns=990000, p99_tr_minus_t0_ns=5990000, p99_ta_minus_t2_ns=30) | PASS | events=1000; unique=1000; missing=0; dup=0; corrupt=0; unexpected=0; unknown=0; p99 tr-t2=990000 ns, tr-t0=5990000 ns, ta-t2=30 ns; reasons=— |
| `replacement_1000` | FAIL (delivery_events=1000, unique_delivered=999, duplicates=1, missing_pairs=1, missing_admitted_pairs=1) | FAIL | events=1000; unique=999; missing=1; dup=1; corrupt=0; unexpected=0; unknown=0; reasons=duplicate=1, fail:duplicate_receipt, fail:duplicate_receipts, fail:missing_delivery_for_accepted_publication, missing_admitted_pairs=1, missing_pairs=1 |
| `corrupt_digest` | FAIL (corrupt=1, missing_pairs=1) | FAIL | events=10; unique=9; missing=1; dup=0; corrupt=1; unexpected=0; unknown=0; reasons=consumer_ack_errors=1, corrupt=1, fail:consumer_ack_without_valid_receipt, fail:corrupt_receipt_digest, fail:corrupt_receipts, fail:missing_delivery_for_accepted_publication, missing_admitted_pairs=1, missing_pairs=1 |
| `missing_receipt` | FAIL (missing_pairs=1) | FAIL | events=9; unique=9; missing=1; dup=0; corrupt=0; unexpected=0; unknown=0; reasons=fail:missing_delivery_for_accepted_publication, missing_admitted_pairs=1, missing_pairs=1 |
| `duplicate_receipt` | FAIL (duplicates=1, unique_delivered=10) | FAIL | events=11; unique=10; missing=0; dup=1; corrupt=0; unexpected=0; unknown=0; reasons=duplicate=1, fail:duplicate_receipt, fail:duplicate_receipts |
| `foreign_recipient` | FAIL (unexpected=1) | FAIL | events=20; unique=19; missing=1; dup=0; corrupt=0; unexpected=1; unknown=0; reasons=fail:missing_delivery_for_accepted_publication, fail:received_unexpected_recipient, fail:unexpected_deliveries, missing_admitted_pairs=1, missing_pairs=1, unexpected=1 |
| `foreign_id` | FAIL (unexpected=1, missing_pairs=1) | FAIL | events=10; unique=9; missing=1; dup=0; corrupt=0; unexpected=1; unknown=0; reasons=fail:missing_delivery_for_accepted_publication, fail:received_unexpected_message_id, fail:unexpected_deliveries, missing_admitted_pairs=1, missing_pairs=1, unexpected=1 |
| `late_delivery` | FAIL (late_delivery=1) | FAIL | events=10; unique=10; missing=0; dup=0; corrupt=0; unexpected=0; unknown=0; reasons=fail:late_delivery, late_delivery=1 |
| `delivery_before_send` | FAIL (timing_violations=1) | FAIL | events=10; unique=10; missing=0; dup=0; corrupt=0; unexpected=0; unknown=0; reasons=fail:delivery_before_send, timing_violations=1 |
| `outcome_before_send` | FAIL (timing_violations=1) | FAIL | events=10; unique=10; missing=0; dup=0; corrupt=0; unexpected=0; unknown=0; reasons=fail:outcome_before_sent, timing_violations=1 |
| `attempt_before_schedule` | FAIL (timing_violations=1) | FAIL | events=10; unique=10; missing=0; dup=0; corrupt=0; unexpected=0; unknown=0; reasons=fail:attempt_before_scheduled_time, timing_violations=1 |
| `consumer_ack_before_receipt` | FAIL (timing_violations=1) | FAIL | events=10; unique=10; missing=0; dup=0; corrupt=0; unexpected=0; unknown=0; reasons=fail:consumer_ack_before_receipt, timing_violations=1 |
| `unknown_lost_response` | INCONCLUSIVE (unknown=1, admitted=9, missing_pairs=0) | INCONCLUSIVE | events=10; unique=10; missing=0; dup=0; corrupt=0; unexpected=0; unknown=1; reasons=unknown:unknown_outcomes_present, unknown_outcomes=1 |
| `retry_same_id` | PASS (attempts=2, sent_attempts=2, rejected=1, admitted=1, unique_delivered=1, scheduled=1) | PASS | events=1; unique=1; missing=0; dup=0; corrupt=0; unexpected=0; unknown=0; reasons=— |
| `no_consumer_ack_metric_na` | PASS (consumer_acks=0, tc_metric_count=0) | PASS | events=1; unique=1; missing=0; dup=0; corrupt=0; unexpected=0; unknown=0; tc metric status=N/A count=0 p99=None; reasons=— |
| `committed_outcomes` | PASS (admitted=0, committed_local=1, committed_quorum=1, unique_delivered=2) | PASS | events=2; unique=2; missing=0; dup=0; corrupt=0; unexpected=0; unknown=0; reasons=— |
| `hdr_boundaries` | PASS | PASS | events=5; unique=5; missing=0; dup=0; corrupt=0; unexpected=0; unknown=0; reasons=— |
| `hdr_overflow_raw_preserved` | PASS (raw_max=20000000000, hdr_overflow=1) | PASS | events=1; unique=1; missing=0; dup=0; corrupt=0; unexpected=0; unknown=0; raw max=20000000000 ns, HDR overflow=1; reasons=— |
| `clock_interval_ambiguous` | INCONCLUSIVE (timing_ambiguous=1) | INCONCLUSIVE | events=1; unique=1; missing=0; dup=0; corrupt=0; unexpected=0; unknown=0; reasons=timing_ambiguous=1, unknown:delivery_timestamp_within_clock_error |
| `missing_run_end_invalid` | INVALID | INVALID | events=0; unique=0; missing=0; dup=0; corrupt=0; unexpected=0; unknown=0; reasons=receiver: missing run_end |

Raw vs histogram details: raw quantiles are exact sorted nearest-rank values with rank `ceil(p·n)` (for 1,000 values 1…1,000 µs, p99 is 990 µs; adding 5 ms to all `tr` gives 5,990 µs; shifting only `t0` back 5 ms changes only t0-dependent metrics). The HDR-style histogram reports its precision bound (`max_relative_error_bound`) and explicit lower/upper bucket bounds; values outside configured min/max increment `overflow_count`/`underflow_count` and are never silently clamped. The `hdr_overflow_raw_preserved` vector keeps the exact raw maximum while the histogram reports overflow.

## Independent raw recomputation

Every real scenario and every synthetic vector was reconciled twice from raw events: once by the Rust verifier (`m0b-control verify`) and once by the independent Python module (`m0_common_workload.py reconcile`). Counts, verdicts, reasons, metrics, clock summaries and plan digests matched exactly in all runs; see `verdicts.json` `python_rust_recompute` fields and the per-scenario `rust_recompute.json` / `python_recompute.json` files.

## Accessible rig, telemetry, headroom and attribution limits

- Host/kernel: `Linux-7.3.11-zen1-2-zen-x86_64-with-glibc2.44`, kernel `7.3.11-zen1-2-zen`, logical CPUs `8`, CPU model `AMD Ryzen 5 PRO 2500U w/ Radeon Vega Mobile Gfx`, affinity `[0, 1, 2, 3, 4, 5, 6, 7]`, governor `schedutil`.
- Clocks: `tsc hpet acpi_pm` available, current `tsc`; each real run records before/after monotonic clock-sync intervals. Clean scenario offset 15166051 ns, intersected error bound 31829 ns, drift 231602 ns across 10 syncs; timing intervals crossing that error bound are reported UNKNOWN, not clamped.
- Clean scenario generator CPU mean 10.872052790339529% of one core (peak 19.750735448260517%), receiver mean 6.288861548272937% of one core; generator within 60% of one core: True.
- Clean scenario schedule: max lateness 246 ns against bound 5000000 ns; schedule valid: True.
- Clean scenario NIC/telemetry: loopback rx delta 74640 B, tx delta 74640 B; application frame bytes 26100 B; physical NIC utilization is `UNKNOWN` because loopback has no link-speed denominator. Sampler valid: True.
- Explicit limitations: single-host loopback; no dedicated second generator machine and no H1 lab; no exclusive CPU pinning/cgroups; host background activity not excluded; loopback has no physical NIC link speed; physical NIC utilization is UNKNOWN; network-namespace /proc/net/dev counters cannot attribute bytes exclusively to this workload; kernel socket memory is a namespace aggregate, not broker-exclusive per-connection evidence.
- The accessible rig is a single-host loopback environment. It demonstrates the real network receiver path, independent journals and measurement calibration, but does not claim separate-generator H1 headroom, physical NIC saturation, or production SLOs.

## Reproduce and verify

```sh
python3 scripts/check_docs.py
python3 scripts/check_requirements_matrix.py
cargo fmt --all -- --check
cargo check --workspace --locked
cargo test -p rovqet-testkit --lib --locked
python3 -m unittest benchmarks.test_m0_common_workload -v
python3 benchmarks/m0_common_workload.py verify --evidence-dir benchmarks/evidence/m0.1b-common-workload
```

The evidence-generation command was recorded in `manifest.json` and `commands.json`; archives are checksummed in `checksums.sha256`. Re-running the runner writes a fresh archive and never rewrites historical evidence.

## Manifest and verdict summary

- Source commit before evidence run: `73b133b8706d81f8a0eaa96070323f8f4e03bda5` (tracked clean: True).
- Binary `target/debug/m0b-control` SHA-256: `6be5ec97cf121f477dcc1c41114279a03fb6ebc6d32c55adcae401454cf07d18`.
- Overall machine-readable status: **PASS**; real scenarios: 6, synthetic vectors: 24.

