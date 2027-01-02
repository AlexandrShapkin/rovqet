# ADR-003 — Scheduler (M0.1f, provisional exploratory record)

**Status:** PROVISIONAL / EXPLORATORY — M0.1f isolated single-host testkit spike; not a
production scheduler switch and not a claim of H1, PERF-P1 final, VAL-01/TEST-016 or
production acceptance.
**Date:** 2027-01-02. **Owner:** M0.1f placement/grouping/scheduler trials.

## Candidates and pinned inputs

- **Baseline candidate (retained provisionally):** existing bounded weighted round-robin
  in `crates/scheduler`, fixed 15-slot pattern `8 CONTROL : 4 INTERACTIVE : 2 TELEMETRY :
  1 BULK`, bounded capacity 128 and CONTROL reserve 16, identical admission check.
- **Tested alternatives (testkit-only, not selected):**
  - `drr_aged`: bounded per-class weighted deficit-credit (smooth DRR-style) scheduler with
    the same weights/reserve and max-wait tick aging (`max_wait_ticks = 64`).
  - `fair_queue`: bounded per-class weighted virtual-finish fair queue with the same
    weights/reserve/aging.
  - `edf_aged`: bounded class-weighted earliest-deadline-first across class heads
    (class relative tick deadlines 16/64/256/1024) with the same reserve/aging.
- **Isolation:** testkit-only `crates/testkit/src/m0f/scheduler.rs` plus `m0f-trial`
  binary (`target/release/m0f-trial` SHA-256
  `65a8f587fa7478c42b8744f227941eac8e74bb6ffce7bf796985ed48cca4211a`); no broker wire,
  listener, admission or production scheduler behavior changed. `rovqet-scheduler` is used
  unchanged as the baseline candidate and admission reference.
- **Frozen campaign inputs:** `benchmarks/m0f-profiles.json` (SHA-256
  `89ac16c7eb5989a9a5ad80702990bb4a74e373f32ec4445f96046b7f6b68f55b`), pre-freeze
  scheduler capacity calibration `benchmarks/m0f-calibration.json` (SHA-256
  `1ac982f5334552905877dcbfc0b9aed9d6000967286a8accc1f7fc6311f81a41`; median of five fresh
  1s calibration processes: 18406/19709/19817/20004/20691 served/s; frozen
  `measured_capacity_per_sec = 19817`, `service_spin_iters = 12000`), and
  `benchmarks/m0f-passport.json` attempt 5 / campaign_version 5
  (`FROZEN_BEFORE_COMPARATIVE_MEASUREMENTS`). Frozen method:
  `docs/architecture/17-m0-evaluation-methodology.md` ADR-003 rule; its hash is pinned in
  the passport and it was not edited. Frozen thresholds, holdouts and prior evidence were
  untouched.
- **Attempt provenance:** attempts 1–4 are preserved separately in
  `benchmarks/evidence/m0.1f-m0c-attempt1` through `...-attempt4` and are never pooled.
  Attempt 1 had an oracle reporting defect (rejected depth equality instead of `>=`
  admission limit when CONTROL reserve is occupied); attempt 2 wall-clock waits were
  dominated by host-preemption outliers; attempt 3 deterministic constant-gap arrivals
  produced uninformative zero queueing at 30–80%; attempt 4 measured 290/290 PASS with the
  seeded-gap/service-time model and explicit overload CONTROL checks. Attempt 5 (canonical)
  fixes only report rendering/labels and copies attempt 4 raw measurements, summaries and
  decisions unchanged.
- **Raw evidence:** `benchmarks/evidence/m0.1f-m0c/` — 140 scheduler runs (7 load profiles
  × 4 candidates × 5 paired blocks, seeds 42–46), fresh process per run, raw JSONL
  enqueue/dequeue/rejection events, real dispatch-overhead microbenchmark samples,
  process CPU/RSS/IO snapshots, frozen inputs, commands, semantic delta, NOT_RUN table and
  sealed manifest/checksums; independent Python oracle `benchmarks/m0f_oracle.py`.

## Workload, measurement model and semantic delta

Mixed trace with exact 5% CONTROL, 15% INTERACTIVE, 30% TELEMETRY, 50% BULK class mix at
30/50/70/80/90/100/110% of the pre-freeze measured calibration capacity, 80 ms offered
window plus drain, capacity 128, CONTROL reserve 16, bounded admission identical for all
candidates. Queue-wait disposition uses a seeded deterministic arrival-gap trace and
deterministic service time `1e9 / measured_capacity_per_sec` (about 50.46 µs per item);
this removes host preemption from queue-wait comparison while a separate microbenchmark
measures real scheduler push/pop dispatch overhead in nanoseconds per operation with
monotonic clocks. Semantic-delta classification for this axis is `LIMITED`: the service
quantum is synthetic and not broker wire traffic; admission/CONTROL reserve is `EQUIVALENT`
across candidates; all raw per-block values are retained; percentile values are nearest-rank
per run and never averaged.

## Measured effects (attempt 5 raw from attempt 4; five-block ranges)

| Candidate | Qualification | CONTROL service latency p99 at 30% | at 80% | at 100% | at 110% | BULK wait p99 at 80% | Dispatch overhead at 80% mean ns/op |
|---|---|---|---|---|---|---|---|
| `wrr_existing` | PASS 35/35 | 50.46 µs (all blocks) | 81.9–97.0 µs | 98.8–100.9 µs | 98.6–100.6 µs | 37.7–87.0 µs | 51.6–82.2 |
| `drr_aged` | PASS 35/35 | 50.46 µs | 81.9–97.0 µs | 98.8–100.9 µs | **5.70–5.70 ms** | 37.7–61.3 µs | 37.7–52.2 |
| `fair_queue` | PASS 35/35 | 50.46 µs | 81.9–97.0 µs | 98.8–100.9 µs | **5.70–5.70 ms** | 37.7–87.0 µs | 44.7–54.6 |
| `edf_aged` | PASS 35/35 | 50.46 µs | 81.9–97.0 µs | 98.8–100.9 µs | **5.70–5.70 ms** | 37.7–87.0 µs | 37.0–64.1 |

- All candidates qualified every run: every admitted item served, BULK admitted == served,
  rejected events only at `depth >= limit` with exact limit/bounded capacity, no queue
  overflow, independent oracle reproduced every event/schedule/class/timing/overhead
  calculation.
- All four candidates pass the exploratory PERF-P1 gate (80% CONTROL service latency
  ≤2× same candidate 30% latency). The model service quantum itself is ~50.46 µs, so
  p99 service latency at 30% is one quantum and at 80% is ≤1.92× that quantum.
- At 110% offered load all candidates make identical bounded rejections (42–71 per run),
  but the three alternatives show a reproducible CONTROL regression (~5.70 ms vs
  ~0.10 ms) and BULK wait ~5.65 ms vs ~11.3–12.0 ms for existing. The alternatives' aging
  path selects aged BULK over CONTROL once the queue is saturated; this is a real
  fairness/safety regression against FR-PRI-003/PERF-P1, not a CPU-overhead win.
- Alternatives have lower measured dispatch overhead (37–64 ns/op vs 52–82 ns/op at 80%)
  and no BULK p99 regression at 80%, but none has lower CONTROL latency in all five paired
  blocks and all regress CONTROL latency at 100%/110%. The paired advantage condition
  therefore fails for all three; ties/regressions prefer the simpler existing bounded WRR.
- Independent raw recomputation verified all block values; full per-block values are in
  `summary.json` and `runs/`.

## Decision and operational outcome

Under the frozen ADR-003 rule and the predeclared analysis plan, **retain the existing
bounded weighted round-robin reference (`wrr_existing`)**; do not replace the production
scheduler. Admission semantics and CONTROL reserve are invariant and were identical across
candidates. The alternatives remain experimental models only in testkit; no broker
scheduler code changed. The staged DRR/fair-queue/EDF candidates need a CONTROL-safe aging
rule (aging must not evict reserved CONTROL service) before they can be reconsidered; that
is an M5/H1 design task, not a hidden change now.

## Limitations and explicit NOT_RUN / UNKNOWN

- Isolated single-host testkit model: deterministic seeded arrival gaps/service quantum
  are not measured broker CPU dispatch under real Q0+Q2 mixed wire traffic; generated
  dispatch overhead is real but excludes socket egress, disk commits and Tokio scheduling.
  Generator/NIC headroom and physical per-class dispatch isolation are `UNKNOWN`/`NOT_RUN`.
- No H1 separate-generator lab, production identity/TLS/JWT/ACL, VAL-01/TEST-016,
  PERF-P1 final acceptance or held-out capacity-model validation is claimed; frozen
  methodology/thresholds/holdouts untouched.
- Attempts 1–4 are preserved separately as invalid measurement/reporting evidence and
  never pooled; attempt 5 copies attempt 4 raw measurements unchanged after report-only
  correction.
- No broker scheduler, admission, protocol, listener or production dependency changed.

## M5 recheck criteria

Re-run on H1 separate hosts with production auth/mTLS and real mixed Q0+Q1+Q2 broker
traffic, including separate CPU-dispatch, disk-request and socket-egress quotas; validate
CONTROL p99 ≤2× its 30% baseline at 80% sustainable capacity, bounded BULK fairness/max
wait, no CONTROL regression at 100–110% overload, bounded CPU/queue overhead and admission
semantics invariance. Re-evaluate aging/DRR/EDF only if the CONTROL-safe aging fix passes
all these checks; otherwise retain the simpler bounded WRR. Recheck thresholds with a
versioned method/model if any frozen rule is changed.

## Reproduce and verify

```sh
cargo build --release -p rovqet-testkit --bin m0f-trial --locked
python3 benchmarks/run_m0f_trials.py --evidence-dir benchmarks/evidence/m0.1f-m0c \
  --profiles benchmarks/m0f-profiles.json --passport benchmarks/m0f-passport.json \
  --calibration benchmarks/m0f-calibration.json --binary target/release/m0f-trial
python3 benchmarks/m0f_oracle.py verify --evidence-dir benchmarks/evidence/m0.1f-m0c
python3 -m unittest benchmarks.test_m0f_trials -v
cargo test -p rovqet-testkit --lib m0f --locked
```
