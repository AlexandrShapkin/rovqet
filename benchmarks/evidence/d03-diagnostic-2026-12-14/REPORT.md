# D-03 diagnostic slice — 2026-12-14

Status: **diagnostic evidence only. No D-03 verdict edit, no optimisation, no push,
no production claim.** Historical D-03 evidence and verdict remain unchanged.

Source at measurement: `348e3500594873dff38150215fb87dbbdbb858f5`, clean except
untracked `.serena/`. Previous instrumentation commits: `4df24a3`, `66559d1`, `9cdc6ec`.

Binaries measured:

| Binary | SHA-256 |
| --- | --- |
| `rovqet` | `aea375a41a48b109487516f62a2f94fd93df08cb69ed53290e2c9e61bccbad67` |
| `d01` | `609c093cc6a32deb58661988cd20c8aebc68090f4865bfa5051f831e62c1fc3c` |
| `d02` | `6fa184d4ff0ef7eda7c84acea47b52cf3a3777cc2185e19c581778a5c60dd11b` |
| `read_q1` | `c0aac6c14c9a4dc3ce7f29be9f162ab3f46ea7e5a42f2dbdbe7217abce5c0c51` |
| `q1_cursor` | `9de39abe2f1a96a1afe510d6ad78218322fa67be928627e2283e2518b687802a` |

## 1. Predecessor-join correction

The first pass used `identity - publisher` as the prior same-publisher item. That is
wrong for multi-publisher layouts (for publisher 0 it selects the current item; for
`P > 1` it selects a different publisher). The corrected analysis uses the exact
same-publisher `(lane, publisher, sequence-1)` predecessor and requires all of:

- predecessor is a distinct earlier offer;
- predecessor publisher/sequence match exactly;
- current offer is before the predecessor ACK; and
- predecessor ACK is no later than the current send.

A row is now reported as an **observed overlap**, not causal proof. Retractions:

- D-01 P4-long r3 Q1: prior **162 is retracted; corrected count is 163**.
- D-02 N4-mixed r2 Q1: prior 288 is retracted; corrected count is **287**. The old
  report did not cite this figure.
- D-02 N4-mixed r3 Q1: **749 remains supported** by the corrected join (p99 send delay
  8.990 s).
- Corrected old-stage JSON is in `old-stage-analysis/`.

Fixtures cover the positive interleaved two-publisher case, prior-ACK-after-send,
prior-ACK-before-offer, missing predecessor, wrong-publisher construction and duplicate
identity.

## 2. Instrumentation added in this slice

- D-02 publisher attempts are now actually recorded; the prior plan claim is no longer
  ahead of the implementation.
- Q1 durable worker emits opt-in same-process append/sync spans with semantic identity;
  route receive/submit/outcome remain separate. Q2 route/propose spans remain separate.
- Server journal validation groups Q1 by message identity, not `request_id`, allows the
  enqueue/submit race, requires append→sync order, and fails closed on missing stages,
  truncation or writer failure.
- Generator journal covers both D-01 and D-02 publisher attempts, fetch batches/members
  and consumer-ACK attempts.

No frame, ACK, token, epoch, fence, cursor or storage semantic was changed.

## 3. Live slice

Short bounded profile: 1 s warm-up / 3 s measured / 3 s drain, 3 repetitions, three
real broker processes on loopback. P2 = Q1 only; P3 = Q2 only; P4 = Q0+Q1+Q2.
Off and on campaigns each ran P2/P3/P4 × 3. All 18 runs are `COMPLETE` and oracle
`valid=true`; no invalid/non-reproduction was hidden. All on-run server journals had
zero validation problems and exact Q1/Q2 message-ID joins. Generator journals had zero
problems and no truncation.

### Paired p50 / p99 (per-message, no averaging)

| Run | off Q1 ACK p50/p99 | on Q1 ACK p50/p99 | on Q1 sync p99 | off/on Q2 ACK p50/p99 | on Q2 propose p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| P2-r1 | 5.546 / 570.682 ms | 5.581 / 6.710 ms | 6.197 ms | — | — |
| P2-r2 | 5.484 / 8.162 ms | 5.549 / 7.111 ms | 6.093 ms | — | — |
| P2-r3 | 5.486 / 9.454 ms | 5.592 / 8.075 ms | 7.199 ms | — | — |
| P3-r1 | — | — | — | 16.679 / 23.078 vs 16.121 / 20.217 ms | 19.607 ms |
| P3-r2 | — | — | — | 16.377 / 21.011 vs 16.752 / 25.863 ms | 25.255 ms |
| P3-r3 | — | — | — | 16.380 / 21.009 vs 16.271 / 22.197 ms | 20.007 ms |
| P4-r1 | 6.356 / 14.832 ms | 5.741 / 11.735 ms | 8.562 ms | 18.408 / 21.082 vs 16.167 / 18.364 ms | 17.527 ms |
| P4-r2 | 6.209 / 12.146 ms | 5.830 / 10.965 ms | 8.076 ms | 17.305 / 22.669 vs 16.273 / 19.181 ms | 18.242 ms |
| P4-r3 | 6.480 / 12.292 ms | 6.148 / 16.638 ms | 10.155 ms | 18.130 / 24.189 vs 18.282 / 22.006 ms | 21.011 ms |

`P2-r1` off is retained unchanged (a 570 ms p99 outlier, likely cold-start/first-run,
but not proven). The p50 values are stable; p99 values move by a few samples at these
small counts. This is **not** an overhead conclusion.

### Bounded contrast: Q1 sync versus Q2 proposal/apply

In mixed P4, Q1 sync p99 was lower than Q2 proposal/apply p99 in all three paired runs:

| Run | Q1 append p99 | Q1 sync p99 | Q2 propose p99 | Q2 > Q1? |
| --- | ---: | ---: | ---: | --- |
| P4-r1 | 0.580 ms | 8.562 ms | 17.527 ms | yes |
| P4-r2 | 0.362 ms | 8.076 ms | 18.242 ms | yes |
| P4-r3 | 0.488 ms | 10.155 ms | 21.011 ms | yes |

Falsifier: if Q2 proposal/apply p99 were not higher than Q1 sync p99 in at least two of
three mixed repetitions, the “Q2 proposal/apply dominates this per-operation contrast”
statement would be falsified. It was not falsified in this slice. This is a per-operation
contrast, not equal-workload accounting.

Q1 sync p99 was higher in mixed P4 than isolated P2 in all three pairs
(8.6/8.1/10.2 ms vs 6.2/6.1/7.2 ms). Q2 proposal p99 was not consistently higher in
mixed P4 than isolated P3 (17.5/18.2/21.0 ms vs 19.6/25.3/20.0 ms). These are
observations, not causal isolation proof.

### History/state sizing context

- Q1: one segment, 128,540 bytes for the 200 offered P2/P4 records.
- Q2: three state files, about 203.7–204.2 KB for the 40 offered P3/P4 records;
  idle-Q2 P2 context was about 1.6 KB.
- The message counts and formats differ, so these sizes are context, not a per-message
  persistence-cost comparison.

### Generator consumer/spans

In P4 on, generator fetch-batch p99 was about 17.7–18.6 ms and consumer-ACK attempt p99
about 29.0–33.3 ms. These are generator-process spans including SDK/socket/event work;
they are not broker-exclusive. They are consistent with the serial fetch/ACK loop being
a material part of the consumer path in this slice, but do not prove broker cost.

## 4. Limits / preserved non-reproductions

- One host, loopback, 3 repetitions; P3 has only 30 measured Q2 publications. No
  confidence interval, production SLO, capacity or causal proof.
- Q2 state/segment bytes include process/replica files and differ in format from Q1.
- The P2-r1 off 570 ms tail is preserved; it is not discarded as invalid.
- No fsync/network attribution beyond same-process spans. No physical-failure,
  cross-host, TLS or production claim.
- No main matrix, no broker optimisation and no push.

## 5. Artifacts

- `slice-summary.json`: compact per-run status, oracle validity, sizes, spans, joins and
  the 3-pair comparison.
- `old-stage-analysis/*.json`: corrected exact joins for N4-mixed-r2/r3, isolated RF1 r2
  and P4-long-conservative-r3.
- `smoke-summary.json`: clean-build short Q0/Q1 off/on smoke with Q1 append/sync spans.
- Full raw runs and server/generator journals remain in
  `benchmarks/results/diagnostic-2026-12-13/` (ignored by Git) and are never overwritten.
