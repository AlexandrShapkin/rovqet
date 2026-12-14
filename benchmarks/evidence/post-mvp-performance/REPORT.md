# Post-MVP performance diagnostic package — 2026-12-14

Status: **research/diagnostic evidence only.** No D-03 verdict edit, no broker
optimisation, no durable boundary change, no public ingress, no push, no production
claim.

Measurement source: `8581de3f1fabb2a86f707f656e0deff1b3970ae2`, clean except untracked
`.serena/`. Plan: `benchmarks/POST-MVP-PERFORMANCE-PLAN.md`.

Binaries:

| Binary | SHA-256 |
| --- | --- |
| `rovqet` | `aea375a41a48b109487516f62a2f94fd93df08cb69ed53290e2c9e61bccbad67` |
| `d01` | `609c093cc6a32deb58661988cd20c8aebc68090f4865bfa5051f831e62c1fc3c` |
| `d02` | `6fa184d4ff0ef7eda7c84acea47b52cf3a3777cc2185e19c581778a5c60dd11b` |
| `read_q1` | `c0aac6c14c9a4dc3ce7f29be9f162ab3f46ea7e5a42f2dbdbe7217abce5c0c51` |
| `q1_cursor` | `9de39abe2f1a96a1afe510d6ad78218322fa67be928627e2283e2518b687802a` |
| `segment_profile` | `598b7002208c23abd0f20d711b6505be55cf992a9895aa127989228327981a16` |

## 1. Q1 sync boundary (documented, not optimised)

`rovqet-wal::Wal::sync_inner` is a whole-log barrier:

1. flush buffered writes;
2. `sync_all()` **every listed segment**;
3. write and `sync_all()` `MANIFEST.tmp`;
4. rename `MANIFEST.tmp` → `MANIFEST`;
5. `sync_all()` the log directory.

The instrumented `q1_sync_begin → q1_sync_end` span therefore includes all historical
segment fsyncs, manifest write/fsync/rename and the directory barrier. It is not a
single-segment fsync. `server_timestamp` remains logical dedup time and is never a
latency clock.

## 2. E2/E4 — controlled populated segment count

Direct WAL profile, exact `Wal::sync` path, fresh directory, `max_segment_bytes=4096`,
256 B payload, 50 measured barriers, three seeds. Only preload history / segment count
varied (preload 0, 64, 512 → 1, 8, 64 segments before the measured loop).

| Preload | Seed | Segments before→after | sync p50 | sync p99 | `wchar` delta | `syscw` delta | `write_bytes` delta |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 0 | 42 | 1→7 | 4.624 ms | 11.497 ms | 34,778 B | 162 | 434,176 B |
| 0 | 43 | 1→7 | 5.010 ms | 6.942 ms | 34,778 B | 162 | 434,176 B |
| 0 | 44 | 1→7 | 4.680 ms | 84.100 ms | 34,778 B | 162 | 434,176 B |
| 64 | 42 | 8→15 | 5.375 ms | 7.277 ms | 47,978 B | 162 | 434,176 B |
| 64 | 43 | 8→15 | 5.451 ms | 7.700 ms | 47,978 B | 162 | 434,176 B |
| 64 | 44 | 8→15 | 3.268 ms | 4.295 ms | 47,978 B | 162 | 434,176 B |
| 512 | 42 | 64→71 | 4.592 ms | 7.575 ms | 140,378 B | 162 | 434,176 B |
| 512 | 43 | 64→71 | 4.610 ms | 12.310 ms | 140,378 B | 162 | 434,176 B |
| 512 | 44 | 64→71 | 4.466 ms | 7.783 ms | 140,378 B | 162 | 434,176 B |

**Result:** the predeclared segment-count falsifier fired. Sync p50/p99 did not increase
materially with 1→64 populated segments across the three seeds. Already-synced clean
segments are cheap to re-`sync_all`; manifest growth is visible in `wchar` (~4×) but not
in a material sync p50 increase. The 84.1 ms p99 at 1 segment is retained as an observed
outlier. `write_bytes` was identical because of page-cache behavior; no fsync attribution
is inferred from it. Graph: [`graphs/q1-segment-sync.svg`](graphs/q1-segment-sync.svg).

**Candidate status:** “sync only dirty segments” is **not supported as material** by this
contrast. No durable boundary change was made.

## 3. E3 — safe client publisher-count A/B

Same mixed rates/payloads/3 seeds, Q1 10→20 publishers and Q2 4→8. The SDK stays serial
per connection; only independent connections/producer identities were added. Multiple
consumers in one group were **NOT_RUN**: no lease/rebalance semantics were changed and no
same-identity parallel connections were used.

| Run | Status | Q1 offer→send p50/p99 | Q1 send→ACK p50/p99 | Q2 offer→send p50/p99 |
| --- | --- | ---: | ---: | ---: |
| E3-A-r1 | COMPLETE | 0.006 / 0.079 ms | 5.278 / 16.245 ms | 0.005 / 0.138 ms |
| E3-A-r2 | COMPLETE | 0.016 / 0.092 ms | 6.490 / 11.844 ms | 0.016 / 0.066 ms |
| E3-A-r3 | COMPLETE | 778.845 / 1,663.510 ms | 66.356 / 103.866 ms | 26.562 / 1,372.557 ms |
| E3-B-r1 | COMPLETE | 0.016 / 0.220 ms | 6.501 / 12.640 ms | 0.017 / 0.169 ms |
| E3-B-r2 | COMPLETE | 0.017 / 0.153 ms | 6.548 / 14.883 ms | 0.015 / 0.281 ms |
| E3-B-r3 | **INVALID** | 1,309.065 / 2,369.212 ms | 105.312 / 136.471 ms | 321.050 / 1,650.483 ms |

E3-B-r3 is preserved: generator error `StaleGeneration` during consumer fetch; oracle
invalid. Seed 44 also shows a large publisher stall in both variants, while seeds 42/43
do not. **Result: no stable A/B serialization effect; the publisher-count hypothesis is
inconclusive, not confirmed.** No optimization selected. Graph:
[`graphs/e3-publisher-ab.svg`](graphs/e3-publisher-ab.svg).

## 4. E6 — realistic 25 s isolated/mixed runs

5 s warm-up / 25 s measured / 12 s drain, 3 seeds, P2 (Q1 isolated), P3 (Q2 isolated),
P4-long-conservative (mixed). All 9 runs COMPLETE, oracle valid, zero missing measured
deliveries, zero backlog at finalization.

| Run | Q1 offer→ACK p99 | Q1 offer→receipt p99 | Q2 offer→ACK p99 | Q2 offer→receipt p99 | blocked Q1/Q2 |
| --- | ---: | ---: | ---: | ---: | --- |
| P2-r1 | 8.048 ms | 8.094 ms | — | — | 0 |
| P2-r2 | 7.012 ms | 7.190 ms | — | — | 0 |
| P2-r3 | 7.542 ms | 7.751 ms | — | — | 0 |
| P3-r1 | — | — | 25.898 ms | 31.519 ms | 0 |
| P3-r2 | — | — | 20.782 ms | 24.218 ms | 0 |
| P3-r3 | — | — | 20.996 ms | 26.794 ms | 0 |
| P4-r1 | 18.384 ms | 19.818 ms | 39.934 ms | 45.415 ms | 0/0 |
| P4-r2 | 18.281 ms | 25.777 ms | 47.193 ms | 53.778 ms | 0/0 |
| P4-r3 | **6,062.554 ms** | **9,390.050 ms** | **5,024.098 ms** | **6,002.876 ms** | **510/67** |

P4-r3 reproduced a primary tail: Q1 offer→send p99 5,862.658 ms; Q2 offer→send p99
4,624.099 ms; 335 Q0 sends also overlapped a prior ACK. The tail is concentrated at
t=6–10 s (start of the measured window) and decays. Delivery/backlog still completed.
P4-r3 resources: broker CPU mean 60.2%, peak 131.8%; generator CPU mean 37.8%, peak
96.6%; broker RSS max 20.46 MB; no resource-evidence failure. P4-r3 warm-up Q0 had one
missing copy (measured Q0 complete); this is retained.

**Nonreproduction:** P4-r1/r2 had no multi-second tail. A separate P4-long on-run at
seed 44 (instrumented) had Q1 ACK p99 17.182 ms and Q2 ACK p99 51.629 ms, no tail. The
tail therefore appears in **1 of 3 off runs**, not in isolated P2/P3, and did not
reproduce under the seed-44 on-run. This is an observed nonreproduction, not a stable
property or causal proof. Graph: [`graphs/e6-isolated-mixed.svg`](graphs/e6-isolated-mixed.svg).

## 5. E5 — focused same-host N1-fanout

60 measured offers, 1,000 subscribers, 3 seeds, Rovqet vs pinned NATS 2.11.10; semantics
kept from D-02 (Rovqet `ADMITTED` vs Core `PublishedUnconfirmed`).

| Seed | Side | Offered | Delivered | E2E p50 | E2E p99 |
| ---: | --- | ---: | ---: | ---: | ---: |
| 42 | Rovqet | 60 | 60,000 | 17.935 ms | 76.889 ms |
| 42 | NATS Core | 60 | 60,000 | 20.234 ms | 34.122 ms |
| 43 | Rovqet | 60 | 60,000 | 17.508 ms | 91.856 ms |
| 43 | NATS Core | 60 | 60,000 | 20.082 ms | 38.316 ms |
| 44 | Rovqet | 60 | 60,000 | 16.096 ms | 64.468 ms |
| 44 | NATS Core | 60 | 60,000 | 19.918 ms | 30.833 ms |

All 6 runs COMPLETE/valid with 60,000/60,000 delivery identities. Rovqet p50 is lower in
this short fanout point; Rovqet p99 is higher. The publication semantics differ, so this
is a fanout observation, not a competitive or durable-ACK claim. Graph:
[`graphs/e5-nats-fanout.svg`](graphs/e5-nats-fanout.svg).

## 6. Candidate / no-optimization decision

No demonstrably material low-risk candidate emerged:

- The all-segment Q1 sync candidate is **not supported** by the controlled segment-count
  contrast; the predeclared falsifier fired.
- Q2 proposal/apply is the larger per-operation cost, but no safe, narrow, semantics-
  preserving change was established. Do not implement a durable boundary change before
  independent review.
- E3 publisher-count effect is inconclusive (seed-44 stall in both variants, one invalid
  run).
- E6 tail is real in one mixed run but nonreproduced; no causal proof.

## 7. Integrity / limits

- One host, loopback, 4 logical CPUs, no physical-failure or cross-host evidence.
- E3 has one invalid run (preserved); E4 has 9 small WAL runs; E6 has 9 off runs plus one
  instrumented on-run; E5 has 6 short sides.
- Percentiles are nearest-rank per run; no percentile is averaged or subtracted.
- Raw inputs are archived and hash-indexed, excluding Q1/Q2 stores and binaries:
  `raw-inputs.tar.xz`, `raw-inputs.sha256`, `raw-inputs.tar.xz.sha256`.
  `observations.json` is the compact plotted observation set. `archive-index.json` inside
  the archive records selection/exclusions.
