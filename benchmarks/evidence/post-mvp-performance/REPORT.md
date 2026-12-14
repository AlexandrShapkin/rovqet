# Post-MVP performance diagnostic package — 2026-12-14

Status: **research/diagnostic evidence only.** No D-03 verdict edit, no broker
optimisation, no durable boundary change, no public ingress, no push, no production
claim.

Measurement sources, clean except untracked `.serena/`:

- Q1/E3/E4/E6 and the short E5 observation: `8581de3f1fabb2a86f707f656e0deff1b3970ae2`.
- Q2 retained-history package: `668b75b170407ea60e803a810a81778e60750b79`.
- Final 25 s E5 rule/measurement: `13c920bf472afb4e1f3d4db433cf5ff45a1e1b04`
  (docs-only plan commit after the Q2 code commit; same final binaries).
  Plan: `benchmarks/POST-MVP-PERFORMANCE-PLAN.md`.

| Binary | Q1/E3/E4/E6 source | Q2/final-E5 source |
| --- | --- | --- |
| `rovqet` | `aea375a4…bad67` | `e0023e89ec1944c23e6f2455572e618618c195644c17145ba99a4bc2cd71383c` |
| `d01` | `609c093c…1fc3c` | `dab219ae7719564e488ff38c9e8c7f9647300f0bccbf31faca781d8bfb31cd20` |
| `d02` | `6fa184d4…541f` | `6fa184d4ff0ef7eda7c84acea47b52cf3a3777cc2185e19c581778a5c60dd11b` |
| `read_q1` | `c0aac6c1…` | `c0aac6c14c9a4dc3ce7f29be9f162ab3f46ea7e5a42f2dbdbe7217abce5c0c51` |
| `q1_cursor` | `9de39abe…` | `9de39abe2f1a96a1afe510d6ad78218322fa67be928627e2283e2518b687802a` |
| `segment_profile` | `598b7002…` | `598b7002208c23abd0f20d711b6505be55cf992a9895aa127989228327981a16` |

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
inconclusive, not confirmed.** Consumer concurrency is **NOT_RUN**: multiple consumers in
one group would require real lease/generation/rebalance semantics; no same-identity
parallel connections were used and no consumer semantics were changed. No optimization
selected. Graph:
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
missing copy (measured Q0 complete); this is retained. **The reproduced tail was not
captured with instrumentation:** the seed-44 25 s on-run had no multi-second tail
(Q1 ACK p99 17.182 ms, Q2 ACK p99 51.629 ms), so component attribution for the off-run
tail remains unavailable.

**Nonreproduction:** P4-r1/r2 had no multi-second tail. A separate P4-long on-run at
seed 44 (instrumented) had Q1 ACK p99 17.182 ms and Q2 ACK p99 51.629 ms, no tail. The
tail therefore appears in **1 of 3 off runs**, not in isolated P2/P3, and did not
reproduce under the seed-44 on-run. This is an observed nonreproduction, not a stable
property or causal proof. Graph: [`graphs/e6-isolated-mixed.svg`](graphs/e6-isolated-mixed.svg).

## 5. E7 — Q2 retained-history scaling

Genuine three-voter Q2 group. Fixed measured window 25 s at 10 msg/s; preload is
committed warm-up at the same rate/payload: 0/~160/~640 records, 3 seeds. All 9 runs
COMPLETE and oracle valid. Each voter had its own state directory; the oracle compared
all three message sets and cursors.

| Preload | Voter messages / cursor | State per voter | Q2 offer→ACK p99 | Q2 state-persist p99 | Q2 propose p99 | View-clone p99 | FETCH p99 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 r1/r2/r3 | 250/250 all 3 | ~420 KB | 37.508 / 36.871 / 36.948 ms | 27.667 / 28.512 / 27.888 ms | 36.892 / 36.167 / 36.370 ms | 0.193 / 0.194 / 0.191 ms | 0.373 / 0.365 / 0.375 ms |
| 160 r1/r2/r3 | 410/410 all 3 | ~690 KB | 1,384.268 / 55.018 / 67.032 ms | 43.442 / 44.281 / 45.504 ms | 930.965 / 53.464 / 1,283.429 ms | 0.282 / 0.274 / 0.274 ms | 0.466 / 0.476 / 0.472 ms |
| 640 r1/r2/r3 | 890/890 all 3 | ~1.50 MB | 1,711.706 / 3,790.725 / 2,254.325 ms | 73.860 / 77.641 / 74.948 ms | 1,429.572 / 1,629.203 / 1,959.626 ms | 0.388 / 0.428 / 0.304 ms | 0.531 / 0.676 / 0.489 ms |

**Stage populations (do not compare n=250 measured publication stages with storage
counters):**

- `Q2 offer→ACK p99` is generator-measured publications only: **n=250 per run**.
- `serialize` and `propose` are leader request stages for **all publications**, including
  the preload: n=250/410/890 for 0/160/640 preload.
- `view clone`, `FETCH` and `ACK` are request-level spans; their counts include preload
  and measured FETCH/ACK work, so they are larger than 250 and are not publication
  counts.
- `q2_state_persist`, `q2_apply`, `q2_log_append` and `q2_shared_clone` are **all applied
  entries on all three voters**, including preload, membership/noop and consumer-ACK
  housekeeping. Persist counts were about 1,506 (H0), 2,400–2,466 (H160), and
  5,035–5,129 (H640) across the three voters. They are not n=250 publication stages.

Also measured: serialize p99 0.032–0.194 ms (effectively flat); shared-view clone p99
0.28–0.71 ms; Raft log append p50 ~1.5 ms (p99 3.75–123.5 ms); ACK total p99
44.8–630.9 ms. `q2_state_persist` includes JSON encoding, temp write, `fsync`, rename and
directory `fsync`; `q2_log_append` is the Raft log fast-path append/fsync.

**Interpretation, split by timescale:** there is a real **tens-of-milliseconds**
persistence/apply scaling (state-persist p99 27.7–28.5 ms at H0, 43.4–45.5 ms at H160,
73.9–77.6 ms at H640; state.json 0.42→1.50 MB). That is much smaller than the
**unattributed seconds-scale proposal/ACK tails** at H160/H640 (e.g. 1.38 s, 3.79 s,
2.25 s ACK p99; proposal p99 up to 1.96 s). No measured stage explains the seconds
tails: persistence is ≤80 ms p99, log append ≤124 ms p99, view clone/FETCH are
sub-millisecond. Leader election, scheduler, GC or another host effect is **not
measured**; do not attribute the seconds tails to persistence. No safe read-only/
projection optimization is justified by this data. All three voters had equal message
sets and completed cursors (`voter_sets_equal=true`), so the histories/ACKs are
independent-but-identical, not a single shared store. Graph:
[`graphs/q2-history-components.svg`](graphs/q2-history-components.svg).

## 6. E5 — final narrow fanout comparison

Predeclared rule: both sides must deliver all expected identities in all 3 seeds;
Rovqet offer→receipt p99 must be no higher than NATS in all 3 seeds, and Rovqet median
p50 must be no higher than NATS median p50. Otherwise no advantage / INCOMPARABLE.

25 s measured, 500 offers, 1,000 subscribers, 3 seeds, pinned NATS Core 2.11.10:

| Seed | Side | Status | Offered / admitted / delivered | E2E p50 | E2E p99 |
| ---: | --- | --- | --- | ---: | ---: |
| 42 | Rovqet | COMPLETE | 500 / 500 / 500,000 | 17.014 ms | 70.769 ms |
| 42 | NATS Core | COMPLETE | 500 / 0 / 500,000 | 20.231 ms | 30.208 ms |
| 43 | Rovqet | COMPLETE | 500 / 500 / 500,000 | 16.944 ms | 79.634 ms |
| 43 | NATS Core | COMPLETE | 500 / 0 / 500,000 | 19.492 ms | 32.330 ms |
| 44 | Rovqet | **INVALID** | 500 / 499 / 499,000 | 16.929 ms | 67.391 ms |
| 44 | NATS Core | COMPLETE | 500 / 0 / 500,000 | 19.997 ms | 30.949 ms |

**Result: INCOMPARABLE by the predeclared delivery rule** because Rovqet r3 has one
rejected outcome and 499,000/500,000 delivered. In the two valid pairs, Rovqet p50 was
lower but p99 was higher than NATS. No fanout advantage or superiority claim is made;
the short 1 s observation is kept only as a secondary data point. Semantics remain
`ADMITTED` vs Core `PublishedUnconfirmed`, and durability/ACK remains incomparable.
Graph: [`graphs/e5-final-25s.svg`](graphs/e5-final-25s.svg).

## 7. Candidate / no-optimization decision

No demonstrably material low-risk candidate emerged:

- Q2 retained-history scaling is mostly durable state persistence/apply; view clone and
  FETCH are sub-millisecond. No read-only/projection change is justified, and no
  persistence/ordering/boundary change is implemented.
- Consumer concurrency remains NOT_RUN; publishing A/B only added independent publisher
  connections with unique producer identities.

- The all-segment Q1 sync candidate is **not supported** by the controlled segment-count
  contrast; the predeclared falsifier fired.
- Q2 proposal/apply is the larger per-operation cost, but no safe, narrow, semantics-
  preserving change was established. Do not implement a durable boundary change before
  independent review.
- E3 publisher-count effect is inconclusive (seed-44 stall in both variants, one invalid
  run).
- E6 tail is real in one mixed run but nonreproduced; no causal proof.

## 8. Integrity / limits

- One host, loopback, 4 logical CPUs, no physical-failure or cross-host evidence.
- E3 has one invalid run (preserved); E4 has 9 small WAL runs; E6 has 9 off runs plus one
  instrumented on-run; Q2 has 9 three-voter runs; E5 has the short 6 sides plus the final
  6 sides (one Rovqet invalid).
- Q2 has only 250 measured publications per run; state sizes and stage spans are
  per-process and not a production capacity claim. Persistence spans are same-process
  only, not cross-process clock subtraction.
- Percentiles are nearest-rank per run; no percentile is averaged or subtracted.
- Historical D-03 verdict/evidence was not edited. No roadmap phase was added.
- Raw inputs are archived and hash-indexed, excluding Q1/Q2 stores and binaries:
  `raw-inputs.tar.xz` (SHA-256 `eaa29b966ecad2e6b0a3ef432230f1da8aa59e05d67144866520ae56a59c57ba`),
  `raw-inputs.sha256`, `raw-inputs.tar.xz.sha256`. It includes E3/E4/E6, Q2, the final
  E5 side runs and server/generator journals, but no WAL/Raft stores.
  `observations.json` (Q1/E3/E4/E6/E5-short), `q2-observations.json`, and
  `e5-final-observations.json` are the compact plotted sets. `archive-index.json` inside
  the archive records selection/exclusions.

## 9. Follow-up addendum (2026-12-14): Q2 persistence decomposition and exact state encoder

Sections 1–8 and their evidence are unchanged. This addendum measures the encoder that
sections 5 and 7 left as the dominant avoidable component and records one narrow,
byte-identical encoder change. Evidence bundle and exact tables:
[`../q2-persistence-2026-12-14/README.md`](../q2-persistence-2026-12-14/README.md).

Sources: instrumented baseline `4563649772a3ab204de9665ce31ea5be9a0243aa` (broker
`844dcdd2…8eec5`), candidate `239954573ca1cd9a7173c8706886fbaaacbbd16b` (broker
`b94f8425…0ab08`); generator/`read_q1`/`q1_cursor`/testkit hashes unchanged. Clean
trees except untracked `.serena/`.

### 9.1 What the persisted state actually does

`encode_state` hashes the JSON encoding of `state` alone and writes the container
`{"version":1,"state":<that encoding>,"checksum":[..]}`. The historic path serialized the
state twice (once for the checksum preimage, once inside a cloned container) and cloned
the whole state. Recovery re-encodes `file.state` and compares the checksum; snapshots
separately seal and serialize their own document and are untouched.

### 9.2 Measurement definition

Q2-only, three real voters with independent stores: 10 msg/s, 256 B, 25 s measured,
0/16/64 s preload at the same rate (0/~160/~640 committed, 250/410/890 messages per
voter), seeds 42/43/44, fresh directories. Opt-in broker diagnostics now pair, by exact
Raft index: apply batch (first index, entries, publication/consumer-ACK/other counts),
persist total, preimage serialization, sha256, container work, clone (baseline only),
temp write, file fsync, rename, directory fsync, and shared-view clone. Byte-valued
stages carry exact userspace preimage/encoded/write lengths. Percentiles are nearest-rank
per process-run; no percentile is averaged or subtracted. Same-sample accounting
(`persist − components`) had p99 0.15–0.61 ms and 0 containment/order violations.

### 9.3 Baseline decomposition (`P3`, valid runs, per-voter range)

| Preload | persist p50 / p99 | encode p50 | sha256 p99 | 2nd serialization p99 | file fsync p99 | dir fsync p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 14.41–15.76 / 27.45–30.28 ms | 9.91–10.36 ms | 10.92–11.51 ms | 4.37–4.69 ms | 5.27–6.63 ms | 3.57–4.39 ms |
| 160 | 19.61–22.45 / 42.37–49.88 ms | 14.18–16.32 ms | 17.01–18.88 ms | 6.88–7.69 ms | 6.81–9.69 ms | 3.56–4.75 ms |
| 640 (only seed 44 valid) | 29.34–30.20 / 74.58–76.67 ms | 21.72–22.01 ms | 30.98–32.42 ms | 11.18–12.37 ms | 13.21–14.03 ms | 5.00–7.81 ms |

The duplicate serialization plus clone is material and avoidable; sha256 and preimage
serialization are larger but are not “copy” cost. State grows to 420,649–421,118 B,
690,044–690,337 B and 1,498,310 B. Encoded bytes equal written bytes and final
`state.json` size in every run.

Baseline validity: 7/9 runs COMPLETE. H640 seeds 42 and 43 ended `ack: OutcomeUnknown`
(generator exit 1): seed 42 had 890 messages/voter and cursors 758 with fsync p99
124–144 ms (max 374–515 ms), dir fsync p99 121–127 ms (max 243–409 ms) and persist p99
279–302 ms; seed 43 had 848 messages and cursors 843 without a multi-hundred-ms sync
tail. Both are preserved; no cause is attributed.

### 9.4 Exact-bytes candidate and measured effect

Candidate commit serializes the state once, hashes that preimage and assembles the
container around it; no clone and no second serialization. The bytes, checksum preimage,
write order and durability boundary are unchanged. An empty state and a representative
state (two partitions, two producers, dedup outcomes including a duplicate replay,
consumer claim + sparse/closed cursor + committed ACKs, membership and blank entries)
are asserted byte-identical to the historic two-pass encoding, and the on-disk bytes of
a persisted state are compared directly to that reference; recovery and snapshot tests
pass.

| Preload / seed | persist p50 | persist p99 | encode p50 | container p99 |
| --- | ---: | ---: | ---: | ---: |
| 0 / 42,43,44 | 14.41–15.76 → 12.10–13.39 ms | 27.45–30.28 → 22.74–25.71 ms | −23 % | 4.37–4.69 → 0.19–0.53 ms |
| 160 / 43,44 | 19.61–22.45 → 17.92–19.17 ms | 42.40–49.88 → 35.03–45.43 ms | −7 to −20 % | 6.88–7.69 → 0.27–0.95 ms |
| 640 / 44 | 29.34–30.20 → 23.96–25.01 ms | 74.58–76.67 → 70.19–77.10 ms | −21 to −26 % | 11.18–12.37 → 0.40–0.61 ms |

The machine-level saving is consistent: persist p50 falls 15–17 % at H0 and H640 seed
44, and 6–18 % at H160 seeds 43/44; encode p50 falls 7–26 % (the candidate H160 seed-42
outlier of −34 % is excluded because that run carried its own fsync stall). End-to-end
p99 at H640 is dominated
by fsync/dir-sync variance and does not improve consistently. Candidate runs: 9/9
COMPLETE with equal voter sets and completed cursors; candidate H160 seed 42 carried an
observed storage-stall tail (fsync p99 122–144 ms) but completed, and H640 seeds 42/43
also completed. The two extra completions are an observation, not proof that the encoder
prevents the timeout.

Resource samples (whole process lifetime, `/proc`): H0 broker CPU mean 28–38 %,
~127–128 MB OS writes per voter; H640 51–58 %, ~1.48 GB per voter. The candidate sample
was 44–52 % CPU at H640; no CPU causal claim is made from different runs.

### 9.5 Decision

The encoder is kept: exact on-disk bytes and checksum, unchanged checksum preimage,
ordering, recovery, snapshots and wire contract, with a measured 15–17 % persist p50
reduction at H0 and H640 seed 44 (6–18 % at H160 seeds 43/44) and 7–26 % encode p50
reduction. No transaction, checkpoint, log-purging or format change
was needed. sha256 remains the largest single persist component (about 40–50 % of p50);
accelerating it would be a separate hashing-implementation/dependency decision and is
not implemented here. No NATS performance campaign was rerun. A matched idle comparison
would need a new predeclared NATS no-traffic shape (the existing `P6-idle` is Rovqet-only
and the E5 shape always publishes); the host/process budget allows it, but it is not
predeclared, so it is not run.

### 9.6 Mixed stall addendum (instrumented, candidate build)

Same `P4-long-conservative` workload, 3 seeds. Seeds 42/43 did not reproduce a
multi-second Q1/Q2 tail. Seed 44 did: Q1 offer→send p99 1,509.12 ms with 139 measured
messages blocked behind the exact same-publisher predecessor ACK; Q2 offer→send p99
991.68 ms with 18 blocked. Broker Q2 proposal p99 836.0 ms (max 1,390.6 ms), overlapping
same-process persist p99 362.1 ms and Raft-log append overlap p99 494.2 ms; the proposal
span is a p50 0.970 ratio of the generator's own send→ACK duration (300/300 identity
matches). Q1 append+sync is a p50 0.824 ratio of its generator send→ACK (1,500/1,500),
including one 460 ms sync span. This correlates the tail with observed publisher
serialization plus broker storage work; it does not attribute replication, scheduler,
GC or CPU cause, and remains nonreproduced in 2/3 seeds.

### 9.7 Limits

Opt-in instrumentation adds ~15 records per persist; journals are bounded (4,096 queue,
250,000 records; largest observed ~75,000) and no run truncated. Same-process spans only;
close samples include microsecond observer cost. OS write bytes come from the lifetime
`/proc` sampler and include concurrent Raft log writes; per-operation OS write and
physical device attribution are UNAVAILABLE. Q1 sync is the whole-log barrier and is not
the Q2 state fsync. Raw inputs (journals, events, resources, oracle summaries, stage
analyses; no stores or binaries) are archived at
`benchmarks/evidence/q2-persistence-2026-12-14/raw-inputs.tar.xz` (SHA-256
`69ac7c3e9e23932374cd61f2e86f2d50e71bcc34c5e6a72e429baa14c9d71d57`) with a 298-file
hash list.

## 10. Matched isolated RF3 comparison and final checks (2026-12-14)

Predeclared in `benchmarks/POST-MVP-PERFORMANCE-PLAN.md` §8 (commit `73de8b5`) and run
after the exact-byte encoder was validated. This is a bounded tested outcome, not a
superiority, capacity, equivalent-ACK or equivalent-durability claim. Sections 1–9,
their evidence and the D-03 verdict are unchanged.

### 10.1 Scope and sources

`N4-isolated-rf3`, unchanged: Q2 only, four producers to one durable group, 10 msg/s,
256 B, 5 s warm-up / 25 s measured / 12 s drain, seeds 42/43/44, same host, loopback,
fresh stores. Rovqet broker `b94f8425…0ab08` (encoder candidate) from clean tracked
commits `73de8b5` (diag-off) and `9149565` (diag-on; the D-02 runner now forwards the
opt-in journal). NATS Server v2.11.10, binary SHA-256 `60138396…26d3`, release archive
`e99ddaf7…c864e`. The only dirty-tree entry is pre-existing untracked `.serena/`.

### 10.2 All pairs complete and matched

All six side runs were COMPLETE with exactly the expected 250 measured identities
delivered, zero missing/duplicate/corrupt/unexpected deliveries, and 300/300
publication outcomes (Rovqet `COMMITTED_QUORUM`, JetStream `stored`). No pair is
excluded. Publication ACK, consumer ACK and durability remain `PARTIAL`/not equivalent:
JetStream PubAck is a stored acknowledgement, not a per-ACK fsync or quorum proof, and
RF3 is three loopback processes, not three failure domains.

### 10.3 Diag-on tested outcome (250 measured per side)

| Seed | Side | Pub ACK p50 / p99 | cACK p50 / p99 |
| ---: | --- | ---: | ---: |
| 42 | Rovqet | 25.845 / 38.073 ms | 27.071 / 55.989 ms |
| 42 | NATS JS | 5.762 / 8.133 ms | 3.528 / 5.963 ms |
| 43 | Rovqet | 25.716 / 36.924 ms | 27.016 / 51.637 ms |
| 43 | NATS JS | 5.822 / 8.383 ms | 4.017 / 6.818 ms |
| 44 | Rovqet | 24.183 / 36.016 ms | 25.960 / 49.228 ms |
| 44 | NATS JS | 5.800 / 715.826 ms | 3.586 / 10.333 ms |

The diag-off replicate (all six sides COMPLETE) had Rovqet PubAck p99 37.099–38.351 ms
and cACK p99 48.897–50.367 ms, within run noise; it is retained but not used for
persistence. NATS seed 44 shows a 715.8 ms PubAck p99 (max 765.3 ms); no stable
direction is inferred from one short campaign.

### 10.4 Persistence and populations

Rovqet diag-on: 602 persists per voter = 300 publication applies + 300 consumer-ACK
applies + 3 membership/noop, with zero class mismatches. State 504,804–505,266 B;
encoded == written == final `state.json` on every voter; zero containment/order
violations; same-sample unaccounted p99 0.170–0.425 ms.

| Stage (9 voter-runs) | p50 | p99 |
| --- | ---: | ---: |
| persist | 12.86–15.25 ms | 27.74–31.03 ms |
| encode | 8.11–9.71 ms | 20.04–22.71 ms |
| sha256 | — | 13.36–13.69 ms |
| preimage serialization | — | 6.68–8.76 ms |
| container assembly | — | 0.23–0.79 ms |
| temp write | — | 0.57–0.99 ms |
| file fsync | — | 5.40–8.78 ms |
| rename | — | 0.65–1.06 ms |
| dir fsync | — | 3.88–5.66 ms |
| apply | — | 28.38–31.45 ms |

Baseline/candidate E7 context, with 250 measured publication ACKs and 250 measured
consumer ACKs per run (persistence counters cover all applied entries, H0 502 / H640
~1,681 per voter):

| Run | Side | Pub ACK p50 / p99 | cACK p50 / p99 |
| --- | --- | ---: | ---: |
| H0 r1–r3 | baseline | 24.28–24.41 / 37.09–37.89 ms | 26.33–27.13 / 44.10–45.90 ms |
| H0 r1–r3 | candidate | 21.70–22.21 / 32.11–35.06 ms | 23.33–24.36 / 45.09–47.34 ms |
| H160 r2/r3 | baseline | 36.90–37.13 / 56.79–1,653.32 ms | 35.23–38.29 / 69.01–125.49 ms |
| H160 r2/r3 | candidate | 33.20–34.32 / 52.57–61.76 ms | 32.75–35.18 / 47.93–69.64 ms |
| H640 r3 | baseline | 71.92 / 2,682.62 ms | 67.31 / 1,218.89 ms |
| H640 r3 | candidate | 62.26 / 1,254.92 ms | 58.34 / 137.53 ms |

The E8 persist p50 reduction (15–17 % at H0/H640 seed 44, 6–18 % at H160 seeds 43/44)
stands. Multi-second publication/ACK tails remain in some runs and are not attributed
to persistence. The two INVALID H640 baseline runs (seeds 42/43) remain preserved and
excluded from deltas.

### 10.5 Write amplification, resources and recovery timing

Measured userspace `state.json` writes are 151.96–152.17 MB per RF3 voter; process-level
`/proc` OS write bytes are 180.5–182.5 MB per voter, an observed aggregate ratio of
1.19–1.20× that includes concurrent Raft log writes and filesystem journaling.
Per-persist OS bytes and physical-device write amplification are **UNAVAILABLE**.
Rovqet leader/non-leader CPU means are 27.7–29.8 % / 20.3–22.2 %, RSS max 16.2–19.3 MB.
NATS CPU mean 0.2–0.6 %, RSS max 20.9–22.2 MB; its IO counters cross a post-run
SIGKILL/restart with pid substitution, so NATS OS/JetStream disk writes are
**UNAVAILABLE**. Recovery/startup duration was not measured; recovery correctness is
covered by the targeted persisted-state, snapshot, payload-loss and three-voter restart
tests. No NATS idle campaign was run; the §7 feasibility verdict stands. No sha
acceleration or incremental transaction/checkpoint redesign was made.

### 10.6 Checks and evidence

Local preflight at exact source `9149565` (+ docs/evidence): `cargo test --workspace
--locked` 451 passed / 0 failed; `cargo fmt --all -- --check`; `cargo check --workspace
--locked`; benchmark unit tests 46 OK; `verify_d02_evidence.py` PASS (48 runs, 24 pairs,
48 summaries, 20 checksums); Q2 consumer campaign PASS (12 scenarios, 16 successful
ACKs/majority proofs); Q2 publish campaign PASS (47 oracle fixtures, 14 scenarios, 11
committed/11 majority proofs, 2 rejected, 3 unknown); docs checks PASS; `git diff
--check` clean. Exact-head CI results and job IDs are recorded after the non-force push.

Evidence: `benchmarks/evidence/q2-rf3-comparison-2026-12-14/` (`README.md`,
`SUMMARY.json`, `raw-inputs.tar.xz`, SHA-256 `5a9f157a…ed881`, 131-file index,
`SHA256SUMS`). Raw stores, NATS store data and binaries are excluded.
