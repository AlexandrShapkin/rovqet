# Post-MVP performance diagnostic ledger — 2026-12-14

| Item | Status | Evidence |
| --- | --- | --- |
| Source pins | clean `8581de3` (Q1/E3/E4/E6/E5-short), `668b75b` (Q2), `13c920b` (final E5 rule); only `.serena/` untracked | `REPORT.md` § Binaries |
| Q1 sync boundary | documented: all segments + manifest + dir barrier | `REPORT.md` §1; `POST-MVP-PERFORMANCE-PLAN.md` §1 |
| E2/E4 segment count | **falsifier fired**: 1→64 clean segments did not materially increase sync p50/p99 | `observations.json`, `graphs/q1-segment-sync.svg` |
| E3 publisher A/B | **inconclusive**; seed-44 stall in both variants; E3-B-r3 invalid `StaleGeneration` preserved | `REPORT.md` §3, `graphs/e3-publisher-ab.svg` |
| E6 25 s isolated/mixed | 8/9 off runs without multi-second tail; P4-r3 reproduced Q1/Q2 tail; seed-44 on-run did not reproduce it | `REPORT.md` §4, `graphs/e6-isolated-mixed.svg` |
| Q2 retained history | 9/9 three-voter runs complete/valid; voters equal; state persist/apply dominates; view/FETCH sub-ms; no optimization | `REPORT.md` §5, `q2-observations.json`, `graphs/q2-history-components.svg` |
| Final E5 N1-fanout 25 s | **INCOMPARABLE** by predeclared rule: Rovqet r3 invalid (1 rejected, 499,000/500,000); valid pairs have lower p50, higher p99; no superiority | `REPORT.md` §6, `e5-final-observations.json`, `graphs/e5-final-25s.svg` |
| Candidate optimization | **none selected** in §1–8; no durable boundary change implemented | `REPORT.md` §7 |
| Raw inputs | hash-indexed archive excluding stores/binaries, including Q2 and final E5 | `raw-inputs.tar.xz`, `raw-inputs.sha256`, `raw-inputs.tar.xz.sha256` |
| Historical D-03 verdict | untouched | — |
| Q2 persist decomposition (addendum) | exact-index stages: preimage, sha256, second serialization, clone, write, fsync, rename, dir fsync; userspace bytes exact; 0 containment/order violations | `REPORT.md` §9; `../q2-persistence-2026-12-14/corpus.json` |
| Baseline E7 addendum | 7/9 COMPLETE; H640 seeds 42/43 `ack: OutcomeUnknown` preserved (cursors 758 and 843 of 890) | `REPORT.md` §9.3; `corpus.json` |
| Exact state encoder | **kept**: single serialization, no clone, byte-identical container; persist p50 −15..−17 % at H0/H640 seed 44; encode p50 −23 % H0 | `REPORT.md` §9.4; commit `2399545` |
| Mixed stall addendum | seed 44 reproduced (139 Q1 / 18 Q2 blocked, proposal p99 836 ms); seeds 42/43 preserved nonreproductions; no replication/CPU attribution | `REPORT.md` §9.6; `../q2-persistence-2026-12-14/mixed-generator-stages-seed*.json` |
| NATS idle rerun | **not run**; matched idle needs a new predeclared NATS no-traffic shape | `REPORT.md` §9.5 |
| Matched RF3 Q2 comparison (E9) | 6/6 sides COMPLETE, all 250 measured identities matched; Rovqet PubAck p99 36.0–38.1 ms vs NATS 8.1–8.4 ms (seed 44 NATS 715.8 ms tail); ACK/durability `PARTIAL`, no superiority claim | `REPORT.md` §10; `../q2-rf3-comparison-2026-12-14/` |
| RF3 persistence populations | 602 persists/voter = 300 publications + 300 cACKs + 3 other; 0 class mismatches; persist p50 12.86–15.25 ms, p99 27.74–31.03 ms | `REPORT.md` §10.4; `SUMMARY.json` |
| Write amplification | userspace state 151.96–152.17 MB/voter vs process OS 180.5–182.5 MB/voter (~1.19–1.20× aggregate); per-op/physical UNAVAILABLE | `REPORT.md` §10.5 |
| Local preflight | workspace 451/451 tests; 46 benchmark tests; D-02 evidence PASS; Q2 consumer/publish campaigns PASS; docs PASS | `REPORT.md` §10.6 |
| Exact-head CI | pushed non-force; exact run/job IDs recorded after completion | final handoff |

Limits: one loopback host; no production, capacity, physical-failure, TLS or causal
claim. Preserve the invalid E3 run and the nonreproduced E6 tail as observations.
