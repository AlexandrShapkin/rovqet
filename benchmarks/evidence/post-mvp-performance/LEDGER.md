# Post-MVP performance diagnostic ledger — 2026-12-14

| Item | Status | Evidence |
| --- | --- | --- |
| Source pin | clean `8581de3` (only `.serena/` untracked) | `REPORT.md` § Binaries |
| Q1 sync boundary | documented: all segments + manifest + dir barrier | `REPORT.md` §1; `POST-MVP-PERFORMANCE-PLAN.md` §1 |
| E2/E4 segment count | **falsifier fired**: 1→64 clean segments did not materially increase sync p50/p99 | `observations.json`, `graphs/q1-segment-sync.svg` |
| E3 publisher A/B | **inconclusive**; seed-44 stall in both variants; E3-B-r3 invalid `StaleGeneration` preserved | `REPORT.md` §3, `graphs/e3-publisher-ab.svg` |
| E6 25 s isolated/mixed | 8/9 off runs without multi-second tail; P4-r3 reproduced Q1/Q2 tail; seed-44 on-run did not reproduce it | `REPORT.md` §4, `graphs/e6-isolated-mixed.svg` |
| E5 N1-fanout | all 6 sides complete/valid, 60,000/60,000 deliveries; Rovqet p50 lower, p99 higher; semantics differ | `REPORT.md` §5, `graphs/e5-nats-fanout.svg` |
| Candidate optimization | **none selected**; no durable boundary change implemented | `REPORT.md` §6 |
| Raw inputs | hash-indexed archive excluding stores/binaries | `raw-inputs.tar.xz`, `raw-inputs.sha256`, `raw-inputs.tar.xz.sha256` |
| Historical D-03 verdict | untouched | — |

Limits: one loopback host; no production, capacity, physical-failure, TLS or causal
claim. Preserve the invalid E3 run and the nonreproduced E6 tail as observations.
