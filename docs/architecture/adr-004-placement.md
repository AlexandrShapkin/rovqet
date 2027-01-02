# ADR-004 — Topology placement (M0.1f, provisional exploratory record)

**Status:** PROVISIONAL / EXPLORATORY — M0.1f isolated single-host testkit spike; not a
production placement policy switch and not a claim of H1, VAL-01/TEST-016, production
metadata-consensus qualification or multi-host acceptance.
**Date:** 2027-01-02. **Owner:** M0.1f placement/grouping/scheduler trials.

## Candidates and pinned inputs

- **Candidate A (retained provisionally):** rendezvous (highest-random-weight) hashing of
  node identity and logical partition key; highest score proposes the owner; replica set
  greedily prefers distinct failure domains/racks.
- **Candidate B (tested, not selected):** consistent hash ring with 64 virtual nodes per
  node; clockwise primary; distinct-rack replica preference.
- **Authority boundary:** both candidates only propose desired placement. No algorithm
  mints ownership: committed metadata snapshots are validated and installed through real
  `rovqet-control` `MetadataSnapshot`/`MetadataStore`, and request decisions use the real
  owner-aware `routing::decide` seam; stale epochs redirect/refresh, forwarding is bounded
  to one hop, revision regression is rejected, expired leases fail closed.
- **Isolation:** testkit-only `crates/testkit/src/m0f/placement.rs` and `m0f-trial` binary
  (SHA-256 `65a8f587fa7478c42b8744f227941eac8e74bb6ffce7bf796985ed48cca4211a`); no broker
  placement or metadata-consensus code changed.
- **Frozen inputs:** `benchmarks/m0f-profiles.json` (SHA-256
  `89ac16c7eb5989a9a5ad80702990bb4a74e373f32ec4445f96046b7f6b68f55b`),
  `benchmarks/m0f-passport.json` attempt 5/campaign_version 5, and frozen methodology
  `docs/architecture/17-m0-evaluation-methodology.md` (ADR-004 rule, hash pinned; not
  edited). Frozen thresholds/holdouts/prior evidence untouched.
- **Attempt provenance:** attempts 1–4 preserved separately and never pooled (oracle
  reporting, scheduler wall-clock/preemption, constant-gap trace, report-only corrections
  described in `benchmarks/m0f-passport.json`); attempt 5 copies attempt 4 raw
  measurements unchanged and is canonical.
- **Raw evidence:** `benchmarks/evidence/m0.1f-m0c/` — 60 placement runs (6 profiles × 2
  candidates × 5 paired blocks, seeds 42–46): uniform placement, hot-key skew, metadata
  mutations at 1/10/100 ops/s over 1s real pacing, and stale-map forwarding. Raw JSONL
  journals, exact commands, snapshots/routing decisions, all per-block metrics and
  sealed checksums are retained; independent oracle recomputes every owner, epoch,
  replica/rack set, churn count, neighbor violation and routing decision.

## Measured effects (attempt 5 raw from attempt 4; five paired blocks)

| Profile | Measured outcome (`rendezvous` vs `consistent_ring`) |
|---|---|
| Uniform placement (256 partitions, 5 nodes/3 racks, 3 replicas) | owner-count imbalance max−min per block 15 vs 14; rack coverage 100% both; 1024 requests each; route p99 5.54–6.33 µs vs 6.12–8.21 µs |
| Hot-key skew (80% requests to one logical partition) | hot owner request share 1.0 both (824/1024 hot requests); route p99 within uniform range; placement cannot split a single hot logical partition |
| Metadata churn 1 op/s (128 partitions, 1s, 1 mutation/block) | total changed owners 22 vs 21; metadata install sum 120–188 µs vs 119–194 µs; all snapshot installs/guards pass |
| Metadata churn 10 ops/s (1s, 10 mutations/block) | total changed 234 vs 242; install sum 1.49–2.14 ms vs 1.64–1.86 ms; install p99 212–326 µs vs 191–233 µs |
| Metadata churn 100 ops/s (1s, 100 mutations/block) | total changed 2360 vs 2490; install sum 15.9–19.0 ms vs 16.7–17.7 ms; install p99 236–319 µs vs 257–302 µs |
| Stale-map forwarding (8 membership transitions, 64 requests/transition) | 256 stale-epoch requests/run both; all redirects refreshed once and served with ≤1 forward; already-forwarded non-owner rejected; zero ownership loops; route p99 5.54–6.71 µs vs 6.12–6.99 µs |

- Hard invariants passed for every run of both candidates: committed snapshots validate
  with one owner per partition (no dual ownership); old revisions rejected with
  `RevisionRegression`; stale expected epochs returned `StaleEpoch` and refreshed once;
  already-forwarded non-owner request returned `ForwardHopExceeded`; expired lease returned
  `ExpiredAuthority`; neighbor-isolation violations were zero on every membership mutation;
  replica sets covered all three distinct racks in every partition; independent oracle
  reproduced all owner/epoch/churn/request fields. Qualification: both 30/30 PASS.
- Churn evidence is mixed: ring has lower changes at 1 op/s (21 vs 22) and slightly lower
  uniform owner imbalance (14 vs 15), but rendezvous has lower cumulative churn at 10/100
  ops/s (234 vs 242, 2360 vs 2490) and lower route p99 in most blocks. Per the predeclared
  rule, strict lower cumulative churn in every paired block and no owner-imbalance
  regression did not hold for consistent_ring, so the simplest stable reference is
  retained.
- Hot-key skew is observed to concentrate requests on the hot partition's owner for both
  candidates (placement assigns a logical partition to one owner). Placement does not
  balance a single hot key; quotas/neighbor isolation remain required per FR-STO-010.
- Full per-block values, install latencies and oracle-recomputed queries are in
  `summary.json`/`runs/`.

## Decision and operational outcome

Under the frozen ADR-004 rule, **retain rendezvous hashing as the simplest stable desired
placement reference**; consistent-ring remains a tested candidate only. Both proposals
stay subordinate to coordinated metadata membership/epochs and fencing; no stale-ownership
loop or dual-owner acceptance was observed. No production placement code, metadata
consensus or listener changed empirically; this is a provisional research recommendation.

## Limitations and explicit NOT_RUN / UNKNOWN

- Isolated single-host in-process membership mutation loop with real snapshot
  validation/install and routing seam, not a multi-node metadata Raft network campaign;
  network partitions, multi-host clocks, joint membership changes, migration catch-up,
  admin repair and production mTLS/auth are `NOT_RUN`.
- Hot single-key load balancing is `UNSUPPORTED` by placement; per-partition quotas and
  isolation must handle hot partitions (no claim of neighbor SLO isolation beyond route/
  metadata neighbor preservation).
- No H1/multi-host, production identity/JWT/ACL, VAL-01/TEST-016 or held-out capacity-model
  validation; frozen methodology/thresholds/holdouts untouched.
- Attempts 1–4 preserved separately as invalid measurement/reporting evidence and never
  pooled; attempt 5 copies attempt 4 raw measurements after report-only correction.

## M5 recheck criteria

Re-evaluate on H1/multi-host with metadata Raft churn at 1/10/100 ops/s, node join/leave/
replace/drain, rack-aware failure domains, network partitions/clock skew, real migration
catch-up and fencing transitions; verify convergence bounds, stale-map redirect latency,
no dual ownership, neighbor isolation and metadata consensus cost with production
auth/mTLS. Revisit ring-vs-rendezvous if a fresh, reproducible paired advantage appears
without weakening fencing or increasing churn; otherwise keep the simpler rendezvous
reference and test partition quotas for hot keys.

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
