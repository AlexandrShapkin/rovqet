# ADR-005 — Durable-shard sizing and grouping (M0.1f, provisional exploratory record)

**Status:** PROVISIONAL / EXPLORATORY — M0.1f isolated single-host testkit spike; not a
production shard-grouping switch and not a claim of H1, FR-STO-010 final qualification,
VAL-01/TEST-016, power loss or multi-host acceptance.
**Date:** 2027-01-02. **Owner:** M0.1f placement/grouping/scheduler trials.

## Candidates and pinned inputs

Q1 local WAL grouping and Q2 Raft-shard grouping are evaluated separately; Q1 never pays
Raft/quorum cost.

- **Q1 candidates (testkit-only shared-physical-WAL adapter over real `rovqet-wal`):**
  16 logical partitions total in 3 shard granularities: `q1-g1` = 16 WALs (1
  partition/WAL), `q1-g4` = 4 WALs (4 partitions/WAL), `q1-g16` = 1 WAL (16
  partitions/WAL). Records encode per-partition logical offsets and a testkit retention
  sidecar; real `Wal::open`/append/`sync`/recovery on ext4 `/var/tmp` scratch are used.
- **Q2 candidates (real `rovqet-consensus` OpenRaft RF=3 groups, loopback transport):**
  4 logical partitions total: `q2-g1` = 4 groups/node-equivalent (1 partition/group; 12
  in-process voters), `q2-g2` = 2 groups (2 partitions/group; 6 voters), `q2-g4` = 1
  group (4 partitions/group; 3 voters). Each group commits real Q2 publications through
  majority Raft and durable state machines; catch-up/snapshot profile stops and restarts
  a follower after snapshot, then waits for caught-up applied prefix/state agreement.
- **Isolation:** testkit-only `crates/testkit/src/m0f/grouping.rs` + `m0f-trial` binary
  (SHA-256 `65a8f587fa7478c42b8744f227941eac8e74bb6ffce7bf796985ed48cca4211a`); no broker
  storage, listener, grouping or consensus behavior changed. `rovqet-wal` and
  `rovqet-consensus` are used as existing crates.
- **Frozen inputs:** `benchmarks/m0f-profiles.json` (SHA-256
  `89ac16c7eb5989a9a5ad80702990bb4a74e373f32ec4445f96046b7f6b68f55b`),
  `benchmarks/m0f-passport.json` attempt 5/campaign_version 5; frozen methodology
  `docs/architecture/17-m0-evaluation-methodology.md` ADR-005 rule (hash pinned; not
  edited). Frozen thresholds/holdouts/prior evidence untouched.
- **Attempt provenance:** attempts 1–4 preserved separately and never pooled (oracle
  reporting, scheduler wall-clock/preemption, constant-gap trace and report-only
  corrections recorded in passport); attempt 5 copies attempt 4 raw measurements
  unchanged and is canonical.
- **Raw evidence:** `benchmarks/evidence/m0.1f-m0c/` — 45 Q1 runs (3 profiles × 3
  candidates × 5 paired blocks) plus fresh-process `q1-recover` verification for the
  recovery/retention profile, and 45 Q2 runs (3 profiles × 3 candidates × 5 paired
  blocks). Raw JSONL journals, per-group sync/recovery/catch-up/voter-state events,
  process IO/CPU/RSS, local CONTROL-probe samples and sealed checksums are retained;
  independent oracle recomputes all counts, logical offsets, digests, sync/recovery,
  voter-state agreement and metrics.

## Measured effects (attempt 5 raw from attempt 4; five paired blocks; nearest-rank)

### Q1 local WAL grouping (16 logical partitions; 64 uniform messages / 80 hot-profile messages)

| Candidate | Shard groups | Fsyncs uniform profile | Cold-partition p99 (hot profile) median / range | Recovery total (open+scan all groups) median / range | Stored bytes / write amp (uniform) | Recovery scan per-group p99 range |
|---|---|---|---|---|---|---|
| `q1-g1` | 16 | 64 | 4.38 ms / 3.87–6.60 ms | 17.03 ms / 16.24–19.87 ms | 13,492 B / 3.293× | 81–141 µs |
| `q1-g4` | 4 | 16 | 4.33 ms / 3.67–4.70 ms | 5.42 ms / 5.23–5.90 ms | 11,452 B / 2.795× | 232–289 µs |
| `q1-g16` | 1 | 4 | 3.79 ms / 3.16–4.50 ms | 2.42 ms / 2.21–2.76 ms | 10,942 B / 2.671× | 836–1004 µs |

- All 45 Q1 runs PASS with exact per-partition logical offsets, exact message/payload
  digests, independent retention floor isolation (expiring partition 0 to offset 2 left
  all other floors unchanged and did not reuse offsets), fresh-process recovery exact,
  fsync count equal to touched physical WALs per round, and metadata snapshot validation/
  install/grouping mapping exact.
- Aggregation reduces files, fsync calls (64→16→4), stored bytes/write amplification and
  total recovery time while cold-partition p99 remains within the predeclared 2× median
  isolation budget; `q1-g16` is chosen as the largest passing group size (fewest WALs).
  Per-group scan p99 rises with records in one WAL (open per record), while total
  node recovery falls; retention physical deletion is unsupported in the current WAL
  (logical retention only).
- Metadata snapshot install for 16 placements with shard mapping varies ~4.2–9.6 µs
  across candidates/blocks (not a bottleneck at this scale). Local CONTROL-priority
  thread-channel probe p99 ranges ~35–377 µs (`q1-g1`) vs ~35–87 µs (`q1-g16` uniform),
  explicitly a local scheduling probe, not broker wire CONTROL.
- Q1 never uses Raft/quorum commits by construction; no Raft overhead is paid.

### Q2 RF=3 Raft-shard grouping (4 logical partitions)

| Candidate | Groups / voters | Cold-partition p99 median / range | Catch-up median / range | Stored bytes / write amp | Commit p99 range | Startup RSS delta median / range |
|---|---|---|---|---|---|---|
| `q2-g1` | 4 / 12 | 12.21 ms / 10.65–139.52 ms | 1.105 s / 0.509–1.393 s | ~80.5 KB / ~104.8× | 98.3–163.7 ms | 3476 / 3192–3732 kB |
| `q2-g2` | 2 / 6 | 11.81 ms / 11.42–95.94 ms | 1.398 s / 1.100–1.405 s | 67.2–78.1 KB / 87.5–101.7× | 93.6–459.7 ms | 2888 / 2768–2956 kB |
| `q2-g4` | 1 / 3 | 17.02 ms / 16.55–19.50 ms | 1.410 s / 1.393–1.475 s | ~60.8 KB / ~79.2× | 20.2–503.8 ms | 2780 / 2456–2972 kB |

- All 45 Q2 runs PASS: every publish returned committed logical offsets in sequence with
  no duplicates; independent oracle verified payload digests, sequence/offset accounting
  and group mapping; all RF=3 voters agreed on applied prefix/revision/partition counts
  and chain digests; catch-up runs restarted a follower after snapshot and observed
  caught-up applied index/state; shutdown/metadata counts exact.
- `q2-g4` lowers shard groups/voters (4→1 groups, 12→3 voters), stored bytes/write
  amplification (~80.5→60.8 KB, ~104.8×→79.2×) and startup RSS (~3476→2780 kB median) at
  its best, while median cold-partition p99 (17.02 ms) and median catch-up (1.410 s)
  remain within the predeclared 2× median isolation budget (cold stable; catch-up bimodal
  0.5–1.5 s across blocks, noted as host/consensus uncertainty). Under the frozen ADR-005
  rule the largest passing aggregation `q2-g4` (4 logical partitions per Raft shard group;
  1 shard group per node-equivalent in this 4-partition trial) is retained provisionally.
- Per-group fsync calls are not instrumented in the consensus adapter: `UNKNOWN`; commit
  tail latency, stored/write bytes, IO deltas, voter count and recovery/catch-up timing are
  measured. The local CONTROL-probe p99 range is ~115–487 µs across Q2 runs (again a
  local scheduling probe, not on-wire CONTROL).
- Metadata snapshot validate/install for 4 placements with shard mapping is ~1.6–2.8 µs.
  Metadata churn at 1/10/100 ops/s is measured separately in ADR-004 (real control metadata
  validation/install); grouping reduces only shard group count/voter overhead, not logical
  partition placement count.

## Decision and operational outcome

Under the frozen ADR-005 rule:

- **Q1:** retain local WAL grouping at **16 logical partitions per physical WAL shard**
  (`q1-g16`) for this 16-partition scale; Q1 remains local WAL only and never pays Raft.
- **Q2:** retain aggregation at **4 logical partitions per RF=3 Raft shard group**
  (`q2-g4`) for this 4-partition scale, subject to M5 recheck of hot-neighbor CONTROL p99,
  catch-up variance and per-group fsync; the measured isolation budgets and Pareto
  frontier are recorded above and in `summary.json`.
- No production storage/grouping code or dependency changed. These are exploratory
  recommendations from an isolated testkit spike, not final group-size thresholds.

## Limitations and explicit NOT_RUN / UNKNOWN

- Isolated single-host loopback spike; Q2 runs all voters in-process, no multi-host
  failure domains, physical network partitions, hardware power loss or production mTLS/
  auth; per-group fsync call count `UNKNOWN`; catch-up/commit tails show host/consensus
  bimodality and outliers (reported per block, never averaged).
- Q1 shared-WAL grouping uses a testkit-only adapter over the existing single-partition
  WAL format; production shared-shard storage migration, physical WAL segment deletion/
  compaction (`UNSUPPORTED`), snapshot copy at scale, DLQ/cursor/terminal-retention
  interactions and full FR-STO-010/TEST-012 isolation fixtures are `NOT_RUN`.
- Q2 4-partition trial is far below production partition counts/tenants; hot-neighbor
  CONTROL p99 uses a local thread probe, not broker network path; full FR-STO-010/REL
  isolation, RF=5, multi-host recovery and snapshot transfer are `NOT_RUN`.
- No H1/soak/VAL-01/TEST-016/held-out V1–V5 validation; frozen methodology/thresholds/
  holdouts untouched. Attempts 1–4 are preserved separately as invalid measurement/
  reporting evidence and never pooled; attempt 5 copies attempt 4 raw measurements after
  report-only correction.

## M5 recheck criteria

Re-run on H1/multi-host with production auth/mTLS, real independent failure domains,
larger partition/tenant counts, hot-neighbor CONTROL network path, RF=3/5, disk fault/
power-cut and snapshot/migration fixtures; measure per-group CPU/RAM/timers/fsync, hot
partition p99, recovery/catch-up/snapshot tails, retention/tenant isolation and metadata
churn. Recheck Q1/Q2 grouping ranges against the 2× exploratory isolation budget and
Pareto frontier; split hot partitions when isolation budgets fail and do not pay Raft
overhead for Q1. Any threshold/rule change requires a versioned method and fresh
holdouts.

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
