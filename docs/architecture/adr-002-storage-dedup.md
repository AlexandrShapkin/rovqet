# ADR-002 — Storage/KV/dedup (M0.1e, provisional record)

**Status:** PROVISIONAL / EXPLORATORY — M0.1e isolated single-host storage spike; not a
production default switch and not a claim of H1, PERF/VAL-01, TEST-016, power-loss or
migration acceptance.
**Date:** 2027-01-02. **Owner:** M0.1e storage/dedup decision.

## Candidates and pinned inputs

- **Candidate A (retained reference default; selected provisionally):** existing
  append-only segmented WAL (`crates/wal`, v1 format) with bounded WAL-derived producer
  high-water and outcome state rebuilt from committed WAL records; no new dependency and
  no production storage change.
- **Candidate B (tested KV candidate; not selected):** `redb =5.0.1` (pure-Rust embedded
  ACID B-tree) in the testkit-only adapter, with `RECORDS`, `DEDUP` and `PRODUCERS`
  tables and `Durability::Immediate` commit. Opened only by `m0e-storage`, never by the
  broker.
- **Conditional candidate C — RocksDB:** `NOT_RUN` with host blocker evidence:
  `pkg-config --exists rocksdb` and `libclang` failed; no system RocksDB headers/libs or
  libclang binding-generation library was present, and a bundled native C++/RocksDB
  build was not accepted for this isolated pure-Rust spike. See `not-run.json`.
- **Optional candidate D — two-tier WAL+redb hybrid:** `NOT_RUN` (optional by chapter 17;
  two-tier is not mandatory and no candidate demonstrated a need before measurement).
- **Isolation:** testkit-only `crates/testkit/src/m0e.rs` and `m0e-storage` binary
  (`target/release/m0e-storage` SHA-256
  `c1da15dda961708179a4e24da9e62eb0c8a72a7bf2c79c6850b7ed272c788ac1`); no broker
  storage, protocol, listener or production dependency changed. The binary is pinned in
  `benchmarks/m0e-passport.json`.
- **Frozen campaign inputs:** `benchmarks/m0e-profiles.json` and
  `benchmarks/m0e-passport.json` (`FROZEN_BEFORE_COMPARATIVE_MEASUREMENTS`, attempt 3,
  100 planned runs). Frozen method: `docs/architecture/17-m0-evaluation-methodology.md`
  ADR-002 rule; `docs/architecture/06-q1-storage.md`; `benchmarks/capacity-model-v1.json`
  and held-out points were not modified.
- **Attempt provenance:** attempt 1 (`benchmarks/evidence/m0.1e-storage-attempt1`) is
  preserved separately as invalid packaging evidence because the evidence copy of
  `profiles.json` was re-serialized and failed the frozen-file hash check. Attempt 2
  (`benchmarks/evidence/m0.1e-storage-attempt2`) is preserved separately because
  `oracle.summarize_metrics` omitted per-candidate aggregate blocks from `summary.json`.
  Canonical attempt 3 fixes only byte copying, aggregate/report generation and preserves
  the same profiles, trace, binary and decision rule; prior attempts are never pooled.
- **Raw evidence:** `benchmarks/evidence/m0.1e-storage/` (independent Python oracle
  `benchmarks/m0e_oracle.py`, ledger `summary.json`/`verdicts.json`, per-run raw events,
  lookup journals, recovered identities, external ACK journals, process/IO/RSS metrics,
  exact commands and sealed manifest/checksums). Disk-backed ext4 scratch under
  `/var/tmp/rovqet-m0e-work` was used and removed; `/tmp` is tmpfs on this host and was
  not used for fsync/write evidence.

## Profiles, order and workload semantics

The frozen passport predeclares ten profiles × five paired blocks (seeds 42–46) × two
candidates = **100 runs** in frozen order with alternating candidate order per
`(profile_index + block) % 2`, fresh processes and fresh storage per run:

- Cardinality: `cardinality-64`, `cardinality-512`, `cardinality-4096` (4,096 messages,
  256 B, batch 64, 1,024 deterministic dedup probes).
- Flush/group commit: `flush-batch-1`, `flush-batch-16`, `flush-batch-64` (256 messages,
  256 B, identical total work).
- Maintenance/recovery: `maintenance` (1,024 messages, 512 B, batch 32, forced WAL
  segment rotation via 256 KiB max segment, redb `compact(Balanced)`, file-copy
  snapshot/restore in a fresh process).
- Crash: `crash-before-commit`, `crash-after-commit-before-ack`, `crash-after-ack`
  (96 messages, batch 8, barrier batch 5; SIGKILL while child blocks at a barrier;
  external fsynced ACK journal outside storage).

All candidates execute the same deterministic M0.1b payload/trace identities and the
same duplicate/conflict/gap/fenced lookup probes. WAL-derived lookup reads bounded
in-memory producer/outcome state; redb lookup reads on-disk B-tree tables inside a read
or write transaction. Rediscovered state is validated in a fresh process against exact
expected records, pair/outcome binding, recovered offsets and dedup probes.

## Measured effects (per-run nearest-rank; raw blocks retained; no percentile averaging)

Representative canonical-attempt values (ranges/medians across five blocks; full
per-block values and raw journals are in `summary.json`/`runs/`):

| Criterion | `wal_derived` | `redb` 5.0.1 | Observation |
|---|---|---|---|
| Dedup probe p99, cardinality 4096 | 0.92–1.83 µs | 6.65–9.33 µs | redb slower in all 5 blocks (delta +5.60 to +7.49 µs) |
| Recovery scan, cardinality 4096 | 118–138 ms | 51.6–59.5 ms | redb scans faster |
| Recovery open+integrity+scan, card. 4096 | 163–189 ms | 60.6–69.4 ms | redb total recovery faster |
| Stored bytes / write amp, card. 4096 | 1,892,522 B / 1.805× | 4,345,856 B / 4.145× | redb CoW/table overhead higher |
| `/proc/self/io` write bytes, card. 4096 | 3,465,216 B | 6,561,792 B | redb higher write bytes |
| Peak RSS workload / recovery, card. 4096 | 4,504–4,592 / 5,140–5,224 kB | 6,268–6,552 / 11,732–11,816 kB | redb higher memory in all blocks |
| Flush durable-commit p99 medians (batch 1/16/64) | 46.9 / 27.4 / 7.3 ms | 2.45 / 15.4 / 2.6 ms | group-commit behavior differs; raw per-block values retained |
| Maintenance stored bytes | 735,612 B | 1,032,192 B | redb still larger after compaction |
| Compaction | UNSUPPORTED (no API; segment rotation measured) | Balanced compact 27.6–31.6 ms | WAL reference has no in-place compaction/deletion |
| Snapshot copy + fresh-process restore | 2.1–3.1 ms copy; 61.6–200.1 ms restore | 1.5–1.9 ms copy; 25.1–75.9 ms restore | redb snapshot/restore faster |
| Crash windows (30 runs) | 15/15 PASS | 15/15 PASS | exact 40/48-message prefixes and ACK journals matched; recovery probe p99 1.9–7.2 µs WAL vs 19.9–63.0 µs redb |

WAL durable barriers include segment sync, manifest temp sync/rename and directory sync
per batch; redb uses `Durability::Immediate` per transaction. redb file size grows on
open/close/integrity check; final stored bytes are measured after process close and
after compact without fabricating equality. The independent oracle recomputed all
counts, identities, offsets, lookup results, commit/recovery quantiles, IO deltas,
ACK-journal consistency and verdicts from raw JSONL; adapter summary counters were not
trusted. All 100 runs passed; both candidates qualified.

## Decision and operational outcome

**Chosen under the frozen ADR-002 rule: retain the simpler existing WAL-derived
reference; do not adopt redb as production storage.** Both candidates passed crash,
ordering and dedup semantics. redb's clear advantages in recovery scan/total and
snapshot/restore do not offset its consistent regressions in high-cardinality dedup
lookup tail (slower in all five paired blocks), workload/recovery memory, stored bytes
and write amplification across all workload profiles, plus a new dependency and
persisted-format migration burden. Ties/mixed evidence prefer the simpler WAL-derived
reference, which also retains the existing Q1 actor/WAL evidence base. redb remains a
tested experimental candidate only; no production dependency or listener changed.
RocksDB remains `NOT_RUN` (conditional native dependency unavailable); optional hybrid
not required. This is a provisional research recommendation and is not a production
storage certification.

## Applicable existing reference checks

The retained WAL-derived reference keeps its existing focused fixtures; executed during
this task: `cargo test -p rovqet-wal --locked` (2 unit + 29 storage tests passed),
`cargo test -p rovqet-durable --test producer_model --test timed_dedup --test terminal
--locked` (2 + 4 + 7 passed), testkit M0.1e tests (5 passed), focused Python oracle tests
(9 passed) and full benchmark unittest discovery (123 passed). Full Q1
durability/terminal scripts were not re-run here and no new Q1/Q2 behavior is claimed;
redb has not been ported to the TEST-011/015 consumer/terminal fixtures because it was
not accepted.

## Limitations and explicit NOT_RUN / UNSUPPORTED

- **RocksDB — NOT_RUN:** conditional on acceptable native dependency; host has no
  `pkg-config` RocksDB package, no system `librocksdb`, and no libclang binding library;
  bundled native C++ build not accepted for this isolated pure-Rust spike.
- **Two-tier WAL+redb hybrid — NOT_RUN:** optional by chapter 17; not mandatory and no
  pre-measurement need.
- **Physical power-cut / hardware flush honesty — NOT_RUN:** deterministic SIGKILL
  process crash and existing WAL fault fixtures only; no power controller/hardware proof.
- **WAL in-place compaction/deletion — UNSUPPORTED:** current append-only WAL exposes no
  compaction API; forced rotation, recovery and file-copy snapshot/restore measured.
- **H1/multi-host, separate generator, soak, production identity/mTLS/JWT/ACL,
  VAL-01/TEST-016 and held-out V1–V5 — NOT_RUN/UNKNOWN:** exploratory single-host only;
  held-out capacity model untouched.
- **redb migration/TEST-011/015 integration — NOT_RUN:** only applicable if redb were
  selected; it was not. Spike dedup outcome content uses SHA-256 + message_id rather
  than full production B-03 canonical fixture acceptance; existing WAL B-03/B-05/B-06
  tests remain the reference evidence.
- **Snapshots:** measured as closed storage file-copy + fresh-process recovery, not an
  engine-native backup API or crash-during-copy campaign.

## Reproduce and verify

```sh
cargo build --release -p rovqet-testkit --bin m0e-storage --locked
python3 benchmarks/run_m0e_storage.py \
  --evidence-dir benchmarks/evidence/m0.1e-storage \
  --profiles benchmarks/m0e-profiles.json \
  --passport benchmarks/m0e-passport.json \
  --binary target/release/m0e-storage
python3 benchmarks/m0e_oracle.py verify --evidence-dir benchmarks/evidence/m0.1e-storage
python3 -m unittest benchmarks.test_m0e_storage -v
cargo test -p rovqet-testkit --lib m0e --locked
```
