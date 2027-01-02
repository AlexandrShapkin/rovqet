# M0.1e storage and dedup spike report

**Status:** EXPLORATORY / isolated single-host spike. No production storage or
listener behavior changed; no H1/PERF/VAL-01/TEST-016 acceptance is claimed.
**Campaign:** `m0.1e-storage` — 100 planned/attempted runs,
100 PASS, 0 FAIL.

## Frozen inputs and method

- Frozen methodology: `docs/architecture/17-m0-evaluation-methodology.md` (ADR-002 rule).
- Frozen profiles: `benchmarks/m0e-profiles.json`; passport: `benchmarks/m0e-passport.json`
  (`FROZEN_BEFORE_COMPARATIVE_MEASUREMENTS`, attempt 3, campaign_version 3).
- Previous attempts `benchmarks/evidence/m0.1e-storage-attempt1` (evidence profile bytes
  re-serialized instead of copied verbatim) and
  `benchmarks/evidence/m0.1e-storage-attempt2` (per-candidate aggregate omitted from
  `summary.json`) are preserved separately as invalid packaging/reporting evidence and are
  never pooled with this corrected attempt; measured profiles, trace, binary, raw run
  journals and decision rule are unchanged.
- Testkit-only binary: `crates/testkit/src/bin/m0e-storage.rs` + `crates/testkit/src/m0e.rs`.
- Candidates executed: `wal_derived` (existing append-only WAL with bounded WAL-derived
  producer/outcome state) and `redb` (pure-Rust embedded KV candidate, redb 5.0.1).
- RocksDB: conditional native-dependency candidate, `NOT_RUN` with recorded blocker;
  optional two-tier hybrid: `NOT_RUN` (not mandatory).
- Workloads: identical deterministic traces across candidates for producer cardinality
  (64/512/4096), flush batch sizes (1/16/64), maintenance/rotation+compaction+
  snapshot/restore, and crash windows (`before_commit`, `after_commit_before_ack`,
  `after_ack`) with a separate external ACK journal and independent Python oracle.
- Every run is a fresh process and disposable disk-backed scratch directory under
  `/var/tmp/rovqet-m0e-work` (ext4; `/tmp` is tmpfs here and unsuitable for fsync evidence);
  five paired blocks use seeds 42–46.

## Environment

- Git HEAD at campaign start: `aacaaacee508ecd7484d1b6910956859908313d5` (dirty=False).
- Host: 8 logical CPUs, AMD Ryzen 5 PRO 2500U w/ Radeon Vega Mobile Gfx,
  memory total 15204452 kB, platform `Linux-7.3.11-zen1-2-zen-x86_64-with-glibc2.44`.
- Scratch mount: `ext4` on `/dev/nvme0n1p2`;
  loadavg before: `7.44 5.03 4.34 5/1474 128340`.
- Binary SHA-256: `c1da15dda961708179a4e24da9e62eb0c8a72a7bf2c79c6850b7ed272c788ac1`.

## Independent measurements (per-run nearest-rank; per-block values)

No percentile averaging: each block value below comes from that run's raw journal;
ranges list the five block p99/single values. Commit timings include the explicit
durability barrier per batch (WAL `sync()` vs redb durable commit).

### cardinality-64

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 0.8, 0.7, 0.8, 0.7, 1.0 | 85.544, 89.043, 89.436, 89.137, 89.448 | 120.682, 115.790, 120.101, 119.401, 119.443 | 4248/5080, 4360/4996, 4308/4836, 4312/5120, 4252/4972 | 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x) |
| `redb` | 5/5 | 8.0, 9.5, 9.5, 8.4, 8.8 | 90.745, 180.383, 166.822, 97.011, 176.831 | 49.695, 55.374, 55.127, 52.864, 51.120 | 6500/11608, 6596/11640, 6808/11668, 6580/11640, 6740/11612 | 4452352 B (4.246x), 4452352 B (4.246x), 4452352 B (4.246x), 4452352 B (4.246x), 4452352 B (4.246x) |

### cardinality-512

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 1.2, 0.9, 1.3, 0.9, 1.1 | 90.570, 91.133, 134.770, 89.803, 201.828 | 118.529, 117.908, 120.962, 123.176, 122.959 | 4452/5188, 4816/5124, 4524/5188, 4624/5140, 4512/5168 | 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x) |
| `redb` | 5/5 | 8.2, 16.0, 6.9, 15.1, 7.4 | 88.931, 90.115, 86.389, 89.952, 86.069 | 58.438, 53.477, 50.657, 53.391, 58.335 | 6188/11572, 6268/11288, 6304/11216, 6208/11548, 6364/11476 | 4370432 B (4.168x), 4370432 B (4.168x), 4370432 B (4.168x), 4370432 B (4.168x), 4370432 B (4.168x) |

### cardinality-4096

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 0.9, 1.8, 1.1, 0.9, 1.2 | 90.107, 89.815, 91.569, 226.324, 224.147 | 118.743, 126.592, 118.052, 126.858, 137.779 | 4508/5224, 4504/5140, 4516/5164, 4592/5224, 4588/5192 | 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x) |
| `redb` | 5/5 | 7.8, 9.3, 6.7, 7.0, 8.1 | 87.369, 86.188, 87.401, 88.302, 87.668 | 58.319, 51.547, 59.468, 55.795, 55.043 | 6364/11816, 6552/11736, 6292/11732, 6268/11756, 6288/11756 | 4345856 B (4.145x), 4345856 B (4.145x), 4345856 B (4.145x), 4345856 B (4.145x), 4345856 B (4.145x) |

### flush-batch-1

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 1.3, 1.0, 1.1, 0.8, 0.8 | 5.103, 46.928, 47.346, 47.316, 4.763 | 7.377, 7.635, 9.385, 7.924, 8.999 | 3164/3212, 3132/3248, 3176/3176, 3160/3228, 3172/3192 | 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x) |
| `redb` | 5/5 | 12.7, 24.8, 16.8, 17.1, 18.9 | 2.453, 3.637, 2.042, 2.362, 45.541 | 2.915, 3.297, 3.074, 2.933, 2.817 | 4212/4332, 4172/4364, 4152/4368, 4224/4360, 4216/4376 | 278528 B (4.250x), 278528 B (4.250x), 278528 B (4.250x), 278528 B (4.250x), 278528 B (4.250x) |

### flush-batch-16

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 1.2, 1.2, 0.6, 0.6, 0.7 | 26.103, 27.439, 27.239, 180.985, 43.034 | 7.411, 7.290, 7.676, 8.028, 7.153 | 3100/3256, 3192/3236, 3160/3268, 3160/3256, 3136/3244 | 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x) |
| `redb` | 5/5 | 21.4, 5.3, 24.0, 7.6, 5.5 | 15.005, 15.876, 15.276, 15.423, 31.757 | 3.167, 3.933, 3.825, 3.627, 3.108 | 4172/4384, 4208/4324, 4204/4276, 4192/4268, 4152/4368 | 282624 B (4.312x), 282624 B (4.312x), 282624 B (4.312x), 282624 B (4.312x), 282624 B (4.312x) |

### flush-batch-64

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 0.5, 0.6, 0.4, 0.7, 0.5 | 37.336, 36.600, 7.289, 6.430, 5.761 | 7.570, 9.186, 7.693, 9.146, 7.469 | 3172/3280, 3220/3248, 3200/3268, 3192/3176, 3124/3272 | 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x) |
| `redb` | 5/5 | 24.0, 7.6, 18.7, 6.2, 7.3 | 16.151, 3.993, 1.951, 2.554, 2.569 | 4.612, 3.145, 3.285, 2.798, 2.958 | 4204/4384, 4236/4356, 4220/4284, 4188/4364, 4200/4352 | 278528 B (4.250x), 278528 B (4.250x), 278528 B (4.250x), 278528 B (4.250x), 278528 B (4.250x) |

### maintenance

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 1.2, 1.5, 0.8, 0.9, 0.8 | 47.698, 88.908, 47.433, 91.005, 47.120 | 34.612, 33.919, 35.240, 35.870, 35.956 | 3360/3808, 3284/3792, 3228/3788, 3308/3784, 3308/3780 | 735612 B (1.403x), 735612 B (1.403x), 735612 B (1.403x), 735612 B (1.403x), 735612 B (1.403x) |
| `redb` | 5/5 | 7.9, 6.5, 7.0, 10.7, 10.8 | 86.887, 88.663, 130.555, 87.474, 220.642 | 16.838, 20.851, 21.034, 17.583, 19.447 | 4872/6540, 4860/6456, 4868/6524, 4852/6492, 4840/6456 | 1032192 B (1.969x), 1032192 B (1.969x), 1032192 B (1.969x), 1032192 B (1.969x), 1032192 B (1.969x) |

### crash-before-commit

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | N/A, N/A, N/A, N/A, N/A | N/A, N/A, N/A, N/A, N/A | 1.183, 1.195, 1.184, 1.183, 1.276 | N/A/3112, N/A/3044, N/A/3092, N/A/3060, N/A/3108 | 18650 B, 18650 B, 18650 B, 18650 B, 18650 B |
| `redb` | 5/5 | N/A, N/A, N/A, N/A, N/A | N/A, N/A, N/A, N/A, N/A | 0.597, 0.552, 0.655, 0.689, 0.654 | N/A/3976, N/A/3948, N/A/3952, N/A/3976, N/A/3904 | 143360 B, 143360 B, 143360 B, 143360 B, 143360 B |

### crash-after-commit-before-ack

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | N/A, N/A, N/A, N/A, N/A | N/A, N/A, N/A, N/A, N/A | 1.409, 1.897, 1.459, 1.728, 1.763 | N/A/3000, N/A/3056, N/A/3100, N/A/3080, N/A/3116 | 22346 B, 22346 B, 22346 B, 22346 B, 22346 B |
| `redb` | 5/5 | N/A, N/A, N/A, N/A, N/A | N/A, N/A, N/A, N/A, N/A | 0.666, 0.689, 0.686, 0.689, 0.695 | N/A/3892, N/A/3948, N/A/3932, N/A/3968, N/A/3948 | 143360 B, 143360 B, 143360 B, 143360 B, 143360 B |

### crash-after-ack

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | N/A, N/A, N/A, N/A, N/A | N/A, N/A, N/A, N/A, N/A | 1.455, 1.380, 1.785, 1.453, 1.523 | N/A/3096, N/A/3052, N/A/3004, N/A/3072, N/A/3100 | 22346 B, 22346 B, 22346 B, 22346 B, 22346 B |
| `redb` | 5/5 | N/A, N/A, N/A, N/A, N/A | N/A, N/A, N/A, N/A, N/A | 0.771, 0.638, 0.625, 0.781, 0.780 | N/A/3972, N/A/3980, N/A/3968, N/A/3936, N/A/3824 | 143360 B, 143360 B, 143360 B, 143360 B, 143360 B |

## Summary findings (canonical attempt 3)

- All 100 planned runs passed independent oracle verification; both candidates qualified.
- Dedup probe p99 at cardinality-4096: `wal_derived` 0.92-1.83 us vs `redb` 6.65-9.33 us
  across five blocks (redb slower in all five; delta +5.60 to +7.49 us).
- Recovery at cardinality-4096: scan 118-138 ms WAL vs 51.6-59.5 ms redb; total
  open+integrity+scan 163-189 ms WAL vs 60.6-69.4 ms redb.
- Stored bytes/write amplification at cardinality-4096: WAL 1,892,522 B (1.805x) vs
  redb 4,345,856 B (4.145x); `/proc/self/io` write bytes 3,465,216 vs 6,561,792.
- Peak RSS at cardinality-4096: workload 4,504-4,592 kB WAL vs 6,268-6,552 kB redb;
  recovery 5,140-5,224 kB WAL vs 11,732-11,816 kB redb.
- Flush durable commit p99 medians: batch-1 46.9 ms WAL vs 2.45 ms redb; batch-16
  27.4 ms vs 15.4 ms; batch-64 7.3 ms vs 2.6 ms (per-block raw values retained).
- Maintenance: WAL compaction UNSUPPORTED; redb Balanced compact 27.6-31.6 ms; snapshot
  restore (copy+recover) WAL 61.6-200.1 ms vs redb 25.1-75.9 ms; stored bytes WAL
  735,612 B vs redb 1,032,192 B.
- Crash windows `before_commit`, `after_commit_before_ack`, `after_ack`: all 30 runs
  recovered exact expected prefixes (40/48 messages); external ACK journals matched;
  recovery probe p99 WAL 1.9-7.2 us vs redb 19.9-63.0 us.
- Selected `wal_derived` under frozen ADR-002: redb recovery/snapshot-restore advantages
  do not offset slower high-cardinality dedup lookup, higher RSS and higher write
  amplification/storage in consistent paired blocks; the tie/inconclusive preference for
  the simpler WAL-derived reference applies.

## Maintenance, crash and recovery observations

| Candidate | Compaction ms (blocks) | Snapshot copy ms (blocks) | Snapshot restore ms (blocks) | Stored bytes |
|---|---|---|---|---|
| `wal_derived` | UNSUPPORTED, UNSUPPORTED, UNSUPPORTED, UNSUPPORTED, UNSUPPORTED | 3.063, 2.195, 2.057, 2.750, 2.384 | 63.487, 61.590, 123.938, 132.956, 200.121 | 735612, 735612, 735612, 735612, 735612 |
| `redb` | 31.588, 29.491, 31.150, 27.602, 31.363 | 1.567, 1.485, 1.514, 1.630, 1.940 | 72.501, 75.855, 25.605, 25.056, 26.954 | 1032192, 1032192, 1032192, 1032192, 1032192 |

| Crash window | Candidate | Blocks PASS | Expected/recovered messages | Recovery probe p99 us (blocks) | Recovery scan ms (blocks) |
|---|---|---|---|---|---|
| `crash-before-commit` | `wal_derived` | 5/5 | 40, 40, 40, 40, 40 / 40, 40, 40, 40, 40 | 2.8, 2.2, 1.9, 2.3, 2.4 | 1.183, 1.195, 1.184, 1.183, 1.276 |
| `crash-before-commit` | `redb` | 5/5 | 40, 40, 40, 40, 40 / 40, 40, 40, 40, 40 | 42.7, 19.9, 22.0, 22.8, 63.0 | 0.597, 0.552, 0.655, 0.689, 0.654 |
| `crash-after-commit-before-ack` | `wal_derived` | 5/5 | 48, 48, 48, 48, 48 / 48, 48, 48, 48, 48 | 2.0, 7.2, 3.4, 3.4, 3.4 | 1.409, 1.897, 1.459, 1.728, 1.763 |
| `crash-after-commit-before-ack` | `redb` | 5/5 | 48, 48, 48, 48, 48 / 48, 48, 48, 48, 48 | 24.4, 53.5, 50.8, 31.2, 35.0 | 0.666, 0.689, 0.686, 0.689, 0.695 |
| `crash-after-ack` | `wal_derived` | 5/5 | 48, 48, 48, 48, 48 / 48, 48, 48, 48, 48 | 3.3, 2.5, 4.3, 2.1, 3.6 | 1.455, 1.380, 1.785, 1.453, 1.523 |
| `crash-after-ack` | `redb` | 5/5 | 48, 48, 48, 48, 48 / 48, 48, 48, 48, 48 | 56.4, 27.4, 25.9, 36.1, 30.5 | 0.771, 0.638, 0.625, 0.781, 0.780 |

Per-run details, raw JSONL journals, recovered identities, ACK journals, process
metrics, verdicts and exact per-run commands are under `runs/`; `summary.json` and
`verdicts.json` hold the oracle-recomputed aggregates and verdicts.

## Decision under frozen ADR-002 rule

- Selected: **`wal_derived`**.
- Basis: both qualified; redb lacks a consistent primary dedup lookup-tail advantage in all five paired blocks or shows consistent resource regression; ties/inconclusive evidence prefer simpler WAL-derived reference.
- Primary high-cardinality dedup probe p99 paired effects (redb − wal_derived):
  - block 0: wal_derived=931 ns, redb=7775 ns, delta=6844 ns
  - block 1: wal_derived=1834 ns, redb=9328 ns, delta=7494 ns
  - block 2: wal_derived=1052 ns, redb=6653 ns, delta=5601 ns
  - block 3: wal_derived=922 ns, redb=6993 ns, delta=6071 ns
  - block 4: wal_derived=1202 ns, redb=8075 ns, delta=6873 ns
- Consistent resource regressions across all five paired blocks: 36 (cardinality-64:workload_peak_rss_kb, cardinality-64:recovery_peak_rss_kb, cardinality-64:io_write_bytes, cardinality-64:storage_bytes, cardinality-512:workload_peak_rss_kb, cardinality-512:recovery_peak_rss_kb, cardinality-512:io_write_bytes, cardinality-512:storage_bytes, cardinality-4096:workload_peak_rss_kb, cardinality-4096:recovery_peak_rss_kb, cardinality-4096:io_write_bytes, cardinality-4096:storage_bytes, ...).
- Qualified candidates: `{'wal_derived': True, 'redb': True}`.

## Semantic-delta and limitations

- Semantic-delta axes: 7 recorded in `semantic-delta.json`.
- Physical power-cut/flush-honesty, H1/multi-host, soak, redb TEST-011 port and RocksDB
  candidate remain explicit NOT_RUN/UNKNOWN; see `not-run.json`.
- SIGKILL is process crash, not hardware power-loss simulation. Existing WAL fault
  fixtures and focused testkit tests are referenced in the ledger/test evidence.
- Snapshot/restore is measured as closed storage file-copy plus fresh-process recovery.
- redb file size grows on open/close/integrity check; final stored bytes are measured
  after process close and after compact as reported, without fabricating equality.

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

All raw evidence files are sealed by `manifest.json` and `checksums.sha256`.
