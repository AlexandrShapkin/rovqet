# M0.1e storage and dedup spike report

**Status:** EXPLORATORY / isolated single-host spike. No production storage or
listener behavior changed; no H1/PERF/VAL-01/TEST-016 acceptance is claimed.
**Campaign:** `m0.1e-storage` — 100 planned/attempted runs,
100 PASS, 0 FAIL.

## Frozen inputs and method

- Frozen methodology: `docs/architecture/17-m0-evaluation-methodology.md` (ADR-002 rule).
- Frozen profiles: `benchmarks/m0e-profiles.json`; passport: `benchmarks/m0e-passport.json`
  (`FROZEN_BEFORE_COMPARATIVE_MEASUREMENTS`).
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

- Git HEAD at campaign start: `f33c6995acdce1227213e2347c4320ec4460cb2b` (dirty=False).
- Host: 8 logical CPUs, AMD Ryzen 5 PRO 2500U w/ Radeon Vega Mobile Gfx,
  memory total 15204452 kB, platform `Linux-7.3.11-zen1-2-zen-x86_64-with-glibc2.44`.
- Scratch mount: `ext4` on `/dev/nvme0n1p2`;
  loadavg before: `4.38 4.27 3.86 14/1455 124108`.
- Binary SHA-256: `c1da15dda961708179a4e24da9e62eb0c8a72a7bf2c79c6850b7ed272c788ac1`.

## Independent measurements (per-run nearest-rank; per-block values)

No percentile averaging: each block value below comes from that run's raw journal;
ranges list the five block p99/single values. Commit timings include the explicit
durability barrier per batch (WAL `sync()` vs redb durable commit).

### cardinality-64

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 0.8, 0.9, 1.0, 0.7, 1.0 | 90.722, 47.314, 133.061, 427.100, 121.079 | 117.515, 128.572, 121.297, 119.555, 117.666 | 4400/5112, 4488/5008, 4340/5076, 4156/5032, 4252/5000 | 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x) |
| `redb` | 5/5 | 7.7, 9.9, 6.8, 7.7, 6.1 | 158.420, 89.103, 91.674, 16.906, 88.578 | 49.162, 52.196, 49.678, 50.731, 48.946 | 6552/11628, 6788/11484, 6720/11616, 6524/11636, 6612/11588 | 4452352 B (4.246x), 4452352 B (4.246x), 4452352 B (4.246x), 4452352 B (4.246x), 4452352 B (4.246x) |

### cardinality-512

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 1.0, 1.2, 1.2, 0.8, 1.0 | 87.955, 291.809, 181.180, 133.669, 89.656 | 131.343, 130.224, 127.938, 124.443, 118.596 | 4672/5080, 4464/5040, 4652/5116, 4388/4912, 4596/4916 | 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x) |
| `redb` | 5/5 | 9.2, 9.3, 6.7, 9.3, 13.8 | 87.716, 87.112, 87.783, 88.610, 132.961 | 49.929, 54.651, 50.247, 54.329, 50.609 | 6308/11348, 6400/11520, 6172/11524, 6348/11440, 6232/11460 | 4370432 B (4.168x), 4370432 B (4.168x), 4370432 B (4.168x), 4370432 B (4.168x), 4370432 B (4.168x) |

### cardinality-4096

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 1.1, 0.9, 0.8, 1.4, 1.1 | 90.773, 90.876, 89.167, 90.010, 92.559 | 120.341, 119.568, 120.496, 124.905, 120.323 | 4788/5148, 4664/5136, 4464/5160, 4480/5228, 4500/5132 | 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x) |
| `redb` | 5/5 | 13.1, 7.2, 7.5, 7.3, 9.9 | 88.537, 87.468, 90.213, 90.385, 89.607 | 57.022, 52.478, 52.659, 51.004, 56.458 | 6284/11632, 6252/11776, 6260/11732, 6364/11736, 6352/11724 | 4345856 B (4.145x), 4345856 B (4.145x), 4345856 B (4.145x), 4345856 B (4.145x), 4345856 B (4.145x) |

### flush-batch-1

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 0.5, 0.5, 0.8, 0.8, 1.1 | 4.955, 46.630, 46.930, 46.690, 46.773 | 7.431, 7.423, 7.313, 7.653, 7.745 | 3136/3276, 3152/3172, 3132/3268, 3152/3240, 3088/3268 | 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x) |
| `redb` | 5/5 | 5.1, 15.4, 10.5, 15.2, 14.4 | 2.435, 2.730, 2.045, 1.901, 3.220 | 3.065, 3.264, 3.135, 2.915, 2.900 | 4208/4356, 4168/4356, 4220/4268, 4180/4364, 4196/4212 | 278528 B (4.250x), 278528 B (4.250x), 278528 B (4.250x), 278528 B (4.250x), 278528 B (4.250x) |

### flush-batch-16

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 0.7, 0.5, 0.5, 0.6, 0.6 | 5.056, 4.950, 6.950, 5.657, 4.952 | 7.347, 7.996, 7.442, 9.323, 8.717 | 3076/3256, 3172/3244, 3148/3232, 3164/3212, 3172/3248 | 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x) |
| `redb` | 5/5 | 17.8, 7.1, 11.5, 5.3, 7.2 | 2.287, 3.855, 3.695, 88.137, 2.189 | 3.703, 2.850, 3.539, 2.909, 3.495 | 4184/4292, 4172/4288, 4224/4228, 4156/4356, 4188/4340 | 282624 B (4.312x), 282624 B (4.312x), 282624 B (4.312x), 282624 B (4.312x), 282624 B (4.312x) |

### flush-batch-64

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 0.6, 0.7, 0.5, 1.4, 0.7 | 5.738, 5.249, 6.445, 6.135, 4.955 | 7.782, 7.463, 7.864, 7.591, 7.927 | 3168/3232, 3128/3232, 3152/3176, 3200/3256, 3192/3228 | 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x) |
| `redb` | 5/5 | 9.9, 16.6, 7.0, 6.0, 24.2 | 2.305, 2.112, 1.783, 2.489, 2.083 | 3.082, 2.934, 2.898, 4.220, 2.913 | 4216/4376, 4232/4288, 4240/4384, 4240/4392, 4180/4292 | 278528 B (4.250x), 278528 B (4.250x), 278528 B (4.250x), 278528 B (4.250x), 278528 B (4.250x) |

### maintenance

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 0.9, 1.1, 0.8, 0.8, 1.0 | 133.995, 90.296, 90.864, 90.882, 135.322 | 39.196, 40.857, 35.536, 33.767, 36.440 | 3276/3700, 3332/3748, 3208/3760, 3296/3812, 3280/3768 | 735612 B (1.403x), 735612 B (1.403x), 735612 B (1.403x), 735612 B (1.403x), 735612 B (1.403x) |
| `redb` | 5/5 | 6.9, 16.0, 12.9, 8.2, 6.5 | 88.683, 88.575, 91.138, 135.205, 90.120 | 18.689, 17.710, 21.681, 18.468, 17.367 | 4872/6496, 4876/6476, 4888/6496, 4856/6448, 4876/6492 | 1032192 B (1.969x), 1032192 B (1.969x), 1032192 B (1.969x), 1032192 B (1.969x), 1032192 B (1.969x) |

### crash-before-commit

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | N/A, N/A, N/A, N/A, N/A | N/A, N/A, N/A, N/A, N/A | 1.216, 1.305, 1.264, 1.435, 1.117 | N/A/3080, N/A/3108, N/A/3084, N/A/3060, N/A/3092 | 18650 B, 18650 B, 18650 B, 18650 B, 18650 B |
| `redb` | 5/5 | N/A, N/A, N/A, N/A, N/A | N/A, N/A, N/A, N/A, N/A | 0.524, 0.531, 0.709, 0.699, 0.507 | N/A/3964, N/A/3920, N/A/3908, N/A/3916, N/A/3928 | 143360 B, 143360 B, 143360 B, 143360 B, 143360 B |

### crash-after-commit-before-ack

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | N/A, N/A, N/A, N/A, N/A | N/A, N/A, N/A, N/A, N/A | 1.782, 1.684, 1.448, 1.397, 1.506 | N/A/3052, N/A/3072, N/A/3056, N/A/3056, N/A/2972 | 22346 B, 22346 B, 22346 B, 22346 B, 22346 B |
| `redb` | 5/5 | N/A, N/A, N/A, N/A, N/A | N/A, N/A, N/A, N/A, N/A | 0.565, 0.593, 0.674, 0.765, 0.664 | N/A/3984, N/A/3976, N/A/3980, N/A/3820, N/A/3988 | 143360 B, 143360 B, 143360 B, 143360 B, 143360 B |

### crash-after-ack

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | N/A, N/A, N/A, N/A, N/A | N/A, N/A, N/A, N/A, N/A | 1.410, 1.470, 1.791, 1.426, 1.424 | N/A/3044, N/A/3072, N/A/3108, N/A/3096, N/A/3048 | 22346 B, 22346 B, 22346 B, 22346 B, 22346 B |
| `redb` | 5/5 | N/A, N/A, N/A, N/A, N/A | N/A, N/A, N/A, N/A, N/A | 0.784, 0.607, 0.611, 0.656, 0.648 | N/A/3948, N/A/3976, N/A/3972, N/A/4000, N/A/3988 | 143360 B, 143360 B, 143360 B, 143360 B, 143360 B |

## Maintenance, crash and recovery observations

Per-run details, raw JSONL journals, recovered identities, ACK journals, process
metrics, verdicts and exact per-run commands are under `runs/`; `summary.json` and
`verdicts.json` hold the oracle-recomputed aggregates and verdicts.

## Decision under frozen ADR-002 rule

- Selected: **`wal_derived`**.
- Basis: both qualified; redb lacks a consistent primary dedup lookup-tail advantage in all five paired blocks or shows consistent resource regression; ties/inconclusive evidence prefer simpler WAL-derived reference.
- Primary high-cardinality dedup probe p99 paired effects (redb − wal_derived):
  `[{'block': 0, 'wal_derived': 1062, 'redb': 13075, 'redb_minus_wal_derived': 12013}, {'block': 1, 'wal_derived': 911, 'redb': 7214, 'redb_minus_wal_derived': 6303}, {'block': 2, 'wal_derived': 842, 'redb': 7524, 'redb_minus_wal_derived': 6682}, {'block': 3, 'wal_derived': 1442, 'redb': 7293, 'redb_minus_wal_derived': 5851}, {'block': 4, 'wal_derived': 1092, 'redb': 9888, 'redb_minus_wal_derived': 8796}]`.
- Consistent resource regressions (all 5 blocks): `35`.
- Qualified candidates: `{'wal_derived': True, 'redb': True}`.

## Semantic-delta and limitations

- Semantic-delta axes: 7 recorded in `semantic-delta.json`.
- Physical power-cut/flush-honesty, H1/multi-host, soak, redb TEST-011 port and RocksDB
  candidate remain explicit NOT_RUN/UNKNOWN; see `not-run.json`.
- SIGKILL is process crash, not hardware power-loss simulation. Existing WAL fault
  fixtures and focused testkit tests are referenced in the ledger/test evidence.
- Snapshot/restore is measured as closed storage file-copy plus fresh-process recovery.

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
