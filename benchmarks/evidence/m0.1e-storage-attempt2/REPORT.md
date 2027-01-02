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

- Git HEAD at campaign start: `75afec2ddc00f1b1ae887d9e438289472e26e829` (dirty=False).
- Host: 8 logical CPUs, AMD Ryzen 5 PRO 2500U w/ Radeon Vega Mobile Gfx,
  memory total 15204452 kB, platform `Linux-7.3.11-zen1-2-zen-x86_64-with-glibc2.44`.
- Scratch mount: `ext4` on `/dev/nvme0n1p2`;
  loadavg before: `5.39 4.50 4.07 6/1470 125988`.
- Binary SHA-256: `c1da15dda961708179a4e24da9e62eb0c8a72a7bf2c79c6850b7ed272c788ac1`.

## Independent measurements (per-run nearest-rank; per-block values)

No percentile averaging: each block value below comes from that run's raw journal;
ranges list the five block p99/single values. Commit timings include the explicit
durability barrier per batch (WAL `sync()` vs redb durable commit).

### cardinality-64

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 1.2, 0.8, 0.8, 0.8, 0.8 | 91.915, 48.682, 92.075, 47.662, 90.822 | 123.960, 137.684, 119.909, 131.188, 119.632 | 4252/5060, 4252/5124, 4104/5032, 4276/5028, 4472/4900 | 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x) |
| `redb` | 5/5 | 8.6, 7.5, 7.1, 7.2, 9.7 | 178.962, 134.053, 92.003, 90.303, 92.087 | 55.797, 45.725, 63.963, 52.027, 52.377 | 6604/11408, 6624/11564, 6624/11584, 6536/11528, 6756/11632 | 4452352 B (4.246x), 4452352 B (4.246x), 4452352 B (4.246x), 4452352 B (4.246x), 4452352 B (4.246x) |

### cardinality-512

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 0.9, 1.3, 1.0, 1.0, 1.1 | 91.571, 138.106, 90.849, 29.717, 168.470 | 119.730, 130.877, 124.101, 127.261, 132.107 | 4320/4956, 4364/5040, 4584/4952, 4192/4888, 4660/5008 | 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x) |
| `redb` | 5/5 | 8.5, 12.2, 8.7, 7.9, 7.6 | 89.631, 91.610, 90.665, 451.384, 24.234 | 51.906, 52.430, 51.062, 50.165, 50.353 | 6196/11488, 6224/11516, 6436/11356, 6204/11460, 6196/11476 | 4370432 B (4.168x), 4370432 B (4.168x), 4370432 B (4.168x), 4370432 B (4.168x), 4370432 B (4.168x) |

### cardinality-4096

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 0.9, 1.2, 0.9, 0.9, 1.4 | 92.687, 114.284, 90.735, 89.806, 133.973 | 103.719, 141.703, 117.913, 120.965, 119.602 | 4640/5216, 4456/5228, 4432/5124, 4652/5240, 4536/5216 | 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x), 1892522 B (1.805x) |
| `redb` | 5/5 | 13.4, 8.4, 6.6, 8.6, 9.1 | 20.365, 21.020, 88.331, 90.167, 88.115 | 58.086, 52.451, 51.196, 52.368, 51.438 | 6248/11652, 6300/11664, 6320/11780, 6264/11752, 6308/11732 | 4345856 B (4.145x), 4345856 B (4.145x), 4345856 B (4.145x), 4345856 B (4.145x), 4345856 B (4.145x) |

### flush-batch-1

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 0.7, 0.6, 0.7, 1.4, 0.8 | 46.528, 46.887, 47.058, 46.707, 47.389 | 6.885, 9.305, 7.307, 8.262, 7.784 | 3164/3272, 3172/3216, 3124/3216, 3164/3248, 3160/3272 | 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x) |
| `redb` | 5/5 | 5.4, 18.0, 14.3, 5.5, 14.3 | 2.263, 2.502, 2.693, 2.379, 2.668 | 2.635, 3.054, 3.129, 2.863, 3.208 | 4224/4284, 4184/4392, 4212/4392, 4144/4292, 4168/4256 | 278528 B (4.250x), 278528 B (4.250x), 278528 B (4.250x), 278528 B (4.250x), 278528 B (4.250x) |

### flush-batch-16

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 0.8, 1.0, 0.7, 0.6, 0.7 | 4.640, 6.148, 162.443, 5.654, 5.924 | 9.643, 7.722, 9.356, 7.620, 7.472 | 3176/3272, 3120/3220, 3176/3284, 3144/3268, 3172/3172 | 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x) |
| `redb` | 5/5 | 5.4, 6.2, 5.7, 6.7, 5.9 | 8.210, 3.751, 4.128, 2.564, 3.237 | 3.243, 3.099, 3.669, 2.922, 3.007 | 4196/4364, 4208/4356, 4200/4272, 4156/4324, 4168/4364 | 282624 B (4.312x), 282624 B (4.312x), 282624 B (4.312x), 282624 B (4.312x), 282624 B (4.312x) |

### flush-batch-64

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 0.7, 0.8, 0.7, 1.1, 0.9 | 5.603, 5.606, 5.651, 4.917, 5.951 | 7.484, 7.202, 7.363, 7.726, 7.578 | 3124/3220, 3120/3276, 3128/3252, 3212/3284, 3196/3216 | 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x), 118442 B (1.807x) |
| `redb` | 5/5 | 21.6, 6.2, 17.3, 5.7, 25.2 | 2.251, 2.108, 4.249, 2.203, 4.012 | 3.050, 3.133, 3.092, 3.376, 3.437 | 4216/4352, 4244/4216, 4216/4372, 4236/4228, 4248/4336 | 278528 B (4.250x), 278528 B (4.250x), 278528 B (4.250x), 278528 B (4.250x), 278528 B (4.250x) |

### maintenance

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | 1.5, 1.3, 1.3, 1.4, 0.9 | 93.379, 91.461, 91.368, 91.830, 91.571 | 36.582, 34.854, 35.357, 34.537, 35.760 | 3280/3772, 3316/3776, 3332/3764, 3272/3708, 3296/3800 | 735612 B (1.403x), 735612 B (1.403x), 735612 B (1.403x), 735612 B (1.403x), 735612 B (1.403x) |
| `redb` | 5/5 | 24.3, 6.1, 7.5, 8.0, 23.5 | 46.286, 89.366, 87.964, 89.030, 89.271 | 18.386, 19.689, 17.005, 18.717, 22.893 | 4868/6476, 4876/6492, 4844/6476, 4908/6348, 4836/6496 | 1032192 B (1.969x), 1032192 B (1.969x), 1032192 B (1.969x), 1032192 B (1.969x), 1032192 B (1.969x) |

### crash-before-commit

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | N/A, N/A, N/A, N/A, N/A | N/A, N/A, N/A, N/A, N/A | 1.399, 1.365, 1.238, 1.294, 1.341 | N/A/3056, N/A/3076, N/A/3056, N/A/3088, N/A/3084 | 18650 B, 18650 B, 18650 B, 18650 B, 18650 B |
| `redb` | 5/5 | N/A, N/A, N/A, N/A, N/A | N/A, N/A, N/A, N/A, N/A | 0.581, 0.613, 0.596, 0.773, 0.656 | N/A/3972, N/A/3940, N/A/3920, N/A/3980, N/A/3968 | 143360 B, 143360 B, 143360 B, 143360 B, 143360 B |

### crash-after-commit-before-ack

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | N/A, N/A, N/A, N/A, N/A | N/A, N/A, N/A, N/A, N/A | 1.764, 1.514, 1.572, 1.505, 1.667 | N/A/3024, N/A/3084, N/A/3104, N/A/3008, N/A/3100 | 22346 B, 22346 B, 22346 B, 22346 B, 22346 B |
| `redb` | 5/5 | N/A, N/A, N/A, N/A, N/A | N/A, N/A, N/A, N/A, N/A | 0.910, 0.774, 0.849, 0.757, 0.630 | N/A/3932, N/A/3936, N/A/3960, N/A/3996, N/A/3892 | 143360 B, 143360 B, 143360 B, 143360 B, 143360 B |

### crash-after-ack

| Candidate | Blocks PASS | Dedup probe p99 us (blocks) | Commit durable p99 ms (blocks) | Recovery scan ms (blocks) | Peak RSS kB workload/recovery (blocks) | Storage bytes (write amp) (blocks) |
|---|---|---|---|---|---|---|
| `wal_derived` | 5/5 | N/A, N/A, N/A, N/A, N/A | N/A, N/A, N/A, N/A, N/A | 1.391, 1.468, 1.875, 1.403, 1.598 | N/A/3120, N/A/3100, N/A/3100, N/A/3064, N/A/3008 | 22346 B, 22346 B, 22346 B, 22346 B, 22346 B |
| `redb` | 5/5 | N/A, N/A, N/A, N/A, N/A | N/A, N/A, N/A, N/A, N/A | 0.603, 0.789, 0.649, 0.599, 0.869 | N/A/3976, N/A/3928, N/A/3824, N/A/3964, N/A/3828 | 143360 B, 143360 B, 143360 B, 143360 B, 143360 B |

## Maintenance, crash and recovery observations

Per-run details, raw JSONL journals, recovered identities, ACK journals, process
metrics, verdicts and exact per-run commands are under `runs/`; `summary.json` and
`verdicts.json` hold the oracle-recomputed aggregates and verdicts.

## Decision under frozen ADR-002 rule

- Selected: **`wal_derived`**.
- Basis: both qualified; redb lacks a consistent primary dedup lookup-tail advantage in all five paired blocks or shows consistent resource regression; ties/inconclusive evidence prefer simpler WAL-derived reference.
- Primary high-cardinality dedup probe p99 paired effects (redb − wal_derived):
  `[{'block': 0, 'wal_derived': 891, 'redb': 13405, 'redb_minus_wal_derived': 12514}, {'block': 1, 'wal_derived': 1172, 'redb': 8446, 'redb_minus_wal_derived': 7274}, {'block': 2, 'wal_derived': 922, 'redb': 6623, 'redb_minus_wal_derived': 5701}, {'block': 3, 'wal_derived': 892, 'redb': 8637, 'redb_minus_wal_derived': 7745}, {'block': 4, 'wal_derived': 1393, 'redb': 9097, 'redb_minus_wal_derived': 7704}]`.
- Consistent resource regressions (all 5 blocks): `36`.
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
