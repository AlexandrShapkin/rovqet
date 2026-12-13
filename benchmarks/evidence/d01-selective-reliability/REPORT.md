# D-01 selective-reliability envelope — exploratory evidence

Status: **executed exploratory measurement, independent review pending**. This is not
H1/PERF/VAL-01 certification and does not claim production SLO, sustained capacity or
physical failure independence. The full scheduler `CONTROL`/`BULK` topic isolation is
`NOT_RUN`; the P5 points below are protected-wire pressure evidence only.

## Provenance

- Tracked source revision: `bffb1331c9a4e69aefcd3f7d7e935c6a3d2a94ff`.
- The manifest records `working_tree_dirty=true`; only untracked auxiliary files
  (`.serena/` and later report/plot helpers) were present. The measured Rust source is
  the committed revision above.
- Binary SHA-256 hashes recorded by the runner:
  - broker `79f1689feecbeeb0eb8340a7dc22d3a1b55a5a8f4bc43dce4b4c1971ac7fcc05`
  - generator `7e70f3ab8d2f7e041b65d64f5959c568f1e81ea1ea546acd954749b791abde9a`
  - Q1 reader `c0aac6c14c9a4dc3ce7f29be9f162ab3f46ea7e5a42f2dbdbe7217abce5c0c51`
  - Q1 cursor reader `9de39abe2f1a96a1afe510d6ad78218322fa67be928627e2283e2518b687802a`
  - idle generator `3ff4b9ac04090c86eef25973360b9f57c80702da6dd8666beb72ed2298665754`
- Host: Intel Core i3-9100F, 4 logical CPUs, Linux `7.0.0-44-generic`, glibc 2.43.
  Final data directories report `fstype=ext4`, `persistent_disk_claim=YES`.
- Raw run directories remain under `benchmarks/results/d01-bffb133-*`. The compact
  bundle is this directory; `source-index.json` hashes every raw source file.

## Method

- Real authenticated SDK over loopback TCP, long-lived sessions, one monotonic
  generator clock origin. No broker clock is subtracted.
- All final P1–P4 runs use the same three-broker topology; the isolated profiles leave
  the other lanes idle. P4 runs Q0+Q1+Q2 concurrently on node 1 with three Q2 voters.
- Q0 `ADMITTED`, Q1 `COMMITTED_LOCAL`, Q2 `COMMITTED_QUORUM` remain distinct.
- Warm-up is excluded from measured counters and from success-ACK latency. Missing
  warm-up copies are surfaced separately (`missing_warmup_deliveries`).
- `ack_latency` and `consumer_ack_latency` contain only measured, correct terminal
  success samples. Warm-up, rejected and unknown outcomes are not latency samples.
- Q1 replay is a live SDK `READ` of the current owner's file-backed WAL, not offline
  post-crash recovery. Q2 replay requires each voter's persisted record and cursor;
  healthy runs require all three.
- Three independent repetitions, seeds 42/43/44. Percentiles are per run from exact
  distributions and are never averaged across runs or lanes.
- CPU means cover the sampled process lifetime including setup/drain; they are not
  steady-state CPU claims.

## Evidence quality and oracle checks

- All 36 final runs are `COMPLETE`; all 36 independent replays returned 0.
- Negative fixtures pass: wrong ACK class, missing durable record, accounting mismatch,
  cursor outrunning/skipping a record, duplicate ACK, digest mismatch, real
  delivery-before-offer, and rejected/warm-up ACK latency exclusion.
- Q1 persisted message identities/digests match the acknowledged events; Q2 persisted
  records match the ordered committed events on each voter.
- Safe runs have zero rejected, unknown or client-shed measured publications. P5
  pressure points and Q0-overload are explicitly `sustainable=false` and
  `pressure_evidence=true`.

## Core isolated vs mixed observations

Per-run p99 values in milliseconds; ranges are min–max of three runs, not averages.
The topology is matched, but the mixed run still shares one broker/disk and three
voter processes, so differences are observations, not causal fsync/replication
attribution.

| Lane | Isolated profile | Isolated ack p99 | Mixed P4 ack p99 | Isolated consumer ack p99 | Mixed P4 consumer ack p99 |
| --- | --- | ---: | ---: | ---: | ---: |
| Q0 | P1 | 0.908–0.944 | 1.565–1.865 | — | — |
| Q1 | P2 | 7.778–16.667 | 11.782–12.810 | 10.013–10.280 | 10.701–16.381 |
| Q2 | P3 | 19.987–24.256 | 20.792–23.402 | 31.594–35.596 | 31.129–35.003 |

All measured deliveries were complete: P1/P4 Q0 delivered 6000/6000 measured copies;
P2/P4 Q1 delivered and ACKed 150/150; P3/P4 Q2 delivered and ACKed 30/30. P4 Q0
surfaced 2–3 missing warm-up copies while measured copies remained 6000/6000.

## Q0 safe/moderate/overload points

Same 10 publishers, 2 subscribers, 256-byte payload. The overload profile is pressure
evidence only.

| Profile | Offered measured | Ack p99 ms (r1/r2/r3) | Delivered / expected (r1/r2/r3) | Classification |
| --- | ---: | --- | --- | --- |
| Q0-low (1,000/s) | 3,000 | 0.925 / 0.925 / 0.960 | 6000/6000 each | safe exploratory |
| Q0-moderate (2,000/s) | 6,000 | 1.149 / 1.140 / 1.117 | 12000/12000 each | safe exploratory |
| Q0-overload (20,000/s, 1 s steady) | 20,000 | 0.457 / 0.454 / 0.434 | 17623/40000, 17266/40000, 17742/40000 | pressure only |

The overload point is `sustainable=false`; its lower ACK p99 is not a capacity win.

## P5 protected wire ACK — pressure only

Same 10 publishers, 1 subscriber, 256-byte payload for all three points. Full scheduler
`CONTROL`/`BULK` isolation remains `NOT_RUN`.

| Point | Offered measured | Ack p99 ms (r1/r2/r3) | Delivered / expected (r1/r2/r3) |
| --- | ---: | --- | --- |
| P5-baseline (500/s) | 1,500 | 0.647 / 0.685 / 0.650 | 1500/1500 each |
| P5-pressure-low (2,500/s) | 7,500 | 1.398 / 1.123 / 1.123 | 7457/7500, 7192/7500, 7051/7500 |
| P5-pressure-high (5,000/s) | 15,000 | 0.826 / 0.628 / 0.797 | 11846/15000, 15000/15000, 9504/15000 |

Pressure points are `sustainable=false` even when one repetition delivered every copy.
They are not a class-isolation or sustained-throughput result.

## P6 focused active-client contrast

No A07 10k idle profile was rerun. `P6-idle` and `P6-active` each hold 2,000 real
authenticated sessions; `P6-active` adds the focused 1p→2s Q0 active lane concurrently.
All six runs connected/authenticated 2000/2000 sessions with zero connection failures.

| Run shape | Q0 ack p99 ms (r1/r2/r3) | Broker peak RSS MiB (r1/r2/r3) | Broker mean CPU % (r1/r2/r3) |
| --- | --- | --- | --- |
| P6-idle | — | 26.090 / 25.691 / 26.512 | 2.296 / 2.406 / 5.416 |
| P6-active | 1.070 / 0.892 / 0.846 | 26.449 / 26.055 / 26.441 | 44.305 / 45.818 / 44.282 |

The active subset is a focused comparable contrast, not a 10k density claim. CPU is
lifetime-inclusive, not steady-state.

## Invalid and NOT_RUN retention

- `benchmarks/results/d01-617beaa-core`: earlier core runs with insufficient durable
  concurrency; retained as historical invalid evidence.
- `benchmarks/results/d01-71f0575-q0-original-5000`: Q0 5,000/s point that produced
  missing admitted copies before the predeclared moderate point was lowered to 2,000/s;
  retained as invalid pressure observation.
- `benchmarks/results/d01-pre-final-core-71f0575`,
  `d01-pre-final-core-f8d43cd`, `d01-pre-final-q0-dirty`: pre-final harness revisions;
  not used in this report.
- `P5-scheduler-isolation`: `NOT_RUN` because no supported broker topic-class route
  exists.
- `P6` aggregate: composition of `P6-idle`/`P6-active`; the two points were executed
  separately, not as one combined capacity claim.

## Metric limits

`UNAVAILABLE`, not zero: exclusive kernel socket memory, per-process cgroup quotas,
fsync latency, Raft proposal/replication latency, replication wire bytes and
per-message broker drop reasons. Loopback RX/TX and `/proc/net/sockstat` are
network-namespace aggregates. Per-process `/proc/<pid>/io` is retained but is not a
network or fsync attribution. Q1 live replay is not offline post-crash recovery.

## Artifacts

- `run-table.md`, `run-summary.json`: every per-run value used here.
- `results.json`: exporter output with all run statuses, exact histograms and retention.
- `source-index.json`: SHA-256/size of every raw source file.
- `latency-distributions.jsonl.gz`, `resources.jsonl.gz`,
  `representative-events.jsonl.gz`: compact exact evidence.
- `graphs/`: observation-derived SVGs and `plotted-values.json`.
- `SHA256SUMS`: hashes of this compact bundle.
