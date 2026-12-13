# D-01 run ledger

Final bundle: `benchmarks/evidence/d01-selective-reliability/`.
Matrix source revision `bffb1331c9a4e69aefcd3f7d7e935c6a3d2a94ff`.
Longer-confirmation profile source revision `a93ec4308e44a1ae3a1681e6a1c405cf287362b7`.
The release binaries are the same base binaries for both phases.

## Final matrix and pressure runs

| Profile | Runs | Status | Purpose |
| --- | --- | --- | --- |
| P1 | P1-r1..r3 | COMPLETE | Isolated Q0, matched three-broker topology, idle Q2 voters |
| P2 | P2-r1..r3 | COMPLETE | Isolated Q1, matched topology, idle Q0/Q2 |
| P3 | P3-r1..r3 | COMPLETE | Isolated Q2, three voters |
| P4 | P4-r1..r3 | COMPLETE | Concurrent Q0+Q1+Q2 on the same three-broker topology |
| Q0-low | Q0-low-r1..r3 | COMPLETE | Q0 safe low rate point |
| Q0-moderate | Q0-moderate-r1..r3 | COMPLETE | Q0 safe moderate rate point |
| Q0-overload | Q0-overload-r1..r3 | COMPLETE | Bounded Q0 pressure point, `sustainable=false` |
| P5-baseline | P5-baseline-r1..r3 | COMPLETE | Protected wire PUB_ACK baseline |
| P5-pressure-low | P5-pressure-low-r1..r3 | COMPLETE | Protected wire pressure point, `sustainable=false` |
| P5-pressure-high | P5-pressure-high-r1..r3 | COMPLETE | Protected wire pressure point, `sustainable=false` |
| P6-idle | P6-idle-r1..r3 | COMPLETE | 2,000 real idle sessions |
| P6-active | P6-active-r1..r3 | COMPLETE | Same 2,000 idle plus focused Q0 active lane |

## Focused longer confirmation

| Profile | Runs | Status | Measured interval | Verdict |
| --- | --- | --- | --- | --- |
| Q0-moderate-long | r1..r3 | COMPLETE | 5 s warm-up + 25 s at 2,000 msg/s | Delivery/backlog sustained; ACK p99 1.0–1.2 ms |
| P4-long-conservative | r1..r3 | COMPLETE | 5 s warm-up + 25 s; Q0 500/s, Q1 50/s, Q2 10/s | Delivery/backlog sustained; no stable-latency claim because r3 has a multi-second durable p99 spike |

`P5-scheduler-isolation` is `NOT_RUN` (no supported broker CONTROL/BULK topic route).
`P6` is a documented composition of `P6-idle` and `P6-active`, not a single combined
capacity run. The 2,000-session P6 contrast replaced the earlier idle-plus-P1
composition because the earlier form was not a same-run active-client contrast and
would have rerun the A-07 idle profile. It is not a 10k density claim.

## Retained invalid/pre-final raw artifacts

These are under ignored `benchmarks/results/` and are not used for final claims:

- `d01-617beaa-core`: early core runs with insufficient durable concurrency.
- `d01-71f0575-q0-original-5000`: Q0 5,000/s moderate point with missing admitted
  copies; final moderate point is 2,000/s.
- `d01-pre-final-core-71f0575`, `d01-pre-final-core-f8d43cd`,
  `d01-pre-final-q0-dirty`: pre-final harness/profile revisions.
- `d01-ebc6faf-long-1000-not-sustained`: longer P4 at 1,000 Q0 msg/s; r2/r3 invalid
  with rare Q0 missing admitted copies. This is why the conservative P4-long point
  uses 500 Q0 msg/s.
- `d01-d7448f1-long-invalid`: first longer P4 attempt with a 2.7 s generator
  scheduling stall, 30 Q1 client sheds and SequenceGap rejections.

Raw WAL files, binaries, metadata fixtures and per-run source `resources.jsonl`
files remain local only. The bundle's `resources.jsonl.gz` contains the complete
combined resource samples for all 42 final runs. The committed
`raw-generator-evidence.tar.xz` contains the final runs' generator JSONL, persisted
inputs, oracle summaries and run metadata for final conclusions. The
`latency-distributions.jsonl.gz` file is a representative exact histogram export;
full exact distributions are re-derivable from each run's `generator/summary.json` in
the archive and the source-indexed raw runs.

Task ledger state: D-01 is **DONE (exploratory)**. Independent evaluator review passed
on `c0da687`; standard GitHub `fast` workflow run
`49129438111` on `c0ccff1` succeeded in all jobs. This closure does not convert the
measurements into a production SLO, capacity boundary or H1/PERF/VAL-01 claim.
