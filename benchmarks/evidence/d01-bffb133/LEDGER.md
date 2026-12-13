# D-01 run ledger

Source revision `bffb1331c9a4e69aefcd3f7d7e935c6a3d2a94ff`.
All rows below are from the final `benchmarks/results/d01-bffb133-*` directories.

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

`P5-scheduler-isolation` is `NOT_RUN` (no supported broker CONTROL/BULK topic route).
`P6` is a documented composition of `P6-idle` and `P6-active`, not a single combined
capacity run.

Historical invalid/pre-final directories are retained under
`benchmarks/results/` and are not part of the final ledger above:
`d01-617beaa-core`, `d01-71f0575-q0-original-5000`,
`d01-pre-final-core-71f0575`, `d01-pre-final-core-f8d43cd`,
`d01-pre-final-q0-dirty`.

Task ledger state: D-01 is **IN_PROGRESS** pending independent read-only review. This
bundle does not mark the roadmap task DONE.
