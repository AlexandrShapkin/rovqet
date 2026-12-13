# D-01 per-run observations

Generated from raw run.json files. No percentile is averaged across runs.
The last column is the run-time oracle safe-profile flag; it does not override the later unqualified latency/backlog analysis.

| run | status | lane | offered measured | ack p99 ms | consumer ack p99 ms | delivered / expected | missing measured | missing warm-up | rejected | unknown | shed | oracle safe-profile |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| P1-r1 | COMPLETE | q0 | 3000 | 0.941 |  | 6000 / 6000 | 0 | 1 | 0 | 0 | 0 | True |
| P1-r2 | COMPLETE | q0 | 3000 | 0.944 |  | 6000 / 6000 | 0 | 0 | 0 | 0 | 0 | True |
| P1-r3 | COMPLETE | q0 | 3000 | 0.908 |  | 6000 / 6000 | 0 | 0 | 0 | 0 | 0 | True |
| P2-r1 | COMPLETE | q1 | 150 | 16.667 | 10.280 | 150 / 150 | 0 | 0 | 0 | 0 | 0 | True |
| P2-r2 | COMPLETE | q1 | 150 | 7.900 | 10.013 | 150 / 150 | 0 | 0 | 0 | 0 | 0 | True |
| P2-r3 | COMPLETE | q1 | 150 | 7.778 | 10.212 | 150 / 150 | 0 | 0 | 0 | 0 | 0 | True |
| P3-r1 | COMPLETE | q2 | 30 | 19.987 | 35.596 | 30 / 30 | 0 | 0 | 0 | 0 | 0 | True |
| P3-r2 | COMPLETE | q2 | 30 | 24.256 | 34.352 | 30 / 30 | 0 | 0 | 0 | 0 | 0 | True |
| P3-r3 | COMPLETE | q2 | 30 | 20.231 | 31.594 | 30 / 30 | 0 | 0 | 0 | 0 | 0 | True |
| P4-r1 | COMPLETE | q0 | 3000 | 1.812 |  | 6000 / 6000 | 0 | 3 | 0 | 0 | 0 | True |
| P4-r1 | COMPLETE | q1 | 150 | 11.782 | 16.381 | 150 / 150 | 0 | 0 | 0 | 0 | 0 | True |
| P4-r1 | COMPLETE | q2 | 30 | 23.402 | 35.003 | 30 / 30 | 0 | 0 | 0 | 0 | 0 | True |
| P4-r2 | COMPLETE | q0 | 3000 | 1.565 |  | 6000 / 6000 | 0 | 2 | 0 | 0 | 0 | True |
| P4-r2 | COMPLETE | q1 | 150 | 12.810 | 10.701 | 150 / 150 | 0 | 0 | 0 | 0 | 0 | True |
| P4-r2 | COMPLETE | q2 | 30 | 20.792 | 31.129 | 30 / 30 | 0 | 0 | 0 | 0 | 0 | True |
| P4-r3 | COMPLETE | q0 | 3000 | 1.865 |  | 6000 / 6000 | 0 | 2 | 0 | 0 | 0 | True |
| P4-r3 | COMPLETE | q1 | 150 | 12.315 | 13.410 | 150 / 150 | 0 | 0 | 0 | 0 | 0 | True |
| P4-r3 | COMPLETE | q2 | 30 | 22.969 | 31.365 | 30 / 30 | 0 | 0 | 0 | 0 | 0 | True |
| Q0-low-r1 | COMPLETE | q0 | 3000 | 0.925 |  | 6000 / 6000 | 0 | 1 | 0 | 0 | 0 | True |
| Q0-low-r2 | COMPLETE | q0 | 3000 | 0.925 |  | 6000 / 6000 | 0 | 0 | 0 | 0 | 0 | True |
| Q0-low-r3 | COMPLETE | q0 | 3000 | 0.960 |  | 6000 / 6000 | 0 | 1 | 0 | 0 | 0 | True |
| Q0-moderate-r1 | COMPLETE | q0 | 6000 | 1.149 |  | 12000 / 12000 | 0 | 1 | 0 | 0 | 0 | True |
| Q0-moderate-r2 | COMPLETE | q0 | 6000 | 1.140 |  | 12000 / 12000 | 0 | 0 | 0 | 0 | 0 | True |
| Q0-moderate-r3 | COMPLETE | q0 | 6000 | 1.117 |  | 12000 / 12000 | 0 | 0 | 0 | 0 | 0 | True |
| Q0-overload-r1 | COMPLETE | q0 | 20000 | 0.457 |  | 17623 / 40000 | 22377 | 11023 | 0 | 0 | 0 | False |
| Q0-overload-r2 | COMPLETE | q0 | 20000 | 0.454 |  | 17266 / 40000 | 22734 | 11275 | 0 | 0 | 0 | False |
| Q0-overload-r3 | COMPLETE | q0 | 20000 | 0.434 |  | 17742 / 40000 | 22258 | 10962 | 0 | 0 | 0 | False |
| P5-baseline-r1 | COMPLETE | q0 | 1500 | 0.647 |  | 1500 / 1500 | 0 | 1 | 0 | 0 | 0 | True |
| P5-baseline-r2 | COMPLETE | q0 | 1500 | 0.685 |  | 1500 / 1500 | 0 | 0 | 0 | 0 | 0 | True |
| P5-baseline-r3 | COMPLETE | q0 | 1500 | 0.650 |  | 1500 / 1500 | 0 | 0 | 0 | 0 | 0 | True |
| P5-pressure-high-r1 | COMPLETE | q0 | 15000 | 0.826 |  | 11846 / 15000 | 3154 | 2010 | 0 | 0 | 0 | False |
| P5-pressure-high-r2 | COMPLETE | q0 | 15000 | 0.628 |  | 15000 / 15000 | 0 | 814 | 0 | 0 | 0 | False |
| P5-pressure-high-r3 | COMPLETE | q0 | 15000 | 0.797 |  | 9504 / 15000 | 5496 | 1582 | 0 | 0 | 0 | False |
| P5-pressure-low-r1 | COMPLETE | q0 | 7500 | 1.398 |  | 7457 / 7500 | 43 | 1 | 0 | 0 | 0 | False |
| P5-pressure-low-r2 | COMPLETE | q0 | 7500 | 1.123 |  | 7192 / 7500 | 308 | 64 | 0 | 0 | 0 | False |
| P5-pressure-low-r3 | COMPLETE | q0 | 7500 | 1.123 |  | 7051 / 7500 | 449 | 0 | 0 | 0 | 0 | False |
| P6-active-r1 | COMPLETE | q0 | 3000 | 1.070 |  | 6000 / 6000 | 0 | 1 | 0 | 0 | 0 | True |
| P6-active-r1 | COMPLETE | idle | — | — | — | 2000 connected / 2000 auth | fail 0 | — | — | — | — | — |
| P6-active-r2 | COMPLETE | q0 | 3000 | 0.892 |  | 6000 / 6000 | 0 | 0 | 0 | 0 | 0 | True |
| P6-active-r2 | COMPLETE | idle | — | — | — | 2000 connected / 2000 auth | fail 0 | — | — | — | — | — |
| P6-active-r3 | COMPLETE | q0 | 3000 | 0.846 |  | 6000 / 6000 | 0 | 0 | 0 | 0 | 0 | True |
| P6-active-r3 | COMPLETE | idle | — | — | — | 2000 connected / 2000 auth | fail 0 | — | — | — | — | — |
| P6-idle-r1 | COMPLETE | idle | — | — | — | 2000 connected / 2000 auth | fail 0 | — | — | — | — | — |
| P6-idle-r2 | COMPLETE | idle | — | — | — | 2000 connected / 2000 auth | fail 0 | — | — | — | — | — |
| P6-idle-r3 | COMPLETE | idle | — | — | — | 2000 connected / 2000 auth | fail 0 | — | — | — | — | — |
| P4-long-conservative-r1 | COMPLETE | q0 | 12500 | 3.396 |  | 25000 / 25000 | 0 | 0 | 0 | 0 | 0 | True |
| P4-long-conservative-r1 | COMPLETE | q1 | 1250 | 18.267 | 15.873 | 1250 / 1250 | 0 | 0 | 0 | 0 | 0 | True |
| P4-long-conservative-r1 | COMPLETE | q2 | 250 | 46.014 | 51.731 | 250 / 250 | 0 | 0 | 0 | 0 | 0 | True |
| P4-long-conservative-r2 | COMPLETE | q0 | 12500 | 3.527 |  | 25000 / 25000 | 0 | 0 | 0 | 0 | 0 | True |
| P4-long-conservative-r2 | COMPLETE | q1 | 1250 | 16.692 | 15.989 | 1250 / 1250 | 0 | 0 | 0 | 0 | 0 | True |
| P4-long-conservative-r2 | COMPLETE | q2 | 250 | 41.142 | 48.917 | 250 / 250 | 0 | 0 | 0 | 0 | 0 | True |
| P4-long-conservative-r3 | COMPLETE | q0 | 12500 | 3.532 |  | 25000 / 25000 | 0 | 1 | 0 | 0 | 0 | True |
| P4-long-conservative-r3 | COMPLETE | q1 | 1250 | 1782.924 | 73.370 | 1250 / 1250 | 0 | 0 | 0 | 0 | 0 | True |
| P4-long-conservative-r3 | COMPLETE | q2 | 250 | 1520.563 | 867.256 | 250 / 250 | 0 | 0 | 0 | 0 | 0 | True |
| Q0-moderate-long-r1 | COMPLETE | q0 | 50000 | 1.207 |  | 100000 / 100000 | 0 | 57 | 0 | 0 | 0 | True |
| Q0-moderate-long-r2 | COMPLETE | q0 | 50000 | 1.053 |  | 100000 / 100000 | 0 | 1 | 0 | 0 | 0 | True |
| Q0-moderate-long-r3 | COMPLETE | q0 | 50000 | 1.037 |  | 100000 / 100000 | 0 | 2 | 0 | 0 | 0 | True |
