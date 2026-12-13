# Focused longer sustainable-region analysis

Per-run verdicts are limited to the measured interval and workload. No percentile is averaged.

| run | lane | offered | committed | delivered | acked | ack p99 ms | cack p99 ms | rejected/unknown/shed | final outstanding | second-half max | latency spike | delivery sustained | unqualified sustained |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- | --- | --- |
| P4-long-conservative-r1 | q0 | 12500 | 12500 | 25000 | 0 | 3.396 |  | 0/0/0 | 0 | 0 | False | True | True |
| P4-long-conservative-r1 | q1 | 1250 | 1250 | 1250 | 1250 | 18.267 | 15.873 | 0/0/0 | 0 | 0 | False | True | True |
| P4-long-conservative-r1 | q2 | 250 | 250 | 250 | 250 | 46.014 | 51.731 | 0/0/0 | 0 | 0 | False | True | True |
| P4-long-conservative-r2 | q0 | 12500 | 12500 | 25000 | 0 | 3.527 |  | 0/0/0 | 0 | 0 | False | True | True |
| P4-long-conservative-r2 | q1 | 1250 | 1250 | 1250 | 1250 | 16.692 | 15.989 | 0/0/0 | 0 | 0 | False | True | True |
| P4-long-conservative-r2 | q2 | 250 | 250 | 250 | 250 | 41.142 | 48.917 | 0/0/0 | 0 | 0 | False | True | True |
| P4-long-conservative-r3 | q0 | 12500 | 12500 | 25000 | 0 | 3.532 |  | 0/0/0 | 0 | 0 | False | True | False |
| P4-long-conservative-r3 | q1 | 1250 | 1250 | 1250 | 1250 | 1782.924 | 73.370 | 0/0/0 | 0 | 0 | True | True | False |
| P4-long-conservative-r3 | q2 | 250 | 250 | 250 | 250 | 1520.563 | 867.256 | 0/0/0 | 0 | 0 | True | True | False |
| Q0-moderate-long-r1 | q0 | 50000 | 50000 | 100000 | 0 | 1.207 |  | 0/0/0 | 0 | 0 | False | True | True |
| Q0-moderate-long-r2 | q0 | 50000 | 50000 | 100000 | 0 | 1.053 |  | 0/0/0 | 0 | 0 | False | True | True |
| Q0-moderate-long-r3 | q0 | 50000 | 50000 | 100000 | 0 | 1.037 |  | 0/0/0 | 0 | 0 | False | True | True |
