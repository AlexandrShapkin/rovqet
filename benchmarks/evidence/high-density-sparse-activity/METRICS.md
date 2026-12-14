# Extracted metrics — canonical sparse-activity bundle

This file is a read-only extraction from the verified bundle. No experiment was rerun.

- Measured source: `33ca927c0d58abce82490d1a3bcd574efacab3cf`; canonical evidence: `benchmarks/evidence/high-density-sparse-activity/`.
- Historical results label retained in raw provenance: `benchmarks/results/sparse-activity-nats-comparison`.
- Broker RSS is process RSS; kernel socket memory is namespace-wide, not broker-exclusive.

## Authentication, retention and active/idle split

| Profile | Backend | Idle auth | Active auth | Total auth | Idle retained min/end | Active sessions | Broker sockets min | NATS connz min |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| S-A-idle-10000 | rovqet | 10000 | 0 | 10000 | 10000/10000 | 0 | 10000 | n/a |
| S-A-idle-10000 | nats | 10000 | 0 | 10000 | 10000/10000 | 0 | 10000 | 10000 |
| S-B-95p-5s-9900idle | rovqet | 9900 | 100 | 10000 | 9900/9900 | 100 | 10000 | n/a |
| S-B-95p-5s-9900idle | nats | 9900 | 100 | 10000 | 9900/9900 | 100 | 10000 | 10000 |
| S-C-495p-5s-9500idle | rovqet | 9500 | 500 | 10000 | 9500/9500 | 500 | 10000 | n/a |
| S-C-495p-5s-9500idle | nats | 9500 | 500 | 10000 | 9500/9500 | 500 | 10000 | 10000 |

## Offer→receipt percentiles (ms), per run

| Profile | Seed | Backend | p50 | p95 | p99 | p99.9 |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| S-B-95p-5s-9900idle | 42 | rovqet | 0.587 | 1.233 | 1.459 | 1.796 |
| S-B-95p-5s-9900idle | 42 | nats | 0.220 | 0.378 | 0.863 | 3.784 |
| S-B-95p-5s-9900idle | 43 | rovqet | 0.445 | 1.203 | 1.450 | 2.184 |
| S-B-95p-5s-9900idle | 43 | nats | 0.224 | 0.381 | 0.826 | 3.487 |
| S-B-95p-5s-9900idle | 44 | rovqet | 0.447 | 1.192 | 1.438 | 1.865 |
| S-B-95p-5s-9900idle | 44 | nats | 0.222 | 0.374 | 0.850 | 2.844 |
| S-C-495p-5s-9500idle | 42 | rovqet | 0.424 | 1.186 | 1.435 | 1.892 |
| S-C-495p-5s-9500idle | 42 | nats | 0.222 | 0.370 | 0.837 | 2.945 |
| S-C-495p-5s-9500idle | 43 | rovqet | 0.462 | 1.224 | 1.465 | 1.837 |
| S-C-495p-5s-9500idle | 43 | nats | 0.223 | 0.372 | 0.894 | 2.759 |
| S-C-495p-5s-9500idle | 44 | rovqet | 0.497 | 1.221 | 1.453 | 2.252 |
| S-C-495p-5s-9500idle | 44 | nats | 0.223 | 0.378 | 0.956 | 3.508 |

## Broker CPU scope and ranges

Broker CPU is per-process `/proc/<pid>/stat` sampling at 100 ms over the measured interval (A: idle hold; B/C: measured offer window). It excludes startup, warm-up and the publisher-close/drain transition. 100% means one logical core. “Peak” is the maximum 100 ms interval CPU, not an arbitrary-window maximum.

| Profile | Backend | Mean CPU % range | Peak 100 ms CPU % range | Sampled seconds range | Max sample gap s |
| --- | --- | ---: | ---: | ---: | ---: |
| S-A-idle-10000 | rovqet | 2.79–2.85 | 68.97–69.64 | 60.30–60.41 | 0.172–0.191 |
| S-A-idle-10000 | nats | 6.85–7.12 | 94.23–114.18 | 59.72–59.88 | 0.182–0.194 |
| S-B-95p-5s-9900idle | rovqet | 12.49–13.92 | 69.62–74.52 | 59.47–59.64 | 0.181–0.183 |
| S-B-95p-5s-9900idle | nats | 8.45–8.58 | 94.55–102.35 | 59.49–59.67 | 0.185–0.207 |
| S-C-495p-5s-9500idle | rovqet | 11.82–13.22 | 69.71–70.67 | 59.47–59.65 | 0.178–0.184 |
| S-C-495p-5s-9500idle | nats | 8.06–8.31 | 90.30–101.45 | 59.54–59.67 | 0.182–0.187 |

## Generator RSS/CPU ranges (split idle and active)

Generator samples are separate from broker samples. They are the independent testkit processes, not broker cost. Rovqet idle generators also send 10 s protocol heartbeats; NATS idle generators use the client library keepalive.

| Profile | Backend | Process | RSS mean MiB | RSS max MiB | CPU mean % | CPU peak 100 ms % |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| S-A-idle-10000 | rovqet | idle | 14.59–14.80 | 14.59–14.80 | 2.49–2.55 | 59.40–62.15 |
| S-A-idle-10000 | nats | idle | 219.78–220.73 | 219.78–220.73 | 84.19–84.43 | 134.98–136.90 |
| S-B-95p-5s-9900idle | rovqet | idle | 14.54–14.84 | 14.54–14.84 | 2.53–2.61 | 61.21–61.98 |
| S-B-95p-5s-9900idle | rovqet | load | 10.62–10.80 | 12.63–12.80 | 11.27–13.22 | 24.25–30.92 |
| S-B-95p-5s-9900idle | nats | idle | 218.03–218.32 | 218.03–218.32 | 94.62–94.87 | 138.32–139.76 |
| S-B-95p-5s-9900idle | nats | load | 14.12–14.18 | 16.08–16.19 | 2.55–2.71 | 15.49–15.58 |
| S-C-495p-5s-9500idle | rovqet | idle | 14.32–14.41 | 14.32–14.41 | 2.49–2.55 | 61.54–69.57 |
| S-C-495p-5s-9500idle | rovqet | load | 12.33–12.51 | 14.13–14.48 | 10.68–12.15 | 25.18–30.88 |
| S-C-495p-5s-9500idle | nats | idle | 209.40–210.05 | 209.40–210.05 | 95.84–96.04 | 133.16–145.18 |
| S-C-495p-5s-9500idle | nats | load | 24.77–25.03 | 26.58–26.88 | 2.47–2.52 | 15.45–15.52 |

## Work completeness (B/C)

| Profile | Backend | Runs | Offers | Copies | Per-subscriber | Missing admitted | Unconfirmed unreceived | Duplicates | Corrupt | Unexpected | Client-shed | Rejected | Unknown | Incomplete |
| --- | --- | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| S-B-95p-5s-9900idle | rovqet | 3 | [6000] | [30000] | [(6000, 6000, 6000, 6000, 6000)] | [0] | n/a | [0] | [0] | [0] | [0] | [0] | [0] | [False] |
| S-B-95p-5s-9900idle | nats | 3 | [6000] | [30000] | [(6000, 6000, 6000, 6000, 6000)] | n/a | [0] | [0] | [0] | [0] | [0] | [0] | [0] | [False] |
| S-C-495p-5s-9500idle | rovqet | 3 | [6000] | [30000] | [(6000, 6000, 6000, 6000, 6000)] | [0] | n/a | [0] | [0] | [0] | [0] | [0] | [0] | [False] |
| S-C-495p-5s-9500idle | nats | 3 | [6000] | [30000] | [(6000, 6000, 6000, 6000, 6000)] | n/a | [0] | [0] | [0] | [0] | [0] | [0] | [0] | [False] |

## Unavailable / not measured

- Broker-exclusive kernel socket memory: `UNAVAILABLE`; `/proc/net/sockstat` is namespace-wide and is not added to broker RSS.
- Cgroup-exclusive memory: `UNAVAILABLE` on this host (no accessible cgroup memory limit/current files); the conservative connection-envelope check was still applied.
- Per-ACK fsync/quorum durability, crash/power-loss, TLS/mTLS/JWT/ACL, multi-host and production SLO: `NOT_RUN` in this campaign.
- NATS Core publication admission: not observable; NATS records `PublishedUnconfirmed`, never Rovqet `ADMITTED`.
- Active-session receipt percentiles beyond p99.9: not reported; exact per-run buckets are in `latency-distributions.jsonl.gz`.
- No CPU or latency advantage is claimed. Rovqet CPU is higher than NATS in B/C activity, and Rovqet receipt p99 is higher in B/C; memory is the scoped advantage.

