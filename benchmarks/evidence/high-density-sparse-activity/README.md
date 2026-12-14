# Sparse-activity authenticated-session comparison — results

Status: **MEASURED (2026-12-14T12:26:09.733035+00:00)**.
Measured source: `33ca927c0d58abce82490d1a3bcd574efacab3cf`. Tracked tree clean: `True`. Working-tree dirty flag (includes preserved untracked evidence): `True`.

All 18 runs were `COMPLETE`; no `INVALID` or `NOT_RUN` entry exists in this canonical bundle.

This is an exploratory loopback development comparison of exactly 10,000 authenticated
sessions. It is not a production, TLS/JWT/ACL, multi-host, power-loss, SLO or
PERF/VAL-01 qualification. No idle-only, TLS or general-capacity claim is made.

## Pinned inputs and method

- Source: `33ca927c0d58abce82490d1a3bcd574efacab3cf`; tracked tree clean: `True` (the dirty flag is the preserved untracked `.serena/` and rev3 evidence, not a measured code change).
- Rovqet broker: `/home/shapkin_as/Projects/rovqet/target/release/rovqet`, SHA-256 `09eac64e2199c841c4c7ba411bdd8b63f9bf7d17a7ddb6410ee7ae724da80d24`.
- Rovqet testkit: `/home/shapkin_as/Projects/rovqet/target/release/rovqet-testkit`, SHA-256 `816c804f396ce1528ca236b9f62d4bb5c1b2cdd9e40f2bdd2642812e9f2e581a`.
- NATS server: `/tmp/rovqet-nats-server-2.11.10`, version `nats-server: v2.11.10`, SHA-256 `60138396dbd173a2f1661132ea6aa3c06aaa937f332eb55a32e6e35107ee26d3`.
- Profile file SHA-256: measured `3f3c38f31e1431f319e3d911269ea87303b22e0cb0a248c0aa652d8709e1d6bd`, current `d4a7ec3d54cb4ece4b8103319277e85c16f19105fbea6a446e201726871dad15`; NATS config SHA-256 `2b378abd789cc9906724afc2d18c0cdf83736ab0fdc639d5d1d5f85575ee4862`.
- Canonical evidence path: `benchmarks/evidence/high-density-sparse-activity/`. Raw run provenance retains the historical results label `benchmarks/results/sparse-activity-nats-comparison`; raw bytes were not rewritten. The original idle bundle remains at `benchmarks/evidence/high-density-nats-comparison/`.

Each profile ran three seeds with backend order balanced per seed (42 Rovqet/NATS, 43 NATS/Rovqet, 44 Rovqet/NATS). A used a 60 s idle hold; B/C used a 100 s idle hold with 6 s warm-up (600 offers), 60 s measured at 100 offers/s, 256 B payloads and a 2 s bounded drain. The measured resource window excludes warm-up and the publisher-close transition; all measured receipts, including those in bounded drain, must complete. Idle Rovqet sessions use one protocol Ping/Pong round every 10 s; NATS uses its internal keepalive.

## Primary result

**Primary A/B pass: `True`.**

Rovqet peak and measured-window maximum broker RSS were lower than NATS in every one of the three paired seeds for both A and B. The direction is an observation on this host and profile, not a statistical-confidence or capacity claim.

### S-A-idle-10000

All three pairs valid: `True`; peak-RSS direction: `rovqet`; measured-max-RSS direction: `rovqet`.

| Seed | Valid | Rovqet peak MiB | NATS peak MiB | Rovqet measured max MiB | NATS measured max MiB | Rovqet peak/retained KiB | NATS peak/retained KiB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 42 | yes | 116.63 | 459.73 | 115.12 | 459.73 | 11.9 | 47.1 |
| 43 | yes | 117.51 | 521.21 | 114.84 | 493.58 | 12.0 | 53.4 |
| 44 | yes | 117.88 | 503.88 | 115.38 | 501.00 | 12.1 | 51.6 |

### S-B-95p-5s-9900idle

All three pairs valid: `True`; peak-RSS direction: `rovqet`; measured-max-RSS direction: `rovqet`.

| Seed | Valid | Rovqet peak MiB | NATS peak MiB | Rovqet measured max MiB | NATS measured max MiB | Rovqet peak/retained KiB | NATS peak/retained KiB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 42 | yes | 121.93 | 445.82 | 115.80 | 445.04 | 12.5 | 45.7 |
| 43 | yes | 121.86 | 459.06 | 116.11 | 459.06 | 12.5 | 47.0 |
| 44 | yes | 122.23 | 498.50 | 115.93 | 498.50 | 12.5 | 51.0 |

## Conditional C

C all three pairs valid: `True`; peak-RSS direction: `rovqet`; measured-max direction: `rovqet`. C is confirmatory and does not rescue a failed A/B primary.

## Per-run observations

| Profile | Seed | Backend | Status | Peak MiB | Measured mean/max MiB | Peak/retained KiB | CPU mean/peak % | Retained | Offers/Copies | Receipt p99 ms | Sockets/Connz |
| --- | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| S-A-idle-10000 | 42 | nats | COMPLETE | 459.73 | 370.08/459.73 | 47.1 | 7.12/94.23 | 10000/10000 | n/a/n/a | n/a | 10000/10000 |
| S-A-idle-10000 | 43 | nats | COMPLETE | 521.21 | 377.14/493.58 | 53.4 | 6.95/114.18 | 10000/10000 | n/a/n/a | n/a | 10000/10000 |
| S-A-idle-10000 | 44 | nats | COMPLETE | 503.88 | 385.84/501.00 | 51.6 | 6.85/95.18 | 10000/10000 | n/a/n/a | n/a | 10000/10000 |
| S-A-idle-10000 | 42 | rovqet | COMPLETE | 116.63 | 109.28/115.12 | 11.9 | 2.79/68.97 | 10000/10000 | n/a/n/a | n/a | 10000/n/a |
| S-A-idle-10000 | 43 | rovqet | COMPLETE | 117.51 | 108.97/114.84 | 12.0 | 2.83/69.64 | 10000/10000 | n/a/n/a | n/a | 10000/n/a |
| S-A-idle-10000 | 44 | rovqet | COMPLETE | 117.88 | 109.31/115.38 | 12.1 | 2.85/69.54 | 10000/10000 | n/a/n/a | n/a | 10000/n/a |
| S-B-95p-5s-9900idle | 42 | nats | COMPLETE | 445.82 | 353.87/445.04 | 45.7 | 8.45/94.55 | 9900/9900 | 6000/30000 | 0.863482 | 10000/10000 |
| S-B-95p-5s-9900idle | 43 | nats | COMPLETE | 459.06 | 371.06/459.06 | 47.0 | 8.51/102.35 | 9900/9900 | 6000/30000 | 0.826274 | 10000/10000 |
| S-B-95p-5s-9900idle | 44 | nats | COMPLETE | 498.50 | 365.69/498.50 | 51.0 | 8.58/99.52 | 9900/9900 | 6000/30000 | 0.849827 | 10000/10000 |
| S-B-95p-5s-9900idle | 42 | rovqet | COMPLETE | 121.93 | 110.68/115.80 | 12.5 | 13.92/69.62 | 9900/9900 | 6000/30000 | 1.459252 | 10000/n/a |
| S-B-95p-5s-9900idle | 43 | rovqet | COMPLETE | 121.86 | 110.68/116.11 | 12.5 | 12.49/74.52 | 9900/9900 | 6000/30000 | 1.450372 | 10000/n/a |
| S-B-95p-5s-9900idle | 44 | rovqet | COMPLETE | 122.23 | 110.70/115.93 | 12.5 | 12.51/70.18 | 9900/9900 | 6000/30000 | 1.438161 | 10000/n/a |
| S-C-495p-5s-9500idle | 42 | nats | COMPLETE | 567.10 | 408.52/566.72 | 58.1 | 8.06/90.30 | 9500/9500 | 6000/30000 | 0.836531 | 10000/10000 |
| S-C-495p-5s-9500idle | 43 | nats | COMPLETE | 495.74 | 401.41/495.74 | 50.8 | 8.15/101.45 | 9500/9500 | 6000/30000 | 0.894044 | 10000/10000 |
| S-C-495p-5s-9500idle | 44 | nats | COMPLETE | 537.86 | 410.14/537.86 | 55.1 | 8.31/97.22 | 9500/9500 | 6000/30000 | 0.955607 | 10000/10000 |
| S-C-495p-5s-9500idle | 42 | rovqet | COMPLETE | 121.77 | 110.95/116.14 | 12.5 | 11.82/69.71 | 9500/9500 | 6000/30000 | 1.435355 | 10000/n/a |
| S-C-495p-5s-9500idle | 43 | rovqet | COMPLETE | 121.60 | 110.61/115.47 | 12.5 | 12.89/70.67 | 9500/9500 | 6000/30000 | 1.464883 | 10000/n/a |
| S-C-495p-5s-9500idle | 44 | rovqet | COMPLETE | 121.47 | 110.56/115.60 | 12.4 | 13.22/70.00 | 9500/9500 | 6000/30000 | 1.453475 | 10000/n/a |

## CPU and receipt latency observations

The primary acceptance is memory only. CPU and receipt latency are reported separately and do **not** support a CPU or latency advantage:

- `S-A-idle-10000` broker CPU mean: Rovqet 2.786–2.852%, NATS 6.847–7.116%; peak interval: Rovqet 68.973–69.638%, NATS 94.226–114.180%.
- `S-B-95p-5s-9900idle` broker CPU mean: Rovqet 12.491–13.922%, NATS 8.446–8.583%; peak interval: Rovqet 69.616–74.520%, NATS 94.554–102.351%.
- `S-B-95p-5s-9900idle` measured offer→receipt p99: Rovqet 1.438–1.459 ms, NATS 0.826–0.863 ms. This is adverse to a Rovqet latency claim in this sparse profile.
- `S-C-495p-5s-9500idle` broker CPU mean: Rovqet 11.822–13.225%, NATS 8.062–8.308%; peak interval: Rovqet 69.709–70.671%, NATS 90.302–101.449%.
- `S-C-495p-5s-9500idle` measured offer→receipt p99: Rovqet 1.435–1.465 ms, NATS 0.837–0.956 ms. This is adverse to a Rovqet latency claim in this sparse profile.

Rovqet's activity CPU includes 10 s protocol heartbeat rounds for 9,900/9,500 idle sessions; NATS uses its internal keepalive, so control-plane cadence is not identical. The memory comparison remains a retained-session cost observation, not a CPU-equivalence claim.

## Historical 1k→10k incremental note

Separate from the current primary: historical high-density runs at source `05898a76f67564437103f0244acf5abd9e6a2040`, 5 s idle hold and no sparse activity. The denominator is 9,000 additional sessions between two different runs, not an incremental slope within one run.

| Backend | Seed | 1k peak MiB | 10k peak MiB | Incremental B/session |
| --- | ---: | ---: | ---: | ---: |
| nats | 42 | 72.86 | 455.81 | 44616.8 |
| nats | 43 | 73.48 | 470.03 | 46201.1 |
| nats | 44 | 75.99 | 399.54 | 37695.5 |
| rovqet | 42 | 15.92 | 106.57 | 10562.2 |
| rovqet | 43 | 16.03 | 106.62 | 10554.5 |
| rovqet | 44 | 16.23 | 105.79 | 10434.8 |

## Validity and evidence

Every run was validated independently from raw journals: exact authenticated identity, continuous retention samples bound to the measured interval, zero Rovqet heartbeat failures, exact 6,000 offers and 30,000 valid unique copies with deterministic identities/digests for B/C, independent oracle replay, broker-scoped sockets and NATS `/connz`, and measured-window resource timing. Rovqet recorded 6,000 `ADMITTED` outcomes per B/C run; NATS Core recorded 6,000 `PublishedUnconfirmed` outcomes. Those publication semantics are distinct and were not combined. Invalid/NOT_RUN reasons are retained in `summary.json`/`checker.json`.

The negative-fixture suite covers missing identity evidence, retained count below requested, missing/malformed resource accounting, truncated journal, invalid sampler timing, client-shed/missing copies, wrong digest/duplicate copy, schedule below 98%, heartbeat failure, and `ADMITTED`/`PublishedUnconfirmed` mislabelling.

Raw run directories are in [`raw.tar.xz`](raw.tar.xz) with [`source-index.json`](source-index.json); exact per-run latency buckets are in [`latency-distributions.jsonl.gz`](latency-distributions.jsonl.gz). `graphs/` contains individual-seed bars, never averaged percentiles. Exact reproduction commands are in [`COMMANDS.md`](COMMANDS.md) and [`manifest.json`](manifest.json); the read-only extraction of receipt percentiles, CPU scope and generator split is in [`METRICS.md`](METRICS.md).

## Limits

- One host, one loopback interface, Linux development profile, plaintext static auth.
- RSS is user-space resident memory; namespace socket memory is not broker-exclusive.
- 60 s measured windows are bounded; no soak, leak, peak-capacity, TLS or production claim.
- Three seeds are independent observations, not a confidence interval or statistical-power result.
- NATS Core has no Rovqet admission/durability/partition semantics; only retained-session cost and Q0 delivery completeness are compared.

