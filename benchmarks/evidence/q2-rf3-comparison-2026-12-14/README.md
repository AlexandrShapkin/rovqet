# Matched isolated RF3 Q2 comparison — 2026-12-14

Status: **bounded tested-outcome evidence only.** No superiority, production capacity,
equivalent-ACK or equivalent-durability claim. One host, loopback, ext4, 4 logical CPUs;
RF3 is three processes, not three physical failure domains.

Predeclaration: `benchmarks/POST-MVP-PERFORMANCE-PLAN.md` §8 (commit `73de8b5`).
Sources: diag-off campaign `73de8b5`; diag-on campaign `9149565` (D-02 runner forwards
the opt-in journal). Rovqet broker `b94f8425…0ab08` (encoder candidate, unchanged in
both campaigns). NATS Server v2.11.10, binary SHA-256
`60138396dbd173a2f1661132ea6aa3c06aaa937f332eb55a32e6e35107ee26d3`, release archive
`e99ddaf76e0de2cce90e22d6cbe78d52f003e5e97d45b934d287af2f867c864e`. The runner
records `working_tree_dirty=true` only because pre-existing untracked `.serena/` is
present; tracked source was clean.

## Workload and pair rule

`N4-isolated-rf3`, unchanged: Q2 only, four producers to one durable group, 10 msg/s,
256 B, 5 s warm-up / 25 s measured / 12 s drain, seeds 42/43/44; Rovqet three-voter
group (P3) and NATS JetStream stream with `replicas=3` on three loopback nodes. Every
side offered 300 messages (50 warm-up + 250 measured) and delivered/acknowledged all
250 measured identities; no missing, duplicate, corrupt or unexpected identities.

A pair is latency-comparable only if both sides are COMPLETE and the measured identity
sets are exactly expected. All six pairs qualify; none is excluded. Publication ACK and
consumer ACK remain **PARTIAL/not equivalent** (JetStream PubAck is a stored
acknowledgement, not a per-ACK fsync or quorum proof), and durability remains PARTIAL.
No percentile is averaged or subtracted across sides.

## Diag-on matched results (used for persistence; 250 measured per side)

| Seed | Side | Pub ACK p50 / p99 | cACK p50 / p99 | Committed/stored | Delivered | cACKs |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 42 | Rovqet | 25.845 / 38.073 ms | 27.071 / 55.989 ms | 300 COMMITTED_QUORUM | 250 | 300 |
| 42 | NATS JS | 5.762 / 8.133 ms | 3.528 / 5.963 ms | 300 stored | 250 | 250 |
| 43 | Rovqet | 25.716 / 36.924 ms | 27.016 / 51.637 ms | 300 COMMITTED_QUORUM | 250 | 300 |
| 43 | NATS JS | 5.822 / 8.383 ms | 4.017 / 6.818 ms | 300 stored | 250 | 250 |
| 44 | Rovqet | 24.183 / 36.016 ms | 25.960 / 49.228 ms | 300 COMMITTED_QUORUM | 250 | 300 |
| 44 | NATS JS | 5.800 / 715.826 ms | 3.586 / 10.333 ms | 300 stored | 250 | 250 |

NATS seed 44 has a 715.8 ms PubAck p99 (max 765.3 ms) and a 273.4 ms cACK p99 in the
diag-off replicate; the diag-on run shows the PubAck tail and a normal cACK tail. This
is an observed tested outcome, not a stable superiority or inferiority property. The
diag-off replicate (all six sides COMPLETE) had Rovqet PubAck p99 37.099–38.351 ms and
cACK p99 48.897–50.367 ms, within run noise of diag-on; it is retained but not used for
persistence.

## Rovqet same-process persistence (diag-on; exact populations)

Three voters × 602 persists each: 300 publication applies + 300 consumer-ACK applies +
3 membership/noop applies, with **0** class-count mismatches. State file
504,804–505,266 B; encoded bytes equal written bytes and final `state.json` in every
voter; 0 containment/order violations; same-sample unaccounted p99 0.170–0.425 ms.

| Stage (9 voter-runs) | p50 | p99 |
| --- | ---: | ---: |
| persist total | 12.86–15.25 ms | 27.74–31.03 ms |
| encode total | 8.11–9.71 ms | 20.04–22.71 ms |
| sha256 | — | 13.36–13.69 ms |
| preimage serialization | — | 6.68–8.76 ms |
| container assembly | — | 0.23–0.79 ms |
| temp write | — | 0.57–0.99 ms |
| file fsync | — | 5.40–8.78 ms |
| rename | — | 0.65–1.06 ms |
| dir fsync | — | 3.88–5.66 ms |
| apply total | — | 28.38–31.45 ms |

## Baseline/candidate context (E7, same 3-voter persistence path)

Populations: 250 measured publications and 250 measured consumer ACKs per run; the
persistence counters cover all applied entries (H0 502, H160 ~800, H640 ~1,681 per
voter: 250 publications + 250 cACKs + membership/noop).

| Run | Side | Pub ACK p50 / p99 | cACK p50 / p99 |
| --- | --- | ---: | ---: |
| H0 r1/r2/r3 | baseline | 24.28–24.41 / 37.09–37.89 ms | 26.33–27.13 / 44.10–45.90 ms |
| H0 r1/r2/r3 | candidate | 21.70–22.21 / 32.11–35.06 ms | 23.33–24.36 / 45.09–47.34 ms |
| H160 r2/r3 | baseline | 36.90–37.13 / 56.79–1,653.32 ms | 35.23–38.29 / 69.01–125.49 ms |
| H160 r2/r3 | candidate | 33.20–34.32 / 52.57–61.76 ms | 32.75–35.18 / 47.93–69.64 ms |
| H640 r3 | baseline | 71.92 / 2,682.62 ms | 67.31 / 1,218.89 ms |
| H640 r3 | candidate | 62.26 / 1,254.92 ms | 58.34 / 137.53 ms |

Persistence p50 fell 15–17 % at H0 and H640 seed 44 and 6–18 % at H160 seeds 43/44;
p99 tails remain dominated by fsync/dir-sync variance and unexplained seconds-scale
publication/ACK stalls, so no end-to-end p99 claim is made. The two INVALID H640
baseline runs (seeds 42/43) and their exclusion from deltas are preserved in the E8
evidence and report §9.

## Write amplification and resources

Rovqet exact userspace `state.json` writes: 151.96–152.17 MB per voter. Process-level
`/proc` OS write bytes: 180.5–182.5 MB per voter, an observed aggregate ratio of
1.19–1.20× including concurrent Raft log writes and filesystem journaling. Per-persist
OS bytes and physical-device write amplification are **UNAVAILABLE**.

Rovqet: leader CPU mean 27.7–29.8 %, other voters 20.3–22.2 %; RSS max 16.2–19.3 MB.
NATS: CPU mean 0.2–0.6 %, RSS max 20.9–22.2 MB; its `/proc` IO counters cross a
post-run SIGKILL/restart with pid substitution, so NATS OS write bytes and JetStream
disk writes are **UNAVAILABLE**.

## Recovery timing and replay scope

Recovery/startup **duration was not measured** in either campaign; targeted correctness
tests cover persisted-state recovery, snapshot round trip/install, payload-loss refusal
and three-voter restart/recovery. The D-02 side oracle summaries (and NATS evidence/
replay) are authoritative for counts and identities; the generic testkit replay is not
applicable to this generator config (it expects a run_q0 `endpoint` field). No format,
ordering, recovery or snapshot contract changed.

## Files

- `SUMMARY.json` — compact per-seed/side metrics, persistence stages, resources,
  write-amplification accounting, pair rule and limits.
- `raw-inputs.tar.xz` — both campaigns' run/persisted/manifest/metadata, generator
  events/summaries/diagnostics, resources, NATS evidence and server journals; no stores
  or binaries. Hash and 298-file index in the sibling files.
