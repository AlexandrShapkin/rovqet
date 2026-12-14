# Q2 persistence decomposition and exact state encoder — 2026-12-14

Status: **diagnostic evidence only.** No durability, format, ordering, snapshot,
recovery or wire contract change beyond an encoder that reproduces the historic bytes
exactly. One host, loopback, ext4; no production, capacity or physical-failure claim.
Narrative and context: `benchmarks/evidence/post-mvp-performance/REPORT.md` §9.

## Source pins and release binaries

| Role | Source commit | `rovqet` broker SHA-256 |
| --- | --- | --- |
| Instrumented baseline (two-pass encoder) | `4563649772a3ab204de9665ce31ea5be9a0243aa` | `844dcdd2926795ce45cf6c62cfd9afe44e4f9c45a898babbd135a584ccc8eec5` |
| Candidate (single-pass, exact bytes) | `239954573ca1cd9a7173c8706886fbaaacbbd16b` | `b94f84255c2fe61909cb36260718bf6b02313c7af93f1c3f73ca4d03ce10ab08` |

Generator, `read_q1`, `q1_cursor` and testkit were unchanged:
`dab219ae…b31cd20`, `c0aac6c1…c0c51`, `9de39abe…8802a`,
`52bb2629…27ad26`. The tree was clean except untracked `.serena/`.

Host: 4 logical CPUs (Intel i3-9100F), 31.7 GB RAM, Linux 7.0.0-44, ext4 under
`benchmarks/results`; all listeners loopback.

## Workload

Three real voters with separate data directories and independent `state.json` files.
Q2-only (`P3`): 10 msg/s, 256 B payload, 25 s measured, 5 s drain, warm-up 0 s / 16 s /
64 s at the same rate gives 0 / ~160 / ~640 committed records before the window
(250 / 410 / 890 messages per voter including the 250 measured). Seeds 42/43/44.
The mixed arm (`P4-long-conservative`) is unchanged: Q0 500/s, Q1 50/s, Q2 10/s,
5 s warm-up / 25 s measured / 12 s drain, same 3 seeds.

## Files

| File | Content |
| --- | --- |
| `corpus.json` | Exact same-index stage pairing for all 21 runs: per-node counts and nearest-rank p50/p90/p99/min/max for apply, persist, encode, preimage, hash, container, clone, tmp write, file fsync, rename, directory fsync and shared clone; userspace byte counts; apply-class counts; oracle status; resources; baseline/candidate pairs; mixed proposal overlap and identity joins. |
| `mixed-generator-stages-seed42/43/44.json` | `diagnose_stages.py` per-message generator output for the three mixed runs (offer→send, send→ACK, offer→ACK, delivery, consumer ACK, blocked-behind-predecessor-ACK). |
| `raw-inputs.tar.xz` | Journals, generator events/summaries, resources, run/persisted/manifest/metadata and stage analyses of all 21 runs. Excludes Q1/Q2 store directories and binaries. |
| `raw-inputs.sha256` | One SHA-256 per archived file (298 files). |
| `raw-inputs.tar.xz.sha256` | Archive SHA-256: `69ac7c3e9e23932374cd61f2e86f2d50e71bcc34c5e6a72e429baa14c9d71d57`. |

The transmitted archive never contains a store, a WAL or a binary. Raw run directories
remain under `benchmarks/results/q2-persistence-2026-12-14/` (untracked, 438 MB) and can
be re-created from the archive except for the stores the oracle reads.

## Baseline stage decomposition (valid runs; per-voter range, ms)

| Preload | persist p50 / p99 | encode p50 | preimage ser. p99 | sha256 p99 | 2nd container ser. p99 | clone p99 | tmp write p99 | file fsync p99 | rename p99 | dir fsync p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 14.41–15.76 / 27.45–30.28 | 9.91–10.36 | 4.90–6.22 | 10.92–11.51 | 4.37–4.69 | 0.20–0.26 | 0.52–0.78 | 5.27–6.63 | 0.59–1.02 | 3.57–4.39 |
| 160 | 19.61–22.45 / 42.37–49.88 | 14.18–16.32 | 9.57–16.37 | 17.01–18.88 | 6.88–7.69 | 0.30–0.35 | 0.72–1.50 | 6.81–9.69 | 1.25–1.47 | 3.56–4.75 |
| 640 (seed 44 only valid) | 29.34–30.20 / 74.58–76.67 | 21.72–22.01 | 21.04–22.43 | 30.98–32.42 | 11.18–12.37 | 0.51–0.57 | 1.25–2.79 | 13.21–14.03 | 2.01–2.95 | 5.00–7.81 |

Same-sample `persist − (encode + tmp write + file fsync + rename + dir fsync)` p99 was
0.15–0.61 ms in every valid run; 0 sub-stage spans fell outside their persist span and 0
component-order violations were observed. Percentiles are never summed or subtracted:
the component p99 values are separate populations.

State size grows 420,649–421,118 B (H0), 690,044–690,337 B (H160), 1,498,310 B (H640).
`q2_state_encoded_bytes == q2_state_write_bytes ==` final `state.json` size in every
run, and `encoded > preimage` by the container wrapper in every persist.

## Candidate comparison (valid matched seeds, per-voter range, ms)

| Preload / seed | persist p50 base → candidate | persist p99 base → candidate | encode p50 base → candidate | container p99 base → candidate |
| --- | ---: | ---: | ---: | ---: |
| 0 / 42 | 14.92–15.38 → 12.59–13.39 | 27.89–28.57 → 24.93–25.06 | 10.03–10.24 → 7.70–7.96 | 4.37–4.65 → 0.19–0.23 |
| 0 / 43 | 14.41–15.76 → 12.21–13.11 | 27.45–30.28 → 22.74–24.82 | 9.92–10.36 → 7.73–7.94 | 4.54–4.69 → 0.19–0.27 |
| 0 / 44 | 14.60–15.66 → 12.10–13.29 | 27.59–28.81 → 23.35–25.71 | 9.91–10.34 → 7.55–7.92 | 4.42–4.47 → 0.24–0.53 |
| 160 / 43 | 19.61–20.42 → 18.09–19.14 | 42.40–46.91 → 41.36–45.43 | 14.18–14.50 → 12.68–13.10 | 6.88–7.08 → 0.27–0.95 |
| 160 / 44 | 21.88–22.45 → 17.92–19.17 | 46.28–49.88 → 35.03–37.51 | 15.90–15.97 → 12.81–13.32 | 7.39–7.69 → 0.27–0.42 |
| 640 / 44 | 29.34–30.20 → 23.96–25.01 | 74.58–76.67 → 70.19–77.10 | 21.72–22.01 → 16.28–17.34 | 11.18–12.37 → 0.40–0.61 |

The encoder is material: persist p50 falls 15–17 % at H0 and H640 seed 44 and 6–18 % at
H160 seeds 43/44; encode p50 falls 7–26 % (the candidate H160 seed-42 outlier of −34 %
is excluded because that run carried its own fsync stall); the second serialization and
the clone disappear. End-to-end persist p99 at H640 is dominated by fsync/dir-sync
variance and is not improved consistently. H640 seed 42/43 baselines were INVALID and
are not used for deltas. Candidate H160 seed 42 carried an observed storage-stall tail
(fsync p99 122–144 ms) but completed; H640 seeds 42/43 also completed.

## Validity (preserved, not averaged away)

- Baseline: 7/9 COMPLETE. H640 seed 42 and 43 ended `ack: OutcomeUnknown`
  (generator exit 1). Seed 42: 890 messages on every voter, cursors 758; fsync p99
  124–144 ms (max 374–515 ms), dir fsync p99 121–127 ms (max 243–409 ms), persist p99
  279–302 ms (max 621–793 ms). Seed 43: 848 messages, cursors 843; persist p99
  67–72 ms, no multi-hundred-ms sync tail. No cause is attributed.
- Candidate: 9/9 COMPLETE, all three voters equal message sets and completed cursors.
  Two extra completions are an observation, not proof that the encoder prevents the
  timeout.
- All 21 diagnostics journals were non-truncated and non-failed. The only pairing
  problems are 6 duplicate `q2_log_append` index pairs in the invalid H640 seed-43
  tail (state stages unaffected); they are retained, not repaired.

## Mixed stall reproduction (seed 44 reproduced)

| Seed | Q1 offer→send p99 / blocked | Q1 send→ACK p99 | Q2 offer→send p99 / blocked | Q2 send→ACK p99 | Q2 broker propose p99 / max | persist overlap p99 | log overlap p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 42 | 0.69 ms / 0 | 17.65 ms | 0.11 ms / 0 | 41.25 ms | 39.4 ms / 44.0 ms | 28.5 ms | 3.3 ms |
| 43 | 0.48 ms / 0 | 19.01 ms | 0.06 ms / 0 | 43.28 ms | 41.5 ms / 44.8 ms | 31.0 ms | 2.9 ms |
| 44 | 1,509.12 ms / 139 | 548.07 ms | 991.68 ms / 18 | 1,192.30 ms | 836.0 ms / 1,390.6 ms | 362.1 ms | 494.2 ms |

Seed 44 Q1 offer→ACK p99 1,708.82 ms and Q2 offer→ACK p99 1,391.76 ms; 139/18
measured messages waited behind their exact same-publisher predecessor ACK. Seeds
42/43 did not reproduce a multi-second Q1/Q2 tail and are preserved. For seed 44 the
broker proposal duration accounts for a p50 0.970 ratio of the generator's own
send→ACK duration (300/300 joined by message id), and Q1 append+sync accounts for a
p50 0.824 ratio (1,500/1,500 joined by producer identity), with one 460 ms sync span.
Overlap is same-process only; no replication, scheduler, GC or CPU cause is claimed.

## Instrumentation limits

- Opt-in and off by default; the added observer calls sit on the apply/persist path and
  add ~15 records per persist. The journal has a 4,096-record queue and a 250,000-record
  cap; the largest journal observed was ~75,000 records, so no truncation occurred.
- Durations are two `Instant` samples inside one process; the closing sample includes
  the observer's own record/format cost (microseconds). Same-process overlap is exact
  containment, not causal attribution and not additive across percentiles.
- Userspace bytes are exact from the encoder. OS-level `write_bytes`/`wchar` come from
  the existing per-process `/proc` sampler over the whole process lifetime and include
  concurrent Raft log writes; per-persist OS bytes and physical device flush/queue
  attribution are UNAVAILABLE.
- The Q2 fsync span is the `state.json` temp-file fsync; the Q1 sync span remains the
  whole-log barrier (all segments, manifest and directory), so the two are not
  interchangeable. No WAL `server_timestamp` is used as a latency clock.
- No cross-process timestamp subtraction: generator and broker clocks are independent;
  only identity joins, within-process durations and their ratios are reported.
