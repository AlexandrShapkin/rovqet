# D-02 semantically constrained comparison — revision 4 corrected matrix

Status: **REVISION-4 CORRECTED MATRIX; D-02 DONE (EXPLORATORY).**
This is exploratory loopback research on one host. Three repetitions per point are a
deterministic exploratory check, not a confidence interval or statistical-power
calculation. D-03 has not started; no public ingress or production optimization was
added. D-01/A07/R0-03 historical evidence is unchanged.

## Executed matrix

```sh
cargo build --release --locked -p rovqet-testkit --bins
python3 benchmarks/run_d02.py \
  --shapes N1-low,N1-moderate,N1-fanout,N1-overload,N1-slow,N4-mixed \
  --repetitions 3 \
  --output benchmarks/results/d02-main-2026-12-13-final \
  --nats-server /tmp/rovqet-nats-server-2.11.10 --verify-release

python3 benchmarks/run_d02.py --shapes N4-isolated-rf1,N4-isolated-rf3 \
  --repetitions 3 \
  --output benchmarks/results/d02-isolated-2026-12-13-final \
  --nats-server /tmp/rovqet-nats-server-2.11.10 --verify-release
```

Predeclared windows: 5 s warm-up / 25 s measured / 12 s drain, seeds 42/43/44, same
host, alternating side order. N1-overload uses the declared 0.5 s/1 s/2 s pressure
window. N1-slow uses the full sustained window but is pressure-only. N4-mixed is
Q0 500/s + Q1 50/s RF1 + Q2 10/s RF3 concurrently on one real three-process NATS
cluster, with the analogous Rovqet Q0/Q1/Q2 lanes. N4-isolated-rf1 and
N4-isolated-rf3 are the isolated 25 s × 3-seed Q1/RF1 and Q2/RF3 finals with the same
producer counts, rates and payloads as the corresponding mixed lanes; both use three
NATS processes and a three-process Rovqet context.

## Provenance

- Main campaign execution: HEAD `3a0b293d089b06c57a094c1b26c105813809c97d`,
  working tree dirty.
- Isolated campaign execution: HEAD `47c3daa463465d250b7dd91fb750669dd927db1f`,
  working tree dirty.
- Corrected replay source: HEAD `f244b2be9d706c9384ddb6bf4a0c75737920aa5b`,
  source clean (untracked `.serena` only), replay binary
  `992b500e8bc9846850f1639d2354acdefe1e3cfa66f868bc9a4822639d7b0f10`.
- NATS Server `v2.11.10`; extracted binary SHA-256
  `60138396dbd173a2f1661132ea6aa3c06aaa937f332eb55a32e6e35107ee26d3`.
- Release archive SHA-256 `e99ddaf76e0de2cce90e22d6cbe78d52f003e5e97d45b934d287af2f867c864e`.
- Source archive SHA-256 `66eea97ada71acff86f52f3e56c53f5e04867e556f863a60e0a7108d9836c3e7`.
- `go version -m`: `go1.24.7`, VCS `14e2916d9695ed91577bbc3352130aec5d28d253`,
  `vcs.modified=false`.
- Every JetStream node reported `sync_always: true`, `sync_interval` 120000000000 ns
  from `/jsz?config=true`; effective stores were on `ext4` under the run output.
- RF1 used one store directory; RF3 used three processes and three store directories.
  Actual stream cluster leaders/replicas, all-member `current` and post-SIGKILL
  restart identities/digests/ack floors are in `summaries.json` and the raw archive.
- D-02 sampled every NATS node and the generator with the existing Linux sampler;
  `resource_evidence.valid` is true for all N4-mixed NATS runs. Pre-restart SIGKILL
  and final SIGTERM exit codes are retained in `process_exits`.

## Pair labels

| Shape | Reps | Metric delivery | Publication ACK | Consumer ACK | Actual RF | Durability |
| --- | --- | --- | --- | --- | --- | --- |
| N1-low | 3 | MATCHED | NOT_COMPARABLE | NOT_COMPARABLE | n/a | NOT_COMPARABLE |
| N1-moderate | 3 | MATCHED | NOT_COMPARABLE | NOT_COMPARABLE | n/a | NOT_COMPARABLE |
| N1-fanout | 3 | MATCHED | NOT_COMPARABLE | NOT_COMPARABLE | n/a | NOT_COMPARABLE |
| N1-overload | 3 | NOT_COMPARABLE | NOT_COMPARABLE | NOT_COMPARABLE | n/a | NOT_COMPARABLE |
| N1-slow | 3 | NOT_COMPARABLE | NOT_COMPARABLE | NOT_COMPARABLE | n/a | NOT_COMPARABLE |
| N4-mixed | 3 | MATCHED | PARTIAL | PARTIAL | Q1=1, Q2=3 | PARTIAL |

Core delivery is matched only on independently received identity/digest copies; Core
publish is `PublishedUnconfirmed` local enqueue, never Rovqet admission or a server
ACK. N1-overload/N1-slow are pressure-policy observations; the table deliberately does
not treat a pressure point as a valid sustained comparison. N4 publication and consumer
ACK remain `PARTIAL`; no per-ACK fsync/quorum barrier was externally demonstrated.

## N1 sustained observations

`offer -> receipt p99` is the aligned delivery clock (not `sent -> receipt`).
`publish ACK p99` is send-to-successful-terminal only; NATS Core has no ACK sample.

| Shape / rep | Side | Actual offered/s | Max measured lateness ns | Offer→receipt p99 ns | Publish ACK p99 ns | Measured copies |
| --- | --- | --- | --- | --- | --- | --- |
| N1-low r1 | Rovqet | 999.983 | 5,806,717 | 1,422,070 | 865,343 | 50,000 |
| N1-low r1 | NATS | 1000.003 | 3,026,905 | 828,836 | UNAVAILABLE | 50,000 |
| N1-low r2 | Rovqet | 1000.000 | 2,392,438 | 1,448,870 | 868,807 | 50,000 |
| N1-low r2 | NATS | 999.987 | 3,872,807 | 838,010 | UNAVAILABLE | 50,000 |
| N1-low r3 | Rovqet | 999.999 | 3,450,743 | 1,423,787 | 854,508 | 50,000 |
| N1-low r3 | NATS | 1000.021 | 2,886,672 | 818,758 | UNAVAILABLE | 50,000 |
| N1-moderate r1 | Rovqet | 1999.949 | 6,643,247 | 12,963,163 | 905,369 | 100,000 |
| N1-moderate r1 | NATS | 2000.105 | 3,482,094 | 983,294 | UNAVAILABLE | 100,000 |
| N1-moderate r2 | Rovqet | 1999.962 | 4,256,799 | 19,180,896 | 1,093,170 | 100,000 |
| N1-moderate r2 | NATS | 1999.974 | 3,649,488 | 1,019,141 | UNAVAILABLE | 100,000 |
| N1-moderate r3 | Rovqet | 1999.964 | 7,290,794 | 19,336,833 | 1,047,336 | 100,000 |
| N1-moderate r3 | NATS | 1999.974 | 2,575,170 | 971,085 | UNAVAILABLE | 100,000 |
| N1-fanout r1 | Rovqet | 20.000 | 14,941,583 | 72,173,426 | 32,901,354 | 500,000 |
| N1-fanout r1 | NATS | 20.001 | 2,278,179 | 31,712,444 | UNAVAILABLE | 500,000 |
| N1-fanout r2 | Rovqet | 20.000 | 15,899,271 | 82,662,944 | 46,327,371 | 500,000 |
| N1-fanout r2 | NATS | 20.000 | 1,288,785 | 31,230,903 | UNAVAILABLE | 500,000 |
| N1-fanout r3 | Rovqet | 20.000 | 12,803,460 | 36,810,217 | 10,950,376 | 500,000 |
| N1-fanout r3 | NATS | 20.001 | 2,221,511 | 30,560,370 | UNAVAILABLE | 500,000 |

Threshold report: actual measured rate must be ≥98% of requested; measured-offer
lateness must be ≤ `max(5 ms, 10% of measured window)` (2.5 s at 25 s). All N1
sustained schedule validations passed. N1-overload r1/r3 NATS completed while Rovqet
showed pressure; N1-overload r2 NATS also showed pressure. All N1-slow runs were
pressure-only. These are retained as pressure observations, not capacity claims.

## N4-mixed observations

| Rep | Side | Q0 offer p99 | Q1 offer p99 | Q2 offer p99 | Q1 ACK p99 | Q2 ACK p99 | Q1 cACK p99 | Q2 cACK p99 | RF observed | Post ack floor Q1/Q2 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| r1 | Rovqet | 5,019,665 | 18,466,044 | 49,189,454 | 17,179,689 | 44,829,971 | 16,430,800 | 50,250,716 | 1 / 3 | n/a |
| r1 | NATS | 864,687 | 4,600,291 | 12,612,821 | 4,366,783 | 7,770,502 | 1,705,951 | 9,528,509 | 1 / 3 | 1500 / 300 |
| r2 | Rovqet | 6,773,580 | 2,814,276,350 | 1,894,093,387 | 1,807,996,680 | 1,429,629,236 | 80,810,193 | 300,793,784 | 1 / 3 | n/a |
| r2 | NATS | 892,138 | 4,473,906 | 13,443,253 | 4,133,434 | 8,846,031 | 1,531,409 | 6,505,393 | 1 / 3 | 1500 / 300 |
| r3 | Rovqet | 138,526,897 | 11,904,473,642 | 6,179,957,652 | 87,814,296 | 70,030,897 | 21,437,937 | 50,140,370 | 1 / 3 | n/a |
| r3 | NATS | 922,961 | 4,751,552 | 15,565,498 | 4,391,124 | 9,880,322 | 1,890,706 | 9,051,452 | 1 / 3 | 1500 / 300 |

N4 mixed delivery was complete in all six side runs. Post-SIGKILL stream last
sequences and ack floors were preserved (Q1 1500/1500, Q2 300/300), stored identities
and digests matched, RF1/RF3 placement was observed, and no run was missing a live
sampler for any node or the generator. The large Rovqet Q1/Q2 latency tails in r2/r3 remain observations and do not support
a stable-latency or capacity claim. Corrected replay removed warmup ACK samples from
the NATS histograms; the corrected NATS ACK p99 values are retained below.

## Isolated Q1/RF1 and Q2/RF3 finals

Both isolated profiles use 5 s warm-up / 25 s measured / 12 s drain, seeds 42/43/44,
and the corrected scheduler/histograms/resources/restart/replay path. RF1 uses a
single-replica stream on a three-process NATS cluster; Rovqet Q1 runs in its
three-broker context with idle Q2 voters. RF3 uses three processes and three voters
on both sides. The topology confound is explicit: isolated RF1 is not a single-process
deployment, and the Rovqet Q1 context still carries idle Q2 infrastructure.

| Shape / rep | Side | Actual offered/s | Max lateness ns | Offer→receipt p99 ns | ACK p99 ns | cACK p99 ns | Missing | Actual RF |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| RF1 r1 | Rovqet | 49.999 | 1,180,119 | 7,981,639 | 7,755,379 | 10,147,935 | 0 | 1 |
| RF1 r1 | NATS | 50.001 | 2,363,082 | 3,467,793 | 3,344,690 | 1,013,623 | 0 | 1 |
| RF1 r2 | Rovqet | 50.001 | 1,479,682 | 2,174,731,031 | 760,355,175 | 18,608,374 | 0 | 1 |
| RF1 r2 | NATS | 49.999 | 1,599,782 | 3,938,007 | 3,645,771 | 1,205,992 | 0 | 1 |
| RF1 r3 | Rovqet | 49.999 | 3,265,883 | 11,560,138 | 7,908,193 | 10,082,959 | 0 | 1 |
| RF1 r3 | NATS | 50.000 | 1,618,796 | 3,546,972 | 3,383,561 | 1,120,355 | 0 | 1 |
| RF3 r1 | Rovqet | 10.000 | 1,474,227 | 47,086,034 | 42,083,431 | 52,865,958 | 0 | 3 |
| RF3 r1 | NATS | 10.000 | 1,969,366 | 12,516,188 | 8,200,830 | 5,219,414 | 0 | 3 |
| RF3 r2 | Rovqet | 10.000 | 1,206,687 | 45,588,242 | 41,143,116 | 51,833,824 | 0 | 3 |
| RF3 r2 | NATS | 10.000 | 1,571,351 | 16,038,231 | 10,425,758 | 5,690,111 | 0 | 3 |
| RF3 r3 | Rovqet | 10.000 | 1,512,450 | 46,258,260 | 44,204,666 | 51,872,942 | 0 | 3 |
| RF3 r3 | NATS | 10.000 | 2,132,158 | 12,019,341 | 8,631,201 | 8,453,433 | 0 | 3 |

All six isolated pairs are delivery `MATCHED`, publication/durability `PARTIAL`,
consumer ACK `PARTIAL`, actual RF `MATCHED`. The RF1 Rovqet r2 offer→receipt and ACK
tails above one second are retained as latency observations; no stable-latency claim
is made. Corrected replay removed the warmup samples that had inflated the original
NATS ACK histograms.

### Isolated resource samples (representative RF1 r1)

Exact per-run resource files and `/proc` samples are in the archive. CPU means cover
sampled process lifetime (including setup/drain), not steady state.

| Side | Process | RSS min–max MB | CPU mean % | CPU peak interval % | FD max | Loopback RX/TX MB | Namespace socket-mem max MB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Rovqet | broker | 9.72–10.82 | 11.73 | 48.71 | 28 | 3.92 / 3.92 | 1.45 |
| Rovqet | Q1 generator | 3.97–28.54 | 3.87 | 19.37 | 21 | shared | shared |
| Rovqet | voter-2 | 9.50 | 0.76 | 9.91 | 14 | shared | shared |
| Rovqet | voter-3 | 9.02 | 0.78 | 9.88 | 13 | shared | shared |
| NATS | node-1 | 16.83–23.43 | 0.63 | 89.28 | 18 | 13.49 / 13.49 | 0.41 |
| NATS | Q1 generator | 4.38–44.76 | 3.65 | 38.63 | 11 | shared | shared |
| NATS | node-2 | 16.18–21.03 | 0.25 | 29.58 | 17 | shared | shared |
| NATS | node-3 | 17.10–22.24 | 0.43 | 49.63 | 19 | shared | shared |

All six isolated NATS runs had `resource_evidence.valid=true` with 532–550 samples.
Loopback and socket-memory counters are namespace aggregates, not broker-exclusive.

### Isolated-vs-mixed p99

`isolated-vs-mixed.json` contains every per-rep lane comparison. Key observations:

- NATS RF1 isolated offer→receipt p99 is 3.47–3.94 ms versus mixed q1 4.47–4.75 ms.
- NATS RF3 isolated offer→receipt p99 is 12.02–16.04 ms versus mixed q2 13.44–15.57 ms.
- Rovqet RF3 isolated offer→receipt p99 is 45.6–47.1 ms versus mixed q2 49.2 ms
  (r1), 1.89 s (r2) and 6.18 s (r3). The mixed r2/r3 spikes are not reproduced in
  the isolated RF3 runs.
- Rovqet RF1 isolated r2 still shows a 2.17 s p99, so isolation alone does not remove
  the long-tail risk.
- These are same-lane p99 observations under explicit topology/context confounds, not
  causal attribution to isolation.

## Execution state, source pin and corrected replay

Execution state is read from each source manifest, not from the clean D-01 base:

- Main campaign: HEAD `3a0b293d089b06c57a094c1b26c105813809c97d`, working tree
  dirty at execution.
- Isolated campaign: HEAD `47c3daa463465d250b7dd91fb750669dd927db1f`, working tree
  dirty at execution.
- The earlier `75826f3` reference was the clean repository base, not the execution
  revision. It is corrected here.

The detailed per-artifact pin table and UNVERIFIED labels are in
[SOURCE-PIN.md](SOURCE-PIN.md). Summary:

- NATS Server is pinned by release/source archive SHA-256 and the extracted binary
  SHA-256; this is **PROVEN**.
- The Rovqet broker execution SHA-256 `79f1689f…` was reproduced by a clean release
  build at the later commits; broker source bytes are **PROVEN** for that binary.
- Original D-01 (`e75d24dd…`) and testkit (`d85d4be8…`) execution binaries were
  reproduced exactly by clean builds at `f997f54`/`8424135`; their compiled source
  bytes are **PROVEN**. The original D-02 binary (`13ccf76c…`) was not reproduced by
  later clean builds, so its measurement-time source bytes remain **UNVERIFIED**.
  Execution binary hashes remain recorded in the source manifests.
- Python harness source bytes at execution were dirty and not captured;
  **UNVERIFIED**. This does not affect raw journals or the corrected replay inputs.

Corrected replay (offline, no live rerun):

- `fix(d02): exclude warmup from PubAck histogram replay` at
  `29a4fdfea99fc36285e9aa394443912607714823`; final replay source state
  `f244b2be9d706c9384ddb6bf4a0c75737920aa5b`, source clean, untracked `.serena`
  present, replay binary SHA-256
  `992b500e8bc9846850f1639d2354acdefe1e3cfa66f868bc9a4822639d7b0f10`.
- Nine archived JetStream runs were replayed from unchanged `generator/events.jsonl`
  and `evidence.json`; raw SHA-256 before/after matched for every run.
- Original oracle output is preserved as `summary.measurement.json`; corrected output
  is `summary.json`; per-run `replay-correction.json` and aggregate
  `replay-corrections.json` retain old/new counts/p99 and both binary/revision
  identities.
- Every Q1 corrected PubAck count is 1250 measured successful offers (old 1500 with
  250 warmup); every Q2 count is 250 (old 300 with 50 warmup). Counts reconcile for
  all nine runs.
- The remaining 39 sides were replayed from clean committed source
  `e5ebc90fa115feb35366c6f255f380afc4bfd7bf`: 30 Core/Q0 sides and 9 Rovqet D-01
  durable/mixed sides. Outcomes: 29 PASS and 10 `EXPECTED_INVALID_PRESSURE`; no
  unexpected divergence. The ten pressure cases were N1-overload/N1-slow sides whose
  raw JSONL replayed consistently but whose original performance status is
  invalid-for-performance by declaration. Q0 replay uses testkit `d85d4be8…`; D-01
  replay uses `e75d24dd…`. D-01 original summaries are preserved as
  `summary.measurement.json`; corrected outputs are `summary.json`.
- Aggregate replay coverage is 48 sides: 38 PASS and 10 expected pressure-invalid;
  raw event/persisted hashes were unchanged for every replay. See
  `replay-coverage.json` and `replay-corrections-all.json`.
- Representative p99 corrections: mixed Q1 r3 `1747.424 ms -> 4.391 ms`; isolated RF1
  r3 `923.963 ms -> 3.384 ms`; mixed Q2 r3 `924.834 ms -> 9.880 ms`; mixed Q2 r1
  `8.433 ms -> 7.770 ms`. All tables/graphs below use corrected replay outputs.

## Harness corrections retained in this revision

- The pre-main N1-fanout r3 rejection and N4 r1/r2 JetStream 503/consumer-settlement
  failures from the first execution are retained in
  `pre-fix-invalid-manifest.json`. They were not hidden. The 503 was a consumer/leader
  readiness race; the generator now waits for stream/consumer readiness and retries
  transient 503/no-responder fetch errors. Schedule origin is offset past setup so
  stream creation is not counted as generator lateness.
- An initial isolated run set had every Rovqet side `INVALID` because disabled-lane
  validity was included in the overall D-01 report; the enabled-lane-only validity
  fix was applied and the isolated matrix rerun. The pre-fix statuses are retained in
  `pre-fix-isolated-invalid-manifest.json`.
- The initial smoke-only M1 evidence is historical and is not relabelled as a main
  result. It remains in `benchmarks/evidence/d02-initial-smoke/`.
- `N2`, `N3`, `N5` definitions remain historical smoke-only entries in the profile
  file.

## Validation performed

```sh
cargo fmt --all -- --check
cargo check --workspace --locked
cargo test -p rovqet-testkit --locked
cargo test --workspace --locked
cargo build --release --locked -p rovqet-testkit --bins
python3 scripts/check_docs.py
python3 -m unittest discover -s benchmarks -p 'test_*.py'
git diff --check
python3 benchmarks/replay_d02_corrected.py \
  --results benchmarks/results/d02-main-2026-12-13-final \
            benchmarks/results/d02-isolated-2026-12-13-final \
  --output benchmarks/evidence/d02-nats-comparison/replay-corrections.json
python3 benchmarks/merge_d02_evidence.py \
  --results benchmarks/results/d02-main-2026-12-13-final \
            benchmarks/results/d02-isolated-2026-12-13-final \
  --output benchmarks/evidence/d02-nats-comparison
python3 benchmarks/verify_d02_evidence.py
```

Observed: formatting passed; `rovqet-testkit` library 37 tests passed (including the
warmup PubAck parity fixture, schedule validity, RunEnd rejection, multi-lane evidence
and negative fixtures); full workspace tests passed; release build passed; 36 Python
benchmark tests passed; `verify_d02_evidence.py` passed with 48 runs / 24 pairs / 48
summaries and all listed checksums valid. The local bounded CI-shaped RF1/RF3 smoke (0.2 s/0.5 s) also
completed both sides.

A new `d02-harness` job in `.github/workflows/fast.yml` runs the docs rubric, format,
workspace check, testkit tests, Python fixtures, canonical manifest/oracle/checksum
verification, diff check, pinned NATS install, release smoke build, and bounded
isolated RF1/RF3 smokes. GitHub `fast` run
[49156364345](https://github.com/AlexandrShapkin/rovqet/actions/runs/49156364345) on
`11be84cb73c221a4310fae98b6944b06060ec488` succeeded in all jobs: docs, rust,
d02-harness, q1-q2-wire, q2-publish, q1-q2-isolation and c07-fault-gate.

## Archive and reproduction

`raw-evidence.tar.xz.part-aa` and `raw-evidence.tar.xz.part-ab` contain the final
main and isolated raw trees: per-run JSONL events, exact histograms, resources,
configs, pre/post restart checks, oracle inputs/outputs and `persisted.json`. Q1/Q2 WAL
segments, NATS JetStream store files and broker binaries are intentionally excluded;
they are not replay inputs. The parts are split only because GitHub rejects a single
file over 100 MB.

```sh
cd benchmarks/evidence/d02-nats-comparison
cat raw-evidence.tar.xz.part-* > /tmp/d02-raw-evidence.tar.xz
tar -tJf /tmp/d02-raw-evidence.tar.xz | head
# extract under benchmarks/results and rerun merge_d02_evidence.py for reproduction
sha256sum -c checksums.sha256
```

The `graphs/` set separates Core delivery, Rovqet Q0 PUB_ACK, JetStream Q1/Q2
delivery and JetStream STORED_ACK, uses logarithmic p99 scales, and keeps the protocol
boundaries visible. The full exact histograms remain in the raw archive.

## Limitations

1. One host, three process repetitions, no confidence interval or production SLO.
2. Per-ACK fsync/quorum durability is not externally demonstrated; publication and
   consumer ACK remain `PARTIAL`. SIGKILL/restart and `/proc` samples are supporting
   observations, not a power-loss or physical-failure proof.
3. N1-overload and N1-slow are pressure/policy observations. NATS Core and Rovqet have
   no equivalent drop/credit policy; no winner is selected.
4. N4-mixed uses analogous, not identical, routing/ACK implementations. Delivery is
   compared by identities/digests; ACK classes are not equated.
5. The raw archive is split across two committed parts; the local fully expanded tree
   remains in the ignored `benchmarks/results/` path.
