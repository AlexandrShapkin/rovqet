# D-02 semantically constrained comparison — revision 2 main matrix

Status: **MAIN MATRIX EXECUTED, NOT PUSHED, NOT A PRODUCTION/H1/PERF/VAL-01 CLAIM.**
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
```

Predeclared windows: 5 s warm-up / 25 s measured / 12 s drain, seeds 42/43/44, same
host, alternating side order. N1-overload uses the declared 0.5 s/1 s/2 s pressure
window. N1-slow uses the full sustained window but is pressure-only. N4-mixed is
Q0 500/s + Q1 50/s RF1 + Q2 10/s RF3 concurrently on one real three-process NATS
cluster, with the analogous Rovqet Q0/Q1/Q2 lanes.

## Provenance

- Base Git SHA at execution: `75826f37627aafb22b083d72fc3751bd515f2415`; working
  tree dirty because the revision-2 harness changes were not yet committed.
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
| r1 | NATS | 864,687 | 4,600,291 | 12,612,821 | 4,366,783 | 8,433,445 | 1,705,951 | 9,528,509 | 1 / 3 | 1500 / 300 |
| r2 | Rovqet | 6,773,580 | 2,814,276,350 | 1,894,093,387 | 1,807,996,680 | 1,429,629,236 | 80,810,193 | 300,793,784 | 1 / 3 | n/a |
| r2 | NATS | 892,138 | 4,473,906 | 13,443,253 | 4,513,912 | 10,121,034 | 1,531,409 | 6,505,393 | 1 / 3 | 1500 / 300 |
| r3 | Rovqet | 138,526,897 | 11,904,473,642 | 6,179,957,652 | 87,814,296 | 70,030,897 | 21,437,937 | 50,140,370 | 1 / 3 | n/a |
| r3 | NATS | 922,961 | 4,751,552 | 15,565,498 | 1,747,423,885 | 924,833,668 | 1,890,706 | 9,051,452 | 1 / 3 | 1500 / 300 |

N4 mixed delivery was complete in all six side runs. Post-SIGKILL stream last
sequences and ack floors were preserved (Q1 1500/1500, Q2 300/300), stored identities
and digests matched, RF1/RF3 placement was observed, and no run was missing a live
sampler for any node or the generator. The large Q1/Q2 latency tails in r2/r3 — and
the NATS Q1/Q2 ACK tails in r3 — are retained as observations; they do not support a
stable-latency or capacity claim. This repeats the provisional nature of the D-01
conservative mixed-lane p99 spike.

## Harness corrections retained in this revision

- The pre-main N1-fanout r3 rejection and N4 r1/r2 JetStream 503/consumer-settlement
  failures from the first execution are retained in
  `pre-fix-invalid-manifest.json`. They were not hidden. The 503 was a consumer/leader
  readiness race; the generator now waits for stream/consumer readiness and retries
  transient 503/no-responder fetch errors. Schedule origin is offset past setup so
  stream creation is not counted as generator lateness.
- The initial smoke-only M1 evidence is historical and is not relabelled as a main
  result. It remains in `benchmarks/evidence/d02-initial-smoke/`.
- `N2`, `N3`, `N5` definitions remain historical smoke-only entries in the profile
  file.

## Validation performed

```sh
cargo fmt --all -- --check
cargo test -p rovqet-testkit --lib --locked
cargo test --workspace --locked
cargo build --release --locked -p rovqet-testkit --bins
python3 -m unittest discover -s benchmarks -p 'test_*.py'
python3 benchmarks/summarize_d02.py \
  --results benchmarks/results/d02-main-2026-12-13-final \
  --output benchmarks/evidence/d02-semantic-comparison
```

Observed: formatting passed; `rovqet-testkit` library 36 tests passed (including
schedule-validity, RunEnd rejection, multi-lane evidence and negative fixtures); full
workspace tests passed; release build passed; 36 Python benchmark tests passed.
`summarize_d02.py` produced 36 compact run summaries and 18 pairs from the executed
matrix.

## Archive and reproduction

`raw-evidence.tar.xz.part-aa` and `raw-evidence.tar.xz.part-ab` contain the complete
final raw tree (`manifest.json`, per-run JSONL events, exact histograms, resources,
configs, pre/post restart checks, oracle inputs and outputs). The parts are split only
because GitHub rejects a single file over 100 MB.

```sh
cd benchmarks/evidence/d02-semantic-comparison
cat raw-evidence.tar.xz.part-* > /tmp/d02-raw-evidence.tar.xz
tar -tJf /tmp/d02-raw-evidence.tar.xz | head
# extract under benchmarks/results and rerun summarize_d02.py for reproduction
sha256sum -c checksums.sha256
```

`graphs/offer-to-receipt-p99.svg` and `graphs/publish-ack-p99.svg` are derived only
from the observed summaries. The full exact histograms remain in the raw archive.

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
