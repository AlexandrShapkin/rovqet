# D-02 initial harness and smoke evidence

Status: **INITIAL HARNESS / SMOKE ONLY.** This bundle is not the main N1–N5 campaign,
not D-02 completion, not D-03, not a production/H1/PERF/VAL-01 qualification and not a
capacity or statistical result. The predeclared main windows remain 5 s warm-up, 25 s
measured and 12 s drain with three seeds. The executed smoke used 1 s warm-up, 2 s
measured and 3 s drain with one repetition to validate the harness and its honesty
checks before any main matrix.

## Executed command

```sh
cargo build --release --locked -p rovqet-testkit --bins
python3 benchmarks/run_d02.py --shapes N1,N2,N3,N4,N5,M1 --repetitions 1 \
  --warmup-secs 1 --steady-secs 2 --drain-ms 3000 \
  --output benchmarks/results/d02-initial-smoke-final \
  --nats-server /tmp/rovqet-nats-server-2.11.10 --verify-release
```

Every one of the 12 side runs (six shapes × two sides) is `COMPLETE`. The compact
status, pair labels, provenance and per-lane counts are in `manifest.json` and
`summaries.json`. The full raw 60 MB event/resource/store evidence remains local under
the ignored `benchmarks/results/d02-initial-smoke-final` path.

## Observed provenance

- Base Git SHA at execution: `75826f37627aafb22b083d72fc3751bd515f2415`
  (working tree dirty; the D-02 implementation was not yet committed).
- NATS Server binary: `/tmp/rovqet-nats-server-2.11.10`.
- Exact version: `nats-server: v2.11.10`.
- Extracted binary SHA-256:
  `60138396dbd173a2f1661132ea6aa3c06aaa937f332eb55a32e6e35107ee26d3`.
- Release archive SHA-256 checked at run time:
  `e99ddaf76e0de2cce90e22d6cbe78d52f003e5e97d45b934d287af2f867c864e`.
- Source archive SHA-256 checked at run time:
  `66eea97ada71acff86f52f3e56c53f5e04867e556f863a60e0a7108d9836c3e7`.
- `go version -m` reports `go1.24.7`, `github.com/nats-io/nats-server/v2`, VCS revision
  `14e2916d9695ed91577bbc3352130aec5d28d253`, VCS time `2025-09-30T15:04:56Z`,
  `vcs.modified=false`.
- Each JetStream node's `/jsz?config=true` reported `sync_always: true` and
  `sync_interval` `120000000000` ns. The reported effective `store_dir` was on
  `ext4` under the run output, not `/tmp`; `tmpfs`/`ramfs`/`overlay`/unknown stores
  would have failed closed.
- RF1 used one process and one store directory. RF3 used three processes with
  distinct client/route/HTTP ports and three distinct store directories; stream info
  reported the actual leader plus two current replicas. Both were killed with SIGKILL
  and restarted on the same store paths.

Exact source/configuration anchors are recorded in `benchmarks/D02-PLAN.md` §7:
stream message-block synchronization, Raft-log store configuration, PubAck ordering,
replicated ACK apply and the asynchronous consumer-state flusher.

## Pair labels observed

| Shape | Metric-level delivery | Publication ACK | Consumer ACK | Actual RF | Durability |
| --- | --- | --- | --- | --- | --- |
| N1 Core 1p→1s | MATCHED | NOT_COMPARABLE | NOT_COMPARABLE | n/a | NOT_COMPARABLE |
| N2 Core 1p→1000s | MATCHED | NOT_COMPARABLE | NOT_COMPARABLE | n/a | NOT_COMPARABLE |
| N3 Core 100p→10s | MATCHED | NOT_COMPARABLE | NOT_COMPARABLE | n/a | NOT_COMPARABLE |
| N4 JetStream RF1 | MATCHED | PARTIAL | PARTIAL | 1 | PARTIAL |
| N5 JetStream RF3 | MATCHED | PARTIAL | PARTIAL | 3 | PARTIAL |
| M1 mixed smoke | MATCHED | PARTIAL | PARTIAL | 1 | PARTIAL |

`MATCHED` applies only to independently received application identities/digests with
the same shape. It does not upgrade the publication, consumer-ACK or durability labels.

- Core publish is `PublishedUnconfirmed` (local client enqueue), never Rovqet
  `ADMITTED`. Core pair publication/ACK is therefore `NOT_COMPARABLE`.
- JetStream PubAck is `stored`, not a Rovqet `COMMITTED_LOCAL`/`COMMITTED_QUORUM`
  claim. `sync_interval: always` and the source path support at most `PARTIAL`
  because no external per-ACK fsync observation exists. `/proc/<pid>/io`, all members
  current and SIGKILL survival are not substituted for that proof.
- Confirmed consumer ACK is a JetStream double-ACK server response. The source shows
  consumer state persistence is flushed asynchronously, so it is `PARTIAL`, not a
  Rovqet durable ACK barrier.
- Post-restart evidence for N4/N5/M1 showed identical stream last sequence, identical
  stored identities/digests, ack floor not regressed, zero pending and an empty bounded
  fetch. That supports `PARTIAL` durability only.

Observed post-restart values (short smoke):

| Shape | Pre last/ack floor | Post last/ack floor | Pending post | Fetch empty | Stored digests preserved |
| --- | --- | --- | --- | --- | --- |
| N4 | 150 / 150 | 150 / 150 | 0 | yes | yes |
| N5 | 30 / 30 | 30 / 30 | 0 | yes | yes |
| M1 | 60 / 60 | 60 / 60 | 0 | yes | yes |

## Focused validation commands

```sh
cargo fmt --all -- --check
cargo test -p rovqet-testkit --lib --locked
cargo test --workspace --locked
python3 -m unittest discover -s benchmarks -p 'test_*.py'
```

Observed results: formatting check passed; `rovqet-testkit` library 28 tests passed
(including 8 D-02 oracle/negative fixtures); full workspace test run passed; 36 Python
benchmark tests passed (including 8 D-02 profile/provenance/honesty fixtures).

Negative fixtures cover missing/wrong/duplicate ACK, duplicate consumer ACK, digest
mismatch, duplicate stream sequence, missing delivery, missing consumer observation,
ack floor beyond or below the measured prefix, nonzero pending, missing RF/placement,
missing `sync_always`, missing post-restart evidence, changed store path, lost
post-restart message, regressed ack floor and false `MATCHED`/`COMPARABLE` upgrades.

## Known limitations and review blockers

1. The main 25 s × 3-repetition N1–N5 matrix has **not** been executed. No claims about
   sustained rate, capacity, p99 stability or statistical confidence are made.
2. JetStream publication/ACK and consumer ACK remain `PARTIAL` until an independent
   observation demonstrates the exact per-ACK boundary. The plan forbids fabrication
   of that boundary with invasive instrumentation.
3. SIGKILL/restart is a process-failure observation on one host, not an OS/power-loss
   proof and not independent physical failure domains.
4. The N4 Rovqet side is single-broker Q1; N5 is three-voter Q2. Payloads, rates,
   publisher/subscriber counts and windows match the NATS side, but transport,
   routing, ACK encoding and implementation differ.
5. One earlier short N5 attempt observed a post-restart fetch return a redelivery while
   the consumer ack floor was already complete and pending was zero. The harness now
   records that as a `PARTIAL` reason, not as ack-floor loss and not as a pass for
   "empty fetch". The retained final smoke happened to have an empty fetch.
6. The existing `benchmarks/nats/jetstream-*.conf` templates remain future-only and
   now warn that their `/tmp` paths are commonly tmpfs. Executed D-02 runs use the
   checked persistent store path and record `/jsz` effective values per node.
7. The raw 60 MB run directory is local and ignored; this committed bundle retains the
   compact manifest, summaries, pre/post stream checks and semantic labels.

## Changed paths in this work package

- `benchmarks/D02-PLAN.md`
- `benchmarks/d02-profiles.json`
- `benchmarks/run_d02.py`
- `benchmarks/test_d02_runner.py`
- `benchmarks/install_nats.py` (source archive/binary pins and verification helper)
- `benchmarks/README.md`
- `benchmarks/nats/jetstream-single.conf`, `benchmarks/nats/jetstream-cluster.conf`
- `crates/testkit/src/d02.rs`
- `crates/testkit/src/bin/d02.rs`
- `crates/testkit/src/journal.rs`
- `crates/testkit/src/d01.rs` (D-01 writer moved onto the shared bounded journal)
- `crates/testkit/src/lib.rs`
- `benchmarks/evidence/d02-initial-smoke/` (this bundle)
