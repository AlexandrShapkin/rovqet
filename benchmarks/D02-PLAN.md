# D-02 semantically constrained comparisons — predeclared plan

Status: **D-02 DONE (EXPLORATORY, REVISION 4).** This document predeclares the
D-02 main comparison shapes and semantics. Revision 2 replaces the initial smoke
shape names with the required N1-low/N1-moderate/N1-fanout/N1-overload/N1-slow and
N4-mixed main matrix, and records the harness corrections made after independent
review. The earlier `N2`, `N3`, `N5` and `M1` shapes are retained only as historical
initial-smoke definitions and are not part of the main matrix. This plan does not
start D-03, does not add public ingress or production optimization, and does not
change historical D-01/R0-03 evidence.

Prior evidence is **Core only**. The future-only JetStream templates under
`benchmarks/nats/` are not durability evidence. Their `/tmp` store paths are typically
`tmpfs` on this host, so they must not be used for a persistent-storage claim. D-02
runs use a checked persistent mount, record each node's effective store directory,
and fail closed when the effective store is memory-backed.

## 1. Scope and non-claims

- Same host, loopback only, plaintext, static development credentials, disposable
  directories. Three processes on one host are not independent physical failure
  domains.
- One independent generator process per side, one monotonic clock origin, raw
  append-only JSONL, independent oracle, and the shared Linux process/network sampler.
- No percentile is averaged across runs, lanes or backends. Every repetition keeps its
  own exact distribution and run directory.
- This is not H1/PERF/VAL-01 qualification, not a production SLO, not a capacity or
  maximum-sustainable-rate result, and not evidence of physical failure independence.
- Do not add broker instrumentation solely to manufacture an equivalent boundary. If
  the actual durability boundary cannot be demonstrated from source/configuration and
  bounded external observations, the comparison is downgraded rather than fabricated.

## 2. Provenance to record before any run

The runner records and checks all of the following independently of any successful
JetStream API call:

1. Release binary path, SHA-256, exact `--version` output, file size, and
   `go version -m` build metadata.
2. Pinned release archive URL and SHA-256 from `install_nats.py`, plus the source
   archive URL and SHA-256 used for the source anchors below.
3. Exact configuration text and SHA-256 copied into each run directory.
4. Runtime effective JetStream config from each node's `/jsz?config=true`, including
   `sync_interval` and `sync_always`. A successful stream create is not proof of the
   configured sync mode.
5. Each node's configured and effective `store_dir`, resolved path, mount target,
   filesystem type and `statvfs`. A `tmpfs`, `ramfs` or unavailable mount cannot
   support a persistent-storage claim.
6. Stream `num_replicas`, stream cluster leader, replica names, `current`, `offline`
   and `lag`, read from actual stream info after creation.
7. The exact source files and line anchors for publish/stream sync order, Raft-log
   sync order, and consumer-ACK persistence order (Section 7).

Current observed provenance on this host:

- `benchmarks/install_nats.py` pins release archive
  `https://github.com/nats-io/nats-server/releases/download/v2.11.10/nats-server-v2.11.10-linux-amd64.tar.gz`
  with SHA-256
  `e99ddaf76e0de2cce90e22d6cbe78d52f003e5e97d45b934d287af2f867c864e`.
- Installed binary reports `nats-server: v2.11.10`; the extracted binary SHA-256 is
  pinned as `60138396dbd173a2f1661132ea6aa3c06aaa937f332eb55a32e6e35107ee26d3`
  (the extracted binary hash is not the archive hash).
- Source tarball
  `https://github.com/nats-io/nats-server/archive/refs/tags/v2.11.10.tar.gz`
  observed SHA-256
  `66eea97ada71acff86f52f3e56c53f5e04867e556f863a60e0a7108d9836c3e7`.
- `/jsz?config=true` on a probe with `sync_interval: always` reported
  `"sync_interval": 120000000000` and `"sync_always": true`. `nats-server -t -c`
  also validated the configuration. This is the runtime configuration check; it is
  not per-ACK fsync proof.

## 3. Predeclared main shapes (revision 2)

All sustained main shapes use 5 s warm-up, 25 s measured steady window and 12 s
bounded drain, three repetitions with seeds 42/43/44, same-host sequential execution,
and alternating side order by repetition. N1-overload uses the explicitly declared
shorter 0.5 s/1 s/2 s pressure window; N1-slow uses the sustained 5 s/25 s/12 s window
but is a pressure-policy observation, not a sustained sample.

| ID | Shape | Rovqet side | NATS side | Semantic class |
| --- | --- | --- | --- | --- |
| N1-low | 10 publishers → 2 subscribers, 1,000 msg/s, 256 B | Q0 | Core | Application delivery may be MATCHED; publication ACK NOT_COMPARABLE. |
| N1-moderate | same clients, 2,000 msg/s, 256 B | Q0 | Core | Application delivery may be MATCHED; publication ACK NOT_COMPARABLE. |
| N1-fanout | 1 publisher → 1,000 subscribers, 20 msg/s, 256 B | Q0 | Core | Physical fan-out delivery may be MATCHED; publication ACK NOT_COMPARABLE. |
| N1-overload | same 10p→2s clients, 20,000 msg/s, 256 B, 0.5 s/1 s/2 s | Q0 | Core | Pressure-only; schedule validity and pressure are reported separately. |
| N1-slow | 1 publisher → 2 subscribers (one 20 ms slow), 500 msg/s, 256 B | Q0 | Core | Pressure-policy observation; not an equivalent drop-credit claim. |
| N4-mixed | Q0 500/s + Q1 50/s RF1 + Q2 10/s RF3 concurrently, 4p/2s Q0, 10p Q1, 4p Q2, 256 B | D-01 `P4-long-conservative` three-broker lanes | one real three-process NATS cluster with an RF1 Q1 stream and an RF3 Q2 stream, explicit durable consumers, `sync_interval: always` | Delivery may be MATCHED; publication/consumer ACK and durability remain PARTIAL at best. |
| N4-isolated-rf1 | Q1 only, 10 producers → 1 durable group, 50 msg/s, 256 B | D-01 `P2` three-broker context with idle Q2 voters | three-process NATS cluster with only the RF1 Q1 stream active, explicit durable consumer | Isolated Q1/RF1 final profile; delivery may be MATCHED, ACK/durability PARTIAL. |
| N4-isolated-rf3 | Q2 only, 4 producers → 1 durable group, 10 msg/s, 256 B | D-01 `P3` three-voter Q2 | three-process NATS cluster with only the RF3 Q2 stream active, explicit durable consumer | Isolated Q2/RF3 final profile; delivery may be MATCHED, ACK/durability PARTIAL. |

`N4-mixed` is one concurrent workload on one NATS cluster. The RF1 and RF3 streams,
consumers, cluster placement and post-SIGKILL recovery are independently checked and
reported. The analogous Rovqet lanes are Q0 + Q1 + Q2 on the same three-broker
topology.

`N4-isolated-rf1` and `N4-isolated-rf3` are the required final isolated 25 s × 3-seed
points. They use the same producer counts, rates and payloads as the corresponding
mixed lanes. Both use three real processes for the NATS cluster and a three-process
Rovqet context, so process count is matched to mixed. The remaining topology confound
is explicit: RF1 is a single-replica stream on a three-node cluster (not a single
process), and the isolated Rovqet Q1 context has idle Q2 voters. Isolated-vs-mixed
p99 is reported for the same lane, rate and payload; it is an observation, not an
attribution to isolation alone.

Historical smoke-only definitions (`N2`, `N3`, `N5`, `M1`) remain in
`d02-profiles.json` with `historical_smoke_only=true` and are never selected by the
main matrix. Their prior evidence is not rewritten.

### Predeclared fallback rule

No result-dependent profile substitution is permitted. If a sustained main run is
schedule-invalid, unsettled or pressure-invalid, it is retained as `INVALID` or
`PRESSURE_ONLY` with its raw evidence; the matrix does not choose a slower/faster
winner or rerun until a preferred outcome appears. N1-overload and N1-slow are
pressure-only by declaration. N4-mixed is fixed at 500/50/10; any shortfall is
reported, not replaced by a different rate.

## 4. Semantic categories (never folded into one success counter)

The raw journal records these separately:

- `offered`: the generator's scheduled offer on its own monotonic clock.
- `sent`: the generator began the backend call.
- `PublishedUnconfirmed`: NATS Core publish returned after local client enqueue. It is
  never `ADMITTED`, never a server admission, never a recipient delivery and never a
  durable commit.
- `ADMITTED`: Rovqet Q0 volatile broker admission. It is not durability or receipt.
- `STORED_ACK`: NATS JetStream PubAck returned a stream name and sequence. It proves
  the server accepted the message into the stream under the configured storage mode;
  it is not automatically equivalent to Rovqet `COMMITTED_LOCAL` or
  `COMMITTED_QUORUM`.
- `COMMITTED_LOCAL`: Rovqet Q1 durable local commit.
- `COMMITTED_QUORUM`: Rovqet Q2 durable quorum commit.
- `delivered`: an independently received application copy whose payload identity and
  digest match the offer. This is the primary metric-level delivery comparison.
- `CONSUMER_ACK_CONFIRMED`: NATS JetStream double-ACK received a server response. The
  server processed the ACK, but the source shows the consumer state file is flushed
  asynchronously; this is not per-ACK fsync proof.
- `CONSUMER_ACK_COMMITTED`: Rovqet Q1/Q2 ACK result after its documented durable
  barrier. It is not the same boundary as `CONSUMER_ACK_CONFIRMED`.
- `unknown`, `rejected`, `shed`: preserved separately. Unknown is never relabeled as
  definite loss; shed is a generator queue effect, not a broker capacity result.

### Comparability labels

| Comparison | Label | Reason |
| --- | --- | --- |
| N1–N3 application delivery counts/rates/latency | `MATCHED` when both runs are valid and both received every expected measured copy | Same payload identities, schedule and subscriber counts; NATS Core and Rovqet both deliver to real subscribers. No publication or admission claim is made. |
| N1–N3 publication/ACK | `NOT_COMPARABLE` | Core publish is unconfirmed local enqueue; Rovqet Q0 returns a protected `PUB_ACK`. |
| N4 `STORED_ACK` vs Rovqet Q1 `COMMITTED_LOCAL` | `PARTIAL` at best | `sync_interval: always` is configured and the source path shows a message-block fsync before PubAck on the RF1 path, but no external per-ACK fsync observation exists. Actual RF=1, effective sync mode and post-restart survival are required. |
| N5 `STORED_ACK` vs Rovqet Q2 `COMMITTED_QUORUM` | `PARTIAL` at best | Actual RF=3 and all members current must be observed; the Raft log and stream store paths use the configured sync mode. The acknowledgement is not a byte-for-byte proof of per-replica stream-store fsync. |
| N4/N5 `CONSUMER_ACK_CONFIRMED` vs Rovqet `CONSUMER_ACK_COMMITTED` | `PARTIAL` at best | Double-ACK confirms server processing; the source shows asynchronous consumer-state flush. Post-restart stored digest and ack-floor progress are required. |
| Any comparison with missing actual RF/placement, missing `sync_always`, missing post-restart progress, or incomplete evidence | `NOT_COMPARABLE` | The claimed boundary was not demonstrated, so the result is only a metric-level delivery observation. |

A `MATCHED` delivery label does not upgrade any publication, durability or consumer
ACK claim. A `PARTIAL` claim is retained even when the smoke run survives.

## 5. Validity and completion rules

A run is `COMPLETE` only when all applicable rules hold; otherwise it is `INVALID` or
`NOT_COMPARABLE` with the exact reason:

1. Generator exits 0; the bounded JSONL queue never overflows; no `error` event; no
   unresolved offer.
2. Schedule guard, applied independently per lane on measured offers only:
   `actual_offered_per_sec = (measured_offers - 1) / (last_measured_offer_ns -
   first_measured_offer_ns)`. The exact predeclared thresholds are:
   (a) actual rate at least **98%** of requested;
   (b) maximum measured offer lateness at most `max(5 ms, 10% of the measured steady
   window)`, with the maximum-offer ID and timestamp reported;
   (c) at least two measured offers and both measured timestamps present.
   A pressure observation (shed, rejected, unknown, missing copy/ACK, duplicate,
   corrupt, unexpected or incomplete) is a separate flag. It invalidates a sustained
   run but remains visible as pressure evidence; pressure-only shapes are labelled
   `PRESSURE_ONLY`, never folded into a valid sustained result.
3. Every measured offer has exactly one terminal outcome and accounting closes
   independently: offers = terminal outcomes + client-shed.
4. Core: every expected measured application copy is received exactly once per
   subscriber with the matching payload identity and SHA-256 digest. Missing copies
   are `missing_delivered`, never expiry; unconfirmed publications are never reported
   as loss or admission.
5. JetStream: every measured publish has exactly one `STORED_ACK` with a unique,
   non-duplicate stream sequence. The stream's actual `num_replicas`, cluster members
   and `current` flags match the profile. Missing/incomplete stream info is
   `NOT_COMPARABLE`.
6. JetStream: every measured application copy is received by the single durable
   consumer exactly once with the matching identity/digest, and every corresponding
   double-ACK is `CONSUMER_ACK_CONFIRMED`. The recorded stream sequence equals the
   delivered message's stream sequence.
7. After workload settlement, the durable consumer's `ack_floor.stream_sequence`
   equals the last stream sequence, `num_ack_pending` is zero and the stream contains
   every measured message. A partial ack floor is not completion.
8. Post-ACK restart: after pre-restart evidence is captured, the NATS process(es) are
   SIGKILLed and restarted on the same store directories. Post-restart stream
   `last_sequence`/message identities/digests and consumer `ack_floor` must be at least
   the pre-restart values and `num_ack_pending` must remain zero. A bounded fetch is
   recorded: an empty result supports "no pending delivery"; a returned redelivery is
   recorded and downgrades consumer-ACK/durability to `PARTIAL`, but is not treated as
   lost ack progress when the ack floor is complete. Missing restart evidence, changed
   store paths, lost stored messages or a regressed ack floor makes the durability
   comparison `NOT_COMPARABLE`.
9. Every same-process timestamp is monotonic: offer ≤ send ≤ terminal ACK; offer ≤
   receipt; receipt ≤ consumer ACK. No broker clock is subtracted.
10. Resource evidence contains live samples for every broker/node and the generator;
    output/Q1/Q2 store paths report filesystem and mount facts. A tmpfs/ramfs/unknown
    store path cannot support a persistent-disk claim.

Negative fixtures must reject at least: missing ACK, wrong ACK class, duplicate ACK,
duplicate consumer ACK, stream sequence mismatch, digest mismatch, missing delivery,
missing consumer observation, ack floor beyond the stream, ack floor below the measured
prefix, `num_ack_pending != 0`, missing RF/placement, RF mismatch, missing post-restart
evidence, changed store path, lost post-restart message, regressed post-restart ack
floor, and a false `MATCHED`/`COMPARABLE` claim when the evidence only supports
`PARTIAL` or `NOT_COMPARABLE`.

## 6. Restart/failover protocol (bounded, explicit)

For N4/N5 and M1 durable lanes:

1. Stop publishers and wait for the bounded drain.
2. Read stream and consumer info; require all measured messages stored and acked.
3. Wait a bounded quiescence interval, then capture pre-restart stream messages and
   consumer info to `pre_restart.json`.
4. SIGKILL every NATS process in the run. Record PIDs, signal, exit status and store
   directories. This is an ungraceful process kill, not an OS/power failure.
5. Restart the same binaries with the same configuration and same store directories;
   wait for readiness and cluster/stream leader. Capture post-restart stream info,
   stored message identities/digests and consumer info to `post_restart.json`.
6. Run a bounded fetch on the durable consumer. Record whether it returned a message.
   A redelivery is not ack-floor loss, but it prevents an "empty fetch" claim and is
   retained as a `PARTIAL` reason.
7. Reconcile pre/post `last_sequence`, every stored identity/digest, `ack_floor` and
   pending count. Record the exact comparison, not a narrative.
8. Delete nothing until the run directory is closed and the evidence is hashed.

A clean process restart surviving is not proof of per-ACK fsync. `/proc/<pid>/io`,
`all members current`, and SIGKILL survival are supporting observations only; none is
substituted for a per-ACK durability barrier. For N1–N3 Core there is no durable
restart claim.

## 7. Source and configuration anchors

The following anchors are from the pinned `v2.11.10` source tarball above:

- `server/opts.go:2397-2402`: `sync_interval: always` sets
  `SyncInterval = defaultSyncInterval` and `SyncAlways = true`.
- `server/jetstream.go:2646-2647`: effective JetStream config carries `SyncInterval`
  and `SyncAlways`; this is what `/jsz?config=true` reports.
- `server/stream.go:761-762`: a stream file store receives the server
  `SyncAlways`/`SyncInterval` settings.
- `server/filestore.go:444`: `fip = !AsyncFlush`; the server config uses
  `AsyncFlush: false`, so normal store writes take the flush-in-place path.
- `server/filestore.go:6155-6171`: `writeMsgRecord` passes `fip` as the flush flag.
- `server/filestore.go:6864-6871`: when `syncAlways` is set, the pending message block
  calls `mfd.Sync()` before completing the write.
- `server/stream.go:5315-5326`: the stream stores the message; `server/stream.go:5416-5421`
  sends the PubAck only after the store call succeeds.
- `server/jetstream_cluster.go:2243-2255`: the Raft log file store is created with the
  server `SyncAlways`/`SyncInterval` settings.
- `server/jetstream_cluster.go:3091+` (`applyStreamEntries`) and
  `server/jetstream_cluster.go:5387-5397`: committed entries are applied; replicated
  ACK updates are applied through `processReplicatedAck`.
- `server/jetstream_cluster.go:5438-5470`: `processReplicatedAck` calls
  `o.store.UpdateAcks` and then sends the double-ACK reply.
- `server/filestore.go:10535-10620`: `consumerFileStore.UpdateAcks` mutates in-memory
  state and calls `kickFlusher`; it does not synchronously fsync before returning.
- `server/filestore.go:10369-10421`, `10727-10759`: the consumer state flusher writes
  asynchronously (target ~10 updates/s per consumer) via
  `writeFileWithOptionalSync`. With `sync_always`, the eventual write is opened with
  `O_SYNC`, but the double-ACK reply is sent before that flush completes.

Consequences recorded in the plan:

- RF1 PubAck follows the stream store call; with `sync_interval: always` the source
  path contains a message-block fsync. This supports `PARTIAL`, not an external
  per-ACK fsync proof.
- RF3 PubAck follows committed Raft apply on the leader; the Raft log store uses the
  same sync mode. Actual RF and all-member placement must be observed. This supports
  `PARTIAL`, not a per-replica byte-for-byte stream fsync proof.
- Confirmed consumer ACK is server processing, often after replicated ACK apply, but
  consumer-state persistence is asynchronous. `CONSUMER_ACK_CONFIRMED` is therefore
  not `CONSUMER_ACK_COMMITTED`; post-restart ack-floor reconciliation is mandatory.

## 8. Executed initial smoke and revision-2 main matrix

The initial harness smoke is retained in
[evidence/d02-initial-smoke/REPORT.md](evidence/d02-initial-smoke/REPORT.md). It ran all
six short shapes (`N1`–`N5`, `M1`) with 1 s warm-up, 2 s measured, 3 s drain and one
repetition. All 12 side runs were `COMPLETE`; Core metric-level delivery was `MATCHED`
with publication/consumer/durability `NOT_COMPARABLE`; RF1/RF3 and mixed JetStream
delivery was `MATCHED` with publication/consumer/durability `PARTIAL`. Actual RF1/RF3
placement, effective `sync_always`, persistent stores and post-SIGKILL ack-floor/digest
progress were observed. That smoke does not execute or claim the 5 s/25 s/12 s,
three-seed main matrix.

The revision-2 main matrix is retained in
[evidence/d02-nats-comparison/REPORT.md](evidence/d02-nats-comparison/REPORT.md).
It ran N1-low/moderate/fanout/overload/slow and N4-mixed with three seeds. Sustained
N1 delivery was MATCHED, N1 pressure shapes were retained as pressure-only, and N4
mixed delivery was MATCHED with publication/consumer/durability PARTIAL and actual
RF1/RF3 placement plus post-SIGKILL identities/ack-floor progress observed. Pre-fix
invalid runs are retained separately; the main matrix did not choose winners.

## 9. Required outputs

Each run keeps: exact command/config, binary and source hashes, per-node effective
JS config and store mount facts, raw generator JSONL, pre/post restart checks, exact
latency histograms, shared Linux resource samples, oracle report and status. A
repetition is never complete when a raw source is missing or truncated. The compact
report must state the observed provenance, the semantic label for each paired metric,
the actual RF/placement, post-restart progress and every `PARTIAL`/`NOT_COMPARABLE`
reason.

## 10. Revision history / harness corrections

Revision 2 records the following pre-main corrections requested by independent
review; the historical initial smoke report remains unchanged:

- Added a single predeclared schedule-validity guard with exact 98% rate and
  `max(5 ms, 10% measured-window)` lateness thresholds, measured-only timestamps,
  maximum-lateness offer ID, and a separate pressure-policy flag. The Python Core
  runner and Rust D-01/D-02 oracle use the same thresholds.
- ACK latency samples now include successful terminal ACKs only; Core local enqueue
  is not an ACK sample. Delivery E2E uses offer → receipt; send → receipt remains a
  separate field. Consumer ACK uses receipt → confirmed/committed ACK only.
- Events after a run-end marker are rejected by the Core, D-01 and D-02 journals.
- D-02 samples every NATS node and the generator with the existing Linux sampler and
  refuses a run when any expected live process sample is missing.
- D-02 records pre-restart SIGKILL and final-stop process exit codes, full binary
  hashes, build metadata, toolchain/config hashes and node configuration hashes.
- N1 was expanded to low/moderate/fanout/overload/slow; N4 is now the true concurrent
  Q0/Q1/Q2 mixed shape with one three-process cluster carrying both RF1 and RF3
  streams. N2/N3/N5/M1 are historical smoke definitions only.
- The earlier M1 smoke-only evidence remains historical and is not relabelled.

## 11. Revision 3 isolated final profiles

Revision 3 adds the two final isolated profiles before collection:
`N4-isolated-rf1` (Q1 10p/50/s/256 B, RF1, three real processes and three Rovqet
contexts) and `N4-isolated-rf3` (Q2 4p/10/s/256 B, RF3, three real processes and
three Rovqet voters). Both use 5 s warm-up, 25 s measured, 12 s drain and seeds
42/43/44. They reuse the corrected scheduler, exact histograms, Linux sampler,
post-SIGKILL restart and replay checks. The isolated-vs-mixed comparison uses the
same lane p99 (offer→receipt, successful publication ACK, receipt→consumer ACK) and
discloses the RF1 single-replica-on-three-process topology and idle-Q2-voter context.

## 12. Revision 4: PubAck population correction

Revision 4 corrects the residual JetStream PubAck histogram population: warmup PubAcks
are excluded from the measured histogram, and a positive/negative fixture requires the
histogram count to equal measured successful offers. The archived raw journals were not
changed. All nine canonical final JetStream runs were replayed offline with the corrected
binary; original oracle outputs are retained as `summary.measurement.json`, corrected
outputs as `summary.json`, and per-run `replay-correction.json` records the original
measurement binary and the corrected replay binary/revision. The canonical evidence is
under `benchmarks/evidence/d02-nats-comparison/`. The other 39 sides were replayed
from clean committed source: 30 Core/Q0 sides (29 PASS, 10 expected pressure-invalid)
and 9 Rovqet D-01 sides (all PASS), preserving original measurement summaries and
replay provenance. Aggregate 48-side replay coverage is 38 PASS and 10 expected
pressure-invalid.

## 13. Execution order

1. Initial harness unit/negative fixtures.
2. Pinned provenance/config validation independently of API success.
3. Bounded real Core smoke using the existing runner.
4. Bounded JetStream RF1 and RF3 smoke on checked persistent storage, with explicit
   SIGKILL/restart and stored digest/ack-floor reconciliation.
5. Mixed Core + JetStream smoke.
6. The three-seed 25 s main and isolated matrices were executed and retained at
   `benchmarks/evidence/d02-nats-comparison/`; D-02 is marked DONE (exploratory) after
   the evaluator rework and clean-source replay audit. No D-03 or production claim is
   made.
