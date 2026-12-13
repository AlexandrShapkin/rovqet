# D-01 selective-reliability envelope — predeclared plan

Status: implementation + focused validation only. The main matrix has **not** been run,
no evidence bundle is claimed, and no production/H1/PERF/VAL-01 qualification follows
from this document.

D-01 asks for measured mixed QoS, p99, CPU/RAM/kernel/egress and an honest comparison
of the Q0, Q1 and Q2 reliability envelopes. This plan is predeclared so that a later
matrix cannot choose profiles after seeing a result. It is exploratory loopback
plaintext research on one host. It does not claim physical failure independence,
production security, sustained capacity or a production SLO.

## Measurement boundary

- One independent generator process uses only the real authenticated SDK over real
  loopback TCP. It keeps one long-lived session per publisher/subscriber/consumer role.
- One generator monotonic clock origin stamps offers, sends, ACK/outcome, receipt and
  consumer ACK. Broker clocks and cross-host clocks are never subtracted.
- Q0 uses `ADMITTED`, Q1 uses `COMMITTED_LOCAL`, Q2 uses `COMMITTED_QUORUM`. These
  vocabularies are never folded into one "success" counter.
- The generator writes append-only class-specific JSONL events. A separate replay step
  re-derives every aggregate and compares it with the *persisted* Q1 local WAL and the
  persisted Q2 voter states/cursors before a run can be COMPLETE.
- `UNAVAILABLE` is used for a metric the process cannot observe. It is never written
  as zero: exclusive kernel socket memory, per-process cgroup quotas, fsync latency,
  Raft proposal/replication latency, replication wire bytes, and per-message broker
  drop reasons are currently outside this harness. Loopback RX/TX and
  `/proc/net/sockstat` remain network-namespace aggregates. Per-process
  `/proc/<pid>/io` is retained for every broker/voter and the generator, but it is
  not a network or fsync attribution.
- A Q1−Q0 or Q2−Q1 latency difference is reported as an observation only. It is not
  attributed solely to fsync or replication without a directly observed fsync/quorum
  timing. CPU means cover sampled process lifetime including setup and drain; they are
  not a steady-state CPU claim.
- Q1 reconciliation uses a live SDK `READ` against the current owner's file-backed
  WAL. It is not an offline post-crash recovery or a post-mortem file replay. The
  manifest and segment inventory are retained alongside the live read.
- Binary SHA-256 hashes for the broker, generator, Q1 reader, cursor reader and idle
  generator are recorded in the manifest and every run.
- Every persistent data path is checked with `findmnt`/`statvfs`. A tmpfs or ramfs
  path is explicitly marked non-persistent; it cannot support a persistent-disk
  claim. Q1 segment count, segment bytes and MANIFEST presence are recorded.
- Q1 recovery evidence must match the event identity and SHA-256 payload digest at
  the acknowledged offset. Q2 evidence requires the ordered committed prefix with
  each voter's own persisted record and cursor; a healthy three-voter run requires
  all three independent voter proofs.

## Predeclared profiles

All lanes use 256-byte payloads, static loopback development identity, fresh disposable
data directories and a fresh process tree per repetition. A secure/slow subscriber is
not part of D-01; A-07 owns overflow behavior.

| ID | Scope | Topology | Warm-up | Steady | Drain | Reps / seeds |
| --- | --- | --- | --- | --- | --- | --- |
| P1 | Q0 only, 1 publisher → 2 subscribers, 1,000 msg/s | three-broker, idle Q2 voters | 1 s | 3 s | 2 s | 3 / 42,43,44 |
| P2 | Q1 only, 10 producers → 1 durable group, 100 msg/s | three-broker, idle Q0 and Q2 | 1 s | 3 s | 3 s | 3 / 42,43,44 |
| P3 | Q2 only, 4 producers → 1 durable group, 10 msg/s | 3 Q2 voters, separate dirs, same host | 1 s | 3 s | 3 s | 3 / 42,43,44 |
| P4 | Q0 + Q1 + Q2 concurrently (100 Q1 msg/s, 10 Q2 msg/s) | same three-voter topology; Q0 and Q1 on node 1 | 1 s | 3 s | 3 s | 3 / 42,43,44 |
| Q0-low | Q0 safe low, 10 publishers → 2 subscribers, 1,000 msg/s | three-broker | 1 s | 3 s | 2 s | 3 / 42,43,44 |
| Q0-moderate | Q0 moderate, same clients, 2,000 msg/s | three-broker | 1 s | 3 s | 2 s | 3 / 42,43,44 |
| Q0-overload | Q0 bounded overload, same clients, 20,000 msg/s | three-broker | 0.5 s | 1 s | 2 s | 3 / 42,43,44 |
| P5-baseline | protected wire ACK baseline, 10×1, 256 B, 500 msg/s | three-broker | 1 s | 3 s | 2 s | 3 / 42,43,44 |
| P5-pressure-low | same P5 clients/payload, 2,500 msg/s | three-broker | 1 s | 3 s | 2 s | 3 / 42,43,44 |
| P5-pressure-high | same P5 clients/payload, 5,000 msg/s | three-broker | 1 s | 3 s | 2 s | 3 / 42,43,44 |
| P5b | full scheduler CONTROL/BULK topic isolation | **NOT_RUN** | — | — | — | — |
| P6-idle | 2,000 real idle sessions | one broker | — | 8 s hold | — | 3 / 42,43,44 |
| P6-active | same 2,000 idle plus focused 1p→2s Q0 active | one broker | 1 s | 3 s | 2 s | 3 / 42,43,44 |

P1/P2/P3 and P4 use identical lane rates, payload, warm-up, steady and drain windows,
and the same three-broker topology with the other lanes idle. This removes topology
as a confound for the isolated-vs-mixed comparison. Percentiles are computed per run
from exact distributions and are never averaged across runs or lanes.

### P5 boundary

The current development broker exposes no supported configuration that assigns
`CONTROL` or `BULK` priority to a client topic. The Q0 development topics are fixed
`TELEMETRY`; the SDK priority hint is not trusted and Q1/Q2 have no priority field.
Adding a configuration switch just to claim a class route would be a broker change,
not a measurement. Therefore:

- P5 measures the actual protected wire ACK reply (`PUB_ACK`) under explicitly
  labelled ordinary Q0 data pressure. It is a transport/reply observation, not a
  scheduler class result.
- The baseline and both pressure points use the same 10 publishers, 1 subscriber and
  256-byte payload. Only the offered rate changes. The pressure points are pressure
  evidence only, never a sustainable-sample claim, even when a short run happens to
  deliver every copy.
- Any count-reconciled overload result (rejects, client queue shedding, broker drops
  or missing admitted copies) is reported as `pressure_evidence` with
  `sustainable=false`. It is not a throughput or capacity measurement.
- P5b full scheduler `CONTROL`/`BULK` topic isolation is `NOT_RUN / UNAVAILABLE`.
  Neither an untrusted client hint nor an internal scheduler unit test substitutes
  for a broker route that does not exist.

Only the supported subsets are measured: Q0, Q1, Q2 and the ordinary Q0 wire ACK.

### P6 focused active-client contrast

P6 does **not** rerun the A-07 10k idle profile and is not an idle-then-P1
juxtaposition. It measures two comparable 2,000-session points on the same host and
broker topology: `P6-idle` holds 2,000 real authenticated sessions; `P6-active` holds
the same 2,000 sessions and adds the focused 1p→2s Q0 active lane concurrently. The
contrast is the active-client effect within the same run shape, not a 10k density
claim. The A-07 10k evidence remains separate.

## Generator validity and no-backlog criteria

A run is `COMPLETE` only when all of the following hold; otherwise it is `INVALID`:

1. Generator exits 0, its bounded event queue never overflows, and no `error` event
   or unresolved offer exists.
2. For a sustained-rate profile, actual measured offer rate is at least 90% of the
   requested rate, maximum offer lateness is at most `max(5 ms, 10% of the offer
   window)`, and the bounded publisher queue sheds no measured offer. A pressure
   profile still has to offer its schedule; client queue shedding is retained and
   counted as pressure evidence, not as a broker capacity result.
3. Every measured Q0 admission is delivered to every expected subscriber in a safe
   profile; a missing copy is reported as `missing_admitted`, never silently as
   expiry. Warm-up copies are surfaced separately as `missing_warmup_deliveries` and
   are not part of the measured success latency.
4. Every measured Q1 publication has exactly one `COMMITTED_LOCAL` outcome, one
   matching record at that offset in the persisted local WAL, and a matching
   consumer delivery plus committed ACK. `ack_latency` and `consumer_ack_latency`
   contain measured success samples only; warm-up and rejected/unknown outcomes are
   excluded.
5. Every measured Q2 publication has exactly one `COMMITTED_QUORUM` outcome. On the
   healthy P3/P4 topology all three voters must persist the matching message at that
   offset with the same message ID and SHA-256 digest.
6. Durable consumer ACKs are contiguous: the persisted cursor equals the number of
   warm-up plus measured records, and no cursor crosses an unacknowledged offset.
7. Accounting closes independently per lane: offers = terminal outcomes
   (committed/admitted + rejected + unknown + client-shed), and no delivery exists
   for a rejected, shed or unknown identifier.
8. All same-process timestamps are monotonic (`offer <= send <= outcome`,
   `offer <= receipt`, `receipt <= consumer ACK`).
9. The Q1 data path and every Q2 voter data path report their filesystem and
   mount type. A tmpfs/ramfs path marks the persistent-disk claim `NO`.
10. Q1 records are reconciled by acknowledged offset, message ID and payload digest,
    and the segment inventory is recorded. Q2 voters are reconciled independently,
    in offset order, with each voter's own messages and cursor.

Negative fixtures must reject a wrong ACK class, a missing persisted durable record,
an accounting mismatch, a cursor that outruns or skips a record, a duplicate ACK,
a digest mismatch and a delivery before its offer.

An `unknown` publication outcome is preserved as `unknown` in the raw lane events and
invalidates the run. It is never reclassified as a definite rejection, a commit or a
retention loss. A `rejected` outcome is retained with its error detail and does not
receive a delivery.

## Required outputs

Each run directory keeps the full raw event JSONL, resource samples, exact latency
distributions, generator/run configuration, persisted-evidence snapshot and oracle
report. Compact evidence can reuse `export_q0.py`: it hashes every raw source file,
retains exact distributions, refuses truncated JSONL and never averages percentiles.
