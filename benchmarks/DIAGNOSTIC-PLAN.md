# D-03 diagnostic phase — stage decomposition and cause falsification

Status: **scoped diagnostic plan; no main matrix, broker optimisation or production claim.**
Baseline audit date: 2026-12-13. Repository head audited:
`448f583743b4304d2f8e70b6cc73176663846092` (origin/main and local main matched).

This plan exists because the D-03 verdict records valid mixed/Q1 tails but no causal
stage evidence. It does not alter any historical verdict or evidence bundle.

## 0. Baseline rules

1. **The oracle remains authoritative.** `d01-replay`/`d02-replay` summaries and their
   persisted inputs decide counts, identities, missing copies and validity. Diagnostic
   journals are supporting evidence, never a replacement.
2. **Only per-message joins.** Every duration is computed from two timestamps of the
   same process and the same `(lane, id)` identity. Percentiles are nearest-rank over
   those samples. Never subtract one percentile from another.
3. **No WAL `server_timestamp` latency.** That field is a dedup/logical-time input and
   excludes IO. It is not a latency clock.
4. **No unverified cross-process subtraction.** Generator and broker have independent
   monotonic origins. A broker-side span is meaningful only within the broker process;
   a generator-side span only within the generator process. Joining identities across
   processes is allowed; subtracting their clocks is not.
5. **Default off.** Diagnostic journals are opt-in. The default path creates no file,
   changes no frame, ACK, token, epoch, fence, cursor or storage write.
6. **Fail visible and bounded.** A diagnostic writer has a queue bound and a record cap.
   Saturation, writer failure or truncation marks the side evidence incomplete and makes
   an opt-in run `INVALID`; it is never silently ignored.
7. **Known hazards are recorded, not changed during baseline.** The publisher worker is
   one sequential publish→ACK loop per publisher; the consumer is a serial fetch /
   delivery / double-ACK loop. A shed offer can later surface as `SequenceGap`; neither
   behaviour is changed in this phase.

## 1. Old evidence verified in this phase

Raw archives were extracted and hash-verified without modifying the committed bundles:

- D-02 `raw-evidence.tar.xz.part-aa/ab`: parts and `checksums.sha256` verified; the
  concatenated archive SHA-256 is
  `a0a7582303ed542c658831d9275d5b399c2a32fe69ee2e1d6916ccb9001d7354`.
- D-01 `raw-generator-evidence.tar.xz`: committed SHA-256 verified.
- Requested runs: `N4-mixed-r2-rovqet`, `N4-mixed-r3-rovqet`,
  `N4-isolated-rf1-r2-rovqet`, `P4-long-conservative-r3`.

`benchmarks/diagnose_stages.py` joins every requested stream by `(lane, id)` and checks
offer ≤ sent ≤ ack, delivery after send, consumer ACK after delivery, and exact stream
offset equality where both sides carry it. All four requested runs had zero structural
violations and zero offset conflicts.

### Measured stage p99 (same generator clock, no percentile subtraction)

| Run / lane | offer→send p99 | send→ACK p99 | offer→ACK p99 | offer→receipt p99 | send→receipt p99 | delivery→cACK p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| N4-mixed-r2 q1 | 1,636.658 ms | 1,807.997 ms | 1,836.712 ms | 2,814.276 ms | 2,299.782 ms | 80.810 ms |
| N4-mixed-r2 q2 | 1,142.690 ms | 1,429.629 ms | 1,541.746 ms | 1,894.093 ms | 1,894.077 ms | 300.794 ms |
| N4-mixed-r3 q1 | 6,415.881 ms | 87.814 ms | 6,501.621 ms | 11,904.474 ms | 6,433.769 ms | 21.438 ms |
| N4-mixed-r3 q2 | 4,827.977 ms | 70.031 ms | 4,862.216 ms | 6,179.958 ms | 1,971.066 ms | 50.140 ms |
| N4-isolated-rf1-r2 q1 | 1,379.908 ms | 760.355 ms | 1,579.831 ms | 2,174.731 ms | 1,702.987 ms | 18.608 ms |
| P4-long-conservative-r3 q1 | 1,600.775 ms | 1,782.924 ms | 1,800.979 ms | 2,681.636 ms | 2,082.591 ms | 73.370 ms |
| P4-long-conservative-r3 q2 | 1,108.266 ms | 1,520.563 ms | 1,520.573 ms | 1,772.299 ms | 1,772.278 ms | 867.256 ms |

Q0 for the same runs stayed sub-millisecond at p50 and had 0.387–112.593 ms
offer→send p99, showing that the generator scheduler itself was not uniformly late.

### What the old traces establish

- D-02 N4 mixed r2/r3: the Q1/Q2 offer→receipt tails are preceded by large
  **offer→send** tails and many measured messages whose send waited behind their exact
  same-publisher predecessor ACK. In r3 Q1, 749 measured messages had >1 ms send delay
  with p99 8.990 s; Q1's own send→ACK p99 was only 87.8 ms. This is observed overlap, not
  causal proof. The old "mixed tail" therefore contains a generator-publisher
  serialization component, not only broker commit time.
- D-02 N4 mixed r3 Q1/Q2: send→receipt is multi-second (p50 5.313 s Q1 / 38.987 ms Q2;
  p99 6.434 s Q1 / 1.971 s Q2) while send→ACK is short. This is application delivery
  lag after a successful publication ACK, not a publisher ACK tail. The archive cannot
  distinguish a NATS consumer/fetch stall from generator scheduling; both remain
  candidates.
- D-02 isolated RF1 r2: the Q1 tail survives isolation (offer→receipt p99 2.175 s), with
  1.380 s offer→send p99 and 760 ms send→ACK p99. Isolation alone does not remove it.
- D-01 P4-long r3: Q1 `PUB_ACK` p99 1,782.924 ms is reproduced exactly from the raw
  `(lane,id)` join. Offer→send p99 is 1,600.775 ms; 163 measured messages waited behind
  their exact same-publisher predecessor ACK. Q2 `PUB_ACK` p99 1,520.563 ms; offer→send p99 1,108.266 ms; consumer ACK
  p99 867.256 ms. The old report's Q1/Q2 "e2e" p99 is actually **send→receipt** in this
  archive revision, not offer→receipt: the summary p99 equals the raw send→delivery
  p99, not the offer→delivery p99. The D-03 `PUB_ACK` citations are unaffected.
- ACK/receipt ordering is not a fixed sign. In D-01 P4 r3 Q1, 1,320 measured ACKs
  preceded delivery and 180 deliveries preceded their ACK; D-02 r3 Q1 was 1,485/15.
  Q0 delivery-before-ACK also occurs. Stream offsets still matched exactly, so this is
  observation ordering, not corruption.

### Old missing boundaries

- No per-attempt record in the old archive: retries/reconnects are collapsed into one
  `sent` and one final `ack`. A reconnect delay is invisible. The new opt-in journal
  covers both D-01 and D-02 publisher attempts.
- No batch membership: consumers fetch a bounded batch but the archive does not record
  which delivery belonged to which fetch or how long the fetch stayed open.
- No broker-side append/fsync/Raft/apply spans. `/proc/<pid>/io` is aggregate, and the
  Q1 WAL `server_timestamp` is a dedup logical time, not IO latency.
- No common generator/broker clock anchor. Cross-process subtraction would be invalid.
- Warm-up spillover: measured offers can wait behind a warm-up ACK. Old summaries
  exclude warm-up samples but do not exclude measured offers delayed by warm-up.
- No WAL history extraction is needed or invented. Persisted oracle inputs remain the
  authority; the raw archive intentionally excludes WAL/store files.

## 2. Scoped experiments E1–E6

Each experiment must state its cause hypothesis and the observation that would falsify
it before the run. None is a production gate.

### E1 — Offline exact stage audit (completed in this phase)

**Hypothesis:** old tails are not all broker commit tails; generator publisher/ACK
serialization or delivery lag may dominate. **Method:** exact identity join and
per-message stage distributions from the committed raw archive. **Falsifier:** any
structural violation, duplicate identity, offset conflict, or a summary p99 that cannot
be reproduced from per-message samples. **Result:** no violations; the stage split above
falsifies a blanket "fsync/Raft caused the tail" interpretation.

### E2 — Instrumentation off/on overhead calibration

**Hypothesis:** the side journal is observation-only and does not materially change the
measured workload. **Method:** same clean build, same short profile, diag off then on;
compare run validity, offered/committed/delivered counts, p50/p99 distributions and
resource samples; keep the distributions separate. **Falsifier:** a semantic/count
difference, a validity difference not explained by diagnostic failure, or a predeclared
overhead bound exceeded. This is an overhead check, not a score.

### E3 — Generator publisher/ACK decoupling and scheduler validity

**Hypothesis:** a share of the old tail is offer→send queueing behind the previous
publisher ACK. **Method:** keep the scheduler and broker unchanged, add per-attempt and
publisher-wait observations; compare a publisher with bounded in-flight >1 against the
current one-at-a-time path only as a later, separately labelled generator experiment.
**Falsifier:** if offer→send remains small while send→ACK is long, the serial publisher
is not the cause; if offer lateness grows or shed/SequenceGap appears, the generator is
not a valid latency source for that point.

### E4 — Q1 append/fsync boundary

**Hypothesis:** long Q1 ACKs correlate with WAL append/fsync spans. **Method:** same
broker process records enqueue/dequeue/append/fsync/outcome spans with semantic
identity; correlate only within that process. **Falsifier:** ACK tail without a matching
append/fsync tail, or a long fsync with a short ACK, breaks simple fsync causation.

### E5 — Q2 propose/commit boundary

**Hypothesis:** long Q2 ACKs correlate with proposal-to-applied spans rather than
pre-proposal queueing. **Method:** same-process receive/propose-begin/propose-end spans,
semantic identity, and existing Raft/applied state as the oracle; no clock subtraction
against the generator. **Falsifier:** proposal span short while ACK tail long (or the
reverse) breaks the proposed causation.

### E6 — Mixed versus isolated, with hazards separated

**Hypothesis:** mixed latency is predictable only after stage decomposition; serial
fetch/ACK and shed→SequenceGap are separate hazards. **Method:** clean committed build,
same short workload, mixed and isolated lanes, per-stage distributions and timeline;
record serial fetch/ACK and shed→SequenceGap as observations, not fixes. **Falsifier:**
a stage that is stable in isolation but has the same tail in mixed, or a tail explained
by generator queueing, breaks a simple isolation claim. No percentile is averaged or
subtracted across runs.

## 3. Current instrumentation and smoke acceptance

- `--diag-journal PATH` on `d01-load`/`d02-load` writes
  `generator/diagnostics.jsonl`: same-process monotonic times, per-attempt
  publish records (both generators), fetch-batch/member records and consumer-ACK
  attempts. Default off.
- `--diag-journal PREFIX` on the development server writes
  `PREFIX.<role>.<pid>.<n>.jsonl`: Q1 route/submit/outcome, Q1 append/sync spans from
  the durable worker, and Q2 route/propose spans with exact semantic identities.
  Default off. It never uses `server_timestamp`.
- The analysis join uses an exact same-publisher `(publisher, sequence-1)` predecessor;
  it does not use `id - publisher`. A blocker is counted only when the prior ACK is
  after the current offer and no later than the current send. The result is an
  observed overlap, not causal proof.
- The record caps are 1,000,000 (generator) and 250,000 (broker). Exhaustion writes a
  `truncated` marker and marks the side evidence failed; the run is `INVALID` on the
  generator path and the marker is checked on the broker path.
- A current-phase smoke must: (1) use a clean committed source and record binary hashes;
  (2) run a short loopback Q0/Q1 profile with diag off and on; (3) replay the oracle and
  keep it authoritative; (4) join diagnostic identities to raw offer/sent/ack/delivery
  steps; (5) check `diagnose_stages.py` reports no structural violation; (6) record
  off/on distributions separately, without averaging. It must not run the main matrix.
