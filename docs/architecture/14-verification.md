# 14 — Verification, reproducible evidence and test oracle

[Testing protocol](../testing/protocol.ru.md) · [Operator test card](../testing/test-card.ru.md) · [Campaign template](../testing/campaign.template.json) (Russian methodology, v1.0). These define the comparative procedure, not evidence of execution.

## Two acceptance tracks

**Research MVP:** deterministic smoke + relevant integrity tests + measured density/latency against a baseline. Fast enough for each component task. Results state their coverage and do not claim full product certification.

**Product v1:** TEST-001…TEST-017, REL-01…REL-07, PERF-D1/D2/D3/R1/P1/M1/C1, VAL-01, normalized H1 rig, multi-run statistical evidence, security/soak/production packaging from normative requirements. The current definition-by-definition traceability and gaps are in the [requirements matrix](../roadmap/requirements-matrix.json) and [audit](../roadmap/requirements-audit.md); `PASS_SCOPED` there is research scope, not production acceptance.

## Independent oracle design

Test harness on a separate process/host records append-only JSONL, independent of broker durable state.

~~~json
{"event":"publish_sent","run":"r1","message_id":"...","producer":"...","epoch":1,"sequence":0,"qos":"Q1","partition":"...","digest":"...","time_mono_ns":123}
{"event":"publish_ack","run":"r1","message_id":"...","outcome":"COMMITTED_LOCAL","incarnation":"...","offset":0,"time_mono_ns":456}
{"event":"delivery","run":"r1","message_id":"...","group":"g","generation":3,"lease":"...","offset":0}
{"event":"consumer_ack","run":"r1","group":"g","offset":0,"outcome":"ACK_COMMITTED"}
{"event":"fault","run":"r1","kind":"process_kill","node":"n1","at":"after_fsync"}
{"event":"recovered_record","run":"r1","node":"n1","message_id":"...","digest":"..."}
~~~

Use real monotonic timing for same-host and synchronized-clock methodology for E2E across hosts. Never average percentiles. The oracle computes set-difference of committed IDs vs recovered records, divergent digest, unintended duplicate committed record, offset reincarnation, Q2 no-quorum ACK, cursor skips and replay gaps. An uncertain client outcome is not automatically classified as lost.

## Test fixture naming

\`unit::<crate>::<contract>\`, \`integration::q0::<scenario>\`, \`recovery::q1::<barrier>\`, \`cluster::q2::<fault>\`, \`group::<scenario>\`, \`bench::<profile>\`. Each unit of implementation includes at least one negative test: not only the happy path.

## Mandatory research gates

| Gate | Goal | Proving fixture | Failure action |
|---|---|---|---|
| D0 | architecture complete enough for coding | doc checker, index and trace review | repair contract once, not recreate architecture per crate |
| A | Q0 end-to-end | 1→N, slow subscriber, overload, 10k session smoke | repair routing/queue |
| B | Q1 durable local | crash before/after fsync + independent oracle | no Q1 claim until fixed |
| C | Q2 quorum | 3 nodes, leader loss, quorum loss, committed prefix | no Q2 claim until fixed |
| D | concept comparison | preregistered equivalent NATS profile, raw latency/resources | report negative result honestly |

Gate success does not require approval/review process; it means the engineer/agent has actually executed the behavioral fixture and kept the artifacts.

## Requirement crosswalk for MVP

| Requirement | Architecture chapter | Initial proof |
|---|---|---|
| FR-CON-001/003 | 03, 10 | 10k sessions, bounded memory |
| FR-TOP-002/003/008 | 05, 10 | 1:N, 1:1000 fan-out, slow client |
| FR-QOS-001/003/006/007 | 04, 06, 07 | wrong class rejected, ACK outcomes |
| FR-QOS-004 | 06, 07 | same sequence same digest/conflict/gap |
| FR-STO-001/003/005 | 06 | crash matrix + WAL recovered oracle |
| FR-GRP-003/006 | 08 | stale ACK, sparse closure, cursor |
| FR-CLU-002/004/005/011 | 07, 09 | fenced owner, Q2 quorum loss |
| NFR-RES-001/006 | 10 | offered/admitted vs memory sweep |
| INV-01/03/07/08/13/16 | 06–09, 11 | failure matrix |

Production evidence expands this mapping to every normative requirement, not just MVP.

## Measurements and baseline validity

Measure offered → admitted → committed → delivered rates and bytes separately. Count physical fan-out; reject/drop counts accompany p99. For Q0 compare to NATS Core at matching TLS/profile (or explicitly note local plaintext mismatch and prevent VAL-01 claim). For Q1/Q2 compare appropriately configured JetStream modes, equal replication/durability boundary where possible; if a mode is not semantically equivalent, report a limited observation, not an 'advantage'.

Record CPU, memory RSS, kernel socket memory, NIC, disk writes/fsync, pending queues, recovery time, p95/p99/p99.9 and total concurrent authenticated sessions. Keep raw histograms, seeds, exact command, hardware and source SHA. Early MVP results are exploratory; H1/VAL-01 acceptance occurs after product rig exists.

## CI philosophy

PR-free by default. On docs change: run doc checker and optionally diagram syntax check. On Rust change: formatting, cargo check and tests touching changed crate; on WAL/ACK/Raft: targeted crash/model tests. Do not run a 72-hour soak or generate release artifacts on every commit. Trigger large benchmark or compatibility suite only at corresponding milestone, manual dispatch or explicit performance-impacting change.

## B-07 Q1 durability and crash-recovery campaign

`scripts/test_q1_durability.py` executes the B gate with real external SDK processes. Each
campaign has its own `scripts/q1_oracle.py` journal: append-only JSONL written and fsynced
by the parent process outside the broker data directory before any deliberate termination.
The journal records publication attempts and received `COMMITTED_LOCAL` results, delivery
tokens, ACK attempts and received `ACK_COMMITTED` results, generation changes, faults and
restart observations. Broker WAL files are only supplementary; the independent journal is
authoritative for externally observed outcomes.

Reconciliation compares exact identities, not counts: each externally acknowledged
publication must be recovered with the same message ID, payload SHA-256, incarnation and
offset; repeated producer tokens must not create a second committed record; a conflicting
payload for a committed token must be rejected; sparse ACKs may not move the cursor past an
unattempted or unacknowledged application record; acknowledged offsets must not be
redelivered. A delivered record whose ACK reply was lost is classified as uncertain progress,
never as a skip or a durability failure.

Verdicts are `PASS`, `FAIL`, `INVALID`, `NOT_RUN`. Missing conclusions, truncated lines,
non-contiguous journal sequence numbers or missing post-recovery observations are `INVALID`;
an interrupted fixture can never yield a pass. `scripts/test_q1_oracle.py` feeds deliberately
corrupted evidence (missing records, changed digests, duplicate publications, wrong
offsets/incarnations, missing ACK state, cursor gaps, stale-generation commits, truncated
journals) and requires rejection.

The executed matrix covers publication crashes before append, after append/before sync and
after sync/before reply; consumer ACK crashes at the same barriers plus cursor-checkpoint
append/sync; generation-claim crash before the fence is durable; sparse out-of-order ACKs;
generation replacement; all seven WAL fault points across segment rotation; corrupt and
missing committed storage; Q0 isolation under a blocked Q1 storage barrier; and repeated
restart identity stability. Measurements include end-to-end publication/ACK latency, direct
WAL append/fsync latency, broker peak RSS and CPU jiffies, recovery readiness time and
recovered record counts. Q1 internal queue, lease and sparse-set occupancy have no public
metric endpoint and are reported `UNAVAILABLE`. Small samples are exploratory: p99.9 is
reported with its sample count and is not a production SLO claim.

A defect found by this campaign has been fixed: B-05 made application offsets sparse, but
the major-1 codec still rejected odd `READ_RECORD`/`READ_END` offsets, so replay after
interleaved consumer metadata returned `RESOURCE_EXHAUSTED`. The codec now accepts sparse
positions; the golden vectors are unchanged and a protocol regression pinned the behavior.

## B-06 retry and terminal-disposition campaign

`scripts/test_q1_terminal.py` drives real external SDK consumers through NACK, bounded
backoff, exhaustion, quarantine and a real DLQ partition. The parent journal records NACK
requests, retry scheduling, deliveries, terminal commits, DLQ publications and recovered
cursors. `q1_oracle.reconcile_terminal` rejects a DLQ terminal without a prior destination
publication, a missing or duplicated DLQ record, a payload-digest mismatch, a terminal for
an uncommitted source offset, cursor movement across an unexplained source record, and any
incomplete journal.

Deterministic barriers cover crash after the PENDING record append/before sync, after the
PENDING sync, after the DLQ commit/before the source terminal, and the committed terminal
append/sync windows. Recovery must produce exactly one DLQ record, complete the source
terminal only after its own barrier, and retain the original publication in every case.
Actor tests additionally cover bounded retry/terminal state, corrupt terminal metadata,
unavailable DLQ, sparse terminal closure and real destination readability and idempotence.

## C-02 fencing verification (executed part)

`crates/durable/tests/fencing.rs` and `scripts/test_cluster_routing.py` verify the ownership
fencing protocol at the durable commit boundary:

- a standalone partition is not fenced and keeps its previous behaviour;
- a partition whose committed authority names another node refuses publications, consumer
  deliveries, acknowledgements and NACKs;
- an expired ownership lease fails closed instead of committing;
- a newer authority fences the previous owner, and an older epoch can never replace it;
- across two real broker processes a publication to the non-owner is forwarded to the
  owner, the owner performs the durable commit and returns its own offset, and the same
  token retry returns the same offset without a second record;
- across two real broker processes an expired ownership lease stops the old owner from
  committing further records while its committed history stays readable.

The metadata Raft group, committed-metadata driven ownership transitions and the staged Q1
migration are exercised by the safety matrix below. The recorded stage of C-02 itself is
kept in `docs/roadmap/tasks.json`, not in this chapter.

## C-02 safety matrix (executed part)

The safety matrix executes the ownership handover of
[09-cluster-control.md](09-cluster-control.md) against a deterministic fault model: every
window is an exact operation boundary of the production code, not a simulation of one. The
window is reached, the process is killed or isolated there, and an independent journal of
externally observed results decides whether the transition stayed safe. The ownership,
staging, fencing and activation results of the campaign are recorded in
`docs/roadmap/tasks.json` and under `benchmarks/evidence/`; this section documents the
contract the matrix is required to prove.

### Deterministic seam model

A named barrier is an exact operation boundary of the production path. It exists only in a
build with the `fault-injection` feature: the process announces the barrier to the parent and
waits, and the parent kills it there. A normal build compiles the seam away, so no
release artifact can be paused or terminated at a barrier.

The handover barriers are:

- `chunk_before_send`, `chunk_after_write` (the staged bytes are written but not
  synchronized), `chunk_after_append` (the staged bytes are synchronized) and
  `chunk_after_sync` (the durable chunk receipt is journaled);
- `before_catch_up_commit`, the boundary between the received inventory and its committed
  preliminary evidence;
- `before_fence` and `after_fence`, before and after the durable fence of the old owner;
- `before_final_transfer`, the final post-fence delta;
- `before_activate_commit`, the committed activation;
- the promotion barriers of the paired promotion: the dependent inventory is promoted, the
  durable readiness is recorded, and the source inventory is promoted;
- the metadata barriers `after_migration_proposal` (a transition reached the leader but is
  not committed) and `after_migration_commit` (the transition is committed and applied, the
  confirmation is not delivered).

The metadata barrier fires only on the committed leader. A follower never holds a barrier, so
an isolated or slow follower cannot stall the group, and a transition that never reached the
leader has no window to exercise.

### Durable storage and transport controls

Two environment families control the durable storage of one isolated broker process.
`ROVQET_Q1_TEST_DIR`, `_STAGE`, `_SEQUENCE` and `_WAL_FAULT` select a disposable marker
directory, the exact durability stage, a one-shot sequence number and a WAL fault point for
the source partition; `ROVQET_Q1_DLQ_TEST_DIR`, `_STAGE`, `_SEQUENCE` and `_WAL_FAULT` are
the equivalent for the dependent DLQ partition. The control pauses at the selected stage,
writes a `reached-<stage>` marker and waits for the release marker, so the parent knows
exactly when the window is open and when to terminate the process.

The transport fault is directional and lives in `ROVQET_FAULT_BLOCK_FILE`: a marker file with
a comma separated list of peer node ids whose outgoing path is blackholed. The file is read
on every call, so the parent can isolate and restore a live process without restarting it.
Only the outgoing direction is affected; the client facing listener keeps serving, which is
what makes the asymmetric isolation case meaningful.

### Windows the matrix must cover

- the initial transfer interrupted before the target holds a committed inventory;
- a chunk written before its synchronization;
- a chunk synchronized with the acknowledgement lost;
- the finalize interrupted before the committed transition;
- the final post-fence delta interrupted;
- the first durable commit of the successor interrupted around the commit/response boundary;
- the metadata leader crashed with a transition pending, both before the commitment and
  after the commitment but before the confirmation.

### Live asymmetric isolation

The old owner is not killed in this case: it stays alive and keeps serving inside its still
valid authority, while the metadata majority stays reachable independently. The matrix must
show that a fabricated or foreign fence proof is refused, that the successor does not
activate while the old owner is unfenced, and that restoring the path lets the real fence and
the handover complete.

### Independent oracle

`q1_oracle.reconcile_safety` reconciles the scenario journal from externally observed results
only, never from a broker's own claim. A contradiction is `INVALID`, a broken safety
invariant is `FAIL` and a journal without evidence is `NOT_RUN`. The oracle requires that:

- every scenario reaches its barrier and declares its build identity; a missed barrier or a
  missing conclusion is a failure, never a pass;
- every killed process is restarted on its original storage;
- no acknowledged publication disappears from a history observed after the acknowledgement,
  and a producer token never changes its offset or its message identity;
- an uncertain outcome is never classified as a definite noncommit;
- the incarnation of an intact history never changes;
- no target commit precedes the committed activation;
- no old-owner commit follows its durable fence;
- no activation happens without a verified transfer of the source inventory and, when a
  bundle is moved, of the dependent inventory;
- the committed stage never moves backwards and never skips;
- a repeated committed transition never creates a second revision;
- no disposition is published twice, and every disposition is proved against its
  destination;
- the cursor never moves backwards, and the staged chunk receipts are unique per chunk
  identity with a stable digest and the expected count.

The lease-expiry fallback stays unsupported. A handover needs the durable fence of the actual
old owner; an expiry that merely lets the old owner stop committing is not accepted as a
substitute for observing that fence.

## C-03 Q2 Raft storage adapter (executed part)

The Q2 Raft adapter of [07-q2-consensus.md](07-q2-consensus.md) is exercised at two
levels: an in-process integration test of the library adapter, and a three-process
harness of the observable `q2-raft-node` process. Both record their observations in an
independent journal; the stage and results of C-03 itself are kept in
`docs/roadmap/tasks.json` and under `benchmarks/evidence/`, and this section documents
the contract the fixtures are required to prove.

### In-process integration contract

`crates/consensus/tests/three_voters.rs` drives the real node lifecycle — three voters
on free loopback ports with separate data directories, the bounded TCP transport and a
log compaction that forces a snapshot transfer — with every wait bounded by a deadline.
It covers:

- bootstrap and election: the designated bootstrap node initializes the membership, a
  leader is elected with a term, and the leader is a live voter;
- replication across partitions: commands submitted through a follower are forwarded to
  the leader, applied with increasing committed indexes, and every voter reaches the
  same revision with the same per-partition counts and chain digests;
- a stale-epoch refusal that creates no entry: a proposal carrying a foreign metadata
  epoch is refused before it becomes a Raft entry, and the last applied index does not
  move;
- leader death and replacement with the committed prefix intact: the surviving majority
  elects a new leader in a later term, and every survivor keeps the previously committed
  partitions unchanged while applying the new term's entries;
- a restarted voter catching up: a voter stopped earlier restarts from its original data
  directory and reaches the same committed view as the rest of the group;
- a voter recovering after the leader purged past its index: while a voter is down, the
  leader snapshots and compacts until its purge point is beyond that voter's last
  applied index, and the restarted voter then recovers the same committed chains through
  a snapshot installation rather than log replay.

### Three-process harness

`scripts/test_q2_raft.py` runs the acceptance scenarios against three real
`q2-raft-node` processes with three independently persisted data directories on
loopback. The parent process owns a journal per scenario, written and fsynced outside
the node data directories before any deliberate termination, so externally observed
outcomes survive the fault. The scenarios drive leadership changes, majority and
lost-quorum proposals, divergent uncommitted tails, follower catch-up, snapshot
compaction and installation, whole-cluster restart on the original directories,
disk-level corruption injected between restarts, an interrupted append, rejection of
corrupted and foreign snapshots, and the on-disk separation of the Q2 Raft log from the
Q1 WAL and the metadata Raft log. Faults are SIGKILL and restart on the original
directories, and a scenario that cannot reach its required state concludes with an
explicit reason instead of a silent success. Every wait is bounded over the captured
event history, and every child process is terminated in a `finally`.

Three processes on one host with three directories prove protocol behaviour against
independently persisted storage; they are **not** evidence about independent physical
failure domains, and no such claim is made from them.

### Independent oracle

`q1_oracle.reconcile_q2_raft` reconciles a scenario journal from externally observed
results only — the process lifecycle, the applied and recovered state each node
printed, the results a client received, the quorum it observed and the corruption it
injected — never from a broker's own claim that a command committed. Missing or
contradictory evidence is `INVALID`, a broken safety invariant is `FAIL` and a journal
without scenario or cluster evidence is `NOT_RUN`; a journal whose own conclusion is
not a success is never reported as one, and nothing is inferred from a clock. The
oracle requires that:

- a committed result needs a majority of distinct voters reporting the same index and
  chain for the same partition and request identity — one node's applied index is a
  claim, never a majority proof;
- a previously committed count never decreases across a restart of the same node;
- two observations with the same count carry the same chain, so equal counts must have
  equal chains and only an extended count may differ;
- an acknowledgement backed by a lone voter is never treated as a commit;
- a request classified as not committed never appears in any later committed state;
- injected corruption always has an observed outcome — a corruption whose outcome was
  never observed invalidates the journal instead of passing it;
- a snapshot never lowers a previously committed count and never changes a previously
  committed chain;
- no commit is accepted while the latest observed quorum record shows fewer voters
  available than a majority;
- the cluster and shard identity never change across a scenario: a recorded change is a
  failure, and an observation carrying no identity cannot contradict the baseline.

A state observation that carries no request identity cannot prove which proposal it
contains, so such a journal is `INVALID` rather than a pass: the majority
acknowledgement would be unverifiable.

## M0.1b common workload and external oracle calibration (executed part)

The common harness adds `crates/testkit/src/m0b.rs`, the `m0b-control` binary, and the
independent Python oracle `benchmarks/m0_common_workload.py`. It reuses the existing
Rust testkit payload identity/digest and append-only JSONL journal pattern. A real
generator process and a separate independent receiver process exchange framed
workload messages over loopback TCP; each writes its own append-only journal. The
receiver reconstructs expected IDs, recipients, payload digests and schedule from the
seed/configuration rather than trusting generator summaries. Clock sync events record
offset/RTT intervals before and after a run; timing comparisons crossing the recorded
clock-error interval stay UNKNOWN rather than being clamped.

The journal schema records scheduled (`t0`), attempted (`t1`), sent (`t2`), publication
outcome (`ta`, including honest `unknown` with no `ta`), receipt (`tr`) and consumer
ACK (`tc`) events. Reconciliation reports scheduled/attempted/sent/admitted/committed/
delivered/unknown counts separately, rejects duplicate/foreign/corrupted/missing
receipts and impossible stage/timing order, and keeps attempts distinct from unique
useful ID–recipient work. Raw quantiles use sorted nearest-rank `ceil(p*n)`; the HDR
style histogram reports explicit precision, bucket lower/upper bounds and
overflow/underflow counters, never silently clamping out-of-range samples. The exact
100×10 control case with one expected pair replaced by a duplicate of another produces
1,000 delivery events with 999 unique pairs, one duplicate and one missing pair, and is
rejected.

The independent Python implementation recomputes plans, counts, verdicts, nearest-rank
quantiles and histogram results from raw journals; the Rust verifier and Python oracle
must match. Deterministic positive/negative vectors and synthetic timing shifts are
stored only under `synthetic/`; real two-process control-receiver runs are stored only
under `real/` and never pooled with synthetic inputs. Evidence, exact commands,
accessible host scheduling/CPU/NIC sampling, headroom/attribution limitations and
checksums are in
[`benchmarks/evidence/m0.1b-common-workload/REPORT.md`](../../benchmarks/evidence/m0.1b-common-workload/REPORT.md).
The available rig is a single-host loopback environment, not a separate-generator H1
lab; no broker behavior, frozen capacity model, held-out validation point or ADR
decision is changed by this calibration.

## M0.1c matched broker pilots (executed part)

M0.1c adds a matched real-broker protocol on top of the M0.1b workload and external
oracle. `crates/testkit/src/bin/m0c-client.rs` drives Rovqet and pinned NATS Core
(`async-nats 0.39.0`, `nats-server 2.11.10`); `benchmarks/m0c/mqtt` drives pinned
Mosquitto (`eclipse-mosquitto:2.0.22`, Eclipse Paho MQTT client v1.5.1) with the same
deterministic M0.1b plan and JSONL event schema. Every publisher and every recipient is
a real authenticated network client; recipients are real subscriptions and delivery is
broker fan-out, never control-receiver expansion. Separate generator and receiver
processes write raw `generator.jsonl`/`receiver.jsonl` M0.1b journals plus independent
`*.sessions.jsonl` connection/identity/retention journals; sideband control only
performs clock sync and shutdown. The independent Python oracle
(`benchmarks/m0_common_workload.py` and `benchmarks/m0c_oracle.py`) and Rust verifier
recompute identities, digests, recipients, counts, nearest-rank timing, session counts
and verdicts from raw bytes. The send boundary `t2` is the logical SDK invocation
immediately before socket write/enqueue; publication outcomes remain distinct
(Rovqet `ADMITTED` versus NATS/Mosquitto Q0 local `published_unconfirmed`), consumer
ACK is N/A, and no durability or VAL-01 equivalence is implied.

A frozen campaign passport and profiles predeclare six matched traces covering active,
sparse, density (1,000/4,096 sessions), fan-out and scaling loads, pinned versions,
order, validity rules and the symmetric semantic-delta rubric; Mosquitto eligibility was
recorded before comparative runs from a 10,000-session authenticated probe. Attempt 1
is preserved separately after a send-timestamp boundary defect (`t2` recorded after
async send completion allowed four `delivery_before_send` violations in one Rovqet run)
was corrected in the adapter; the v2 campaign reran the same frozen profiles and all 36
runs passed. Evidence, raw per-run journals, commands, checksums, semantic-delta table,
comparative SVG graphs, resource/headroom slopes, explicit UNKNOWNs and limitations are
in
[`benchmarks/evidence/m0.1c-matched-pilots/REPORT.md`](../../benchmarks/evidence/m0.1c-matched-pilots/REPORT.md).
The accessible rig is a single-host loopback environment; no H1, PERF/VAL-01, TEST-016
acceptance, Q1/Q2 durability, held-out validation point or ADR decision is claimed, and
the preserved attempt 1 is never pooled into the canonical results.


## M0.1d isolated TCP/TLS 1.3 and QUIC transport spike (executed part)

M0.1d adds testkit-only `crates/testkit/src/m0d.rs` and the `m0d-transport` binary, a
bounded real relay with identical application frames across TCP/TLS 1.3 and QUIC reliable
streams plus separately delimited unreliable QUIC DATAGRAM mode. The adapter uses
established libraries (`rustls 0.23.46`, `quinn 0.11.12`, `tokio-rustls 0.26.6`) with
TLS 1.3 enforced, certificate verification and 0-RTT disabled; no production listener or
wire contract changed. Journals distinguish schedule (`t0`), attempt (`t1`), send
invocation (`t2_invoke`), observable logical send completion (`t2_complete` with
completed/failed/unknown), publication/admission outcome (`ta`, explicit `unknown` where
no ACK applies), and complete payload receipt (`tr` after full length and deterministic
digest validation). The versioned
[send-boundary clarification](14-m0.1c-send-boundary-clarification.md) preserves
historical M0.1c v2 pre-invocation `t2` semantics without modifying its campaigns, raw
journals, checksums or passports. Signed negative E2E observations are retained and
reported with clock-error ambiguity rather than clamped.

A frozen passport (`benchmarks/m0d-passport.json`, `benchmarks/m0d-profiles.json`) and
independent Python oracle (`benchmarks/m0d_oracle.py`, boundary tests in
`benchmarks/test_m0d_transport.py`) predeclare and verify 126 planned runs across idle,
90%-idle sparse, real fan-out, concurrent producers, loss 0/0.1/1/3%, IPv6, emulated
RTT/jitter/bandwidth, reconnect storms, QUIC mobility, separate Q0 datagrams and a
stream-limit boundary. Every run executes in its own unprivileged `unshare -Urn`
user+network namespace with impairment only on that namespace's loopback `netem` qdisc;
shared host/VPN/physical networking is untouched. All 126 runs passed strict
process/journal/resource/network reconciliation; no attempt was replaced or selected.
Raw evidence, exact per-run commands, `tc` qdisc stats, journals, resource/network
samples, semantic delta, SVG graphs, manifest and checksums are under
[`benchmarks/evidence/m0.1d-transport/REPORT.md`](../../benchmarks/evidence/m0.1d-transport/REPORT.md).
Supplemental preregistered campaigns v2 and v3 (`benchmarks/m0d-passport-v2.json`,
`benchmarks/m0d-passport-v3.json`; evidence `benchmarks/evidence/m0.1d-transport-v2/` and
`-v3/`) reran the identical binary, profiles, run plan and frozen decision rule with live
in-namespace `ss` socket-memory snapshots attributed per role and authenticated session.
Each supplemental set sealed 125 PASS/1 preserved generator-lateness FAIL (no selection or
replacement; raw evidence retained); live kernel values were measured for all 115
idle/workload/mobility runs and `NOT_APPLICABLE` for reconnect/boundary, resolving safe-rig
per-connection kernel attribution without changing v1 canonical 126/126 evidence.
The provisional ADR-001 outcome retains simple TCP/TLS 1.3 as the default candidate and
QUIC as a tested experimental adapter; NAT traversal/mobile radio, H1/multi-host and
production identity remain explicit NOT_RUN/UNKNOWN, held-out capacity points and frozen
methodology are unchanged, and no production default was switched.


## M0.1e isolated WAL-derived vs redb storage/dedup spike (executed part)

M0.1e adds testkit-only `crates/testkit/src/m0e.rs` and the `m0e-storage` binary
comparing the existing append-only WAL with bounded WAL-derived producer/outcome state
against a pure-Rust `redb =5.0.1` KV candidate (`RECORDS`, `DEDUP`, `PRODUCERS` tables,
`Durability::Immediate`); no broker storage/listener, protocol contract or dependency
changed. A frozen passport (`benchmarks/m0e-passport.json`, attempt 3,
`benchmarks/m0e-profiles.json`) and independent Python oracle (`benchmarks/m0e_oracle.py`,
boundary tests in `benchmarks/test_m0e_storage.py`) predeclare and verify 100 runs:
5 paired blocks for 3 producer-cardinality profiles (64/512/4096), 3 flush batch sizes
(1/16/64), maintenance (forced WAL rotation, redb compaction, file-copy snapshot/fresh
restore) and 3 crash windows (`before_commit`, `after_commit_before_ack`, `after_ack`)
with an external fsynced ACK journal. Every run uses a fresh process and disk-backed ext4
scratch under `/var/tmp/rovqet-m0e-work` (`/tmp` is tmpfs and is not used for fsync
evidence). Raw journals distinguish ingest/probe/recovery lookups, durable commit/barrier
timings, recovered message identities/order, dedup duplicate/conflict/gap/fenced probes,
process CPU/RSS and `/proc/self/io` deltas; the oracle recomputes traces, counts, quantiles
and verdicts independently. All 100 runs passed; both candidates qualified. redb was
faster at recovery scan/total and snapshot restore but consistently worse at
high-cardinality dedup lookup tail, memory, stored bytes and write amplification, so the
provisional ADR-002 outcome retains the simpler WAL-derived reference and leaves redb
experimental. RocksDB is conditional `NOT_RUN` (no system RocksDB/libclang; bundled C++
not accepted), optional hybrid is not required; power-cut, H1/multi-host, production
identity, full redb TEST-011/015 migration and VAL-01/TEST-016 remain explicit
NOT_RUN/UNSUPPORTED. Attempts 1–2 are preserved separately as invalid packaging/reporting
evidence and never pooled, and held-out capacity points/frozen methodology are unchanged.
Raw evidence, exact commands, semantic delta, NOT_RUN blockers and sealed checksums are
under
[`benchmarks/evidence/m0.1e-storage/REPORT.md`](../../benchmarks/evidence/m0.1e-storage/REPORT.md)
and [ADR-002](adr-002-storage-dedup.md).
## M0.1f isolated placement, grouping and scheduler trials (executed part)

M0.1f adds testkit-only `crates/testkit/src/m0f/` (`scheduler`, `placement`, `grouping`) and
the `m0f-trial` binary; no broker listener, production scheduler/storage/placement/grouping
behavior or protocol contract changed. Frozen profiles (`benchmarks/m0f-profiles.json`),
pre-freeze scheduler calibration (`benchmarks/m0f-calibration.json`), passport
(`benchmarks/m0f-passport.json` attempt 5/campaign_version 5) and independent Python
oracle (`benchmarks/m0f_oracle.py`, boundary/negative tests in
`benchmarks/test_m0f_trials.py`) predeclare and verify 290 runs in five paired blocks
(seeds 42–46): 140 mixed-class scheduler runs at 30/50/70/80/90/100/110% of measured
capacity including 5% CONTROL; 60 placement runs across uniform/hot-key loads, real
paced metadata mutations at 1/10/100 ops/s and stale-map forwarding through real
`rovqet-control` snapshot validation/install and owner-aware routing decisions; 45 Q1
local WAL runs with fresh-process recovery/retention checks over a testkit shared-shard
adapter; and 45 Q2 RF=3 OpenRaft shard-group runs including snapshot follower catch-up and
voter-state agreement. The scheduler queue-wait disposition uses a seeded deterministic
arrival-gap trace and service time derived from measured calibration capacity (real
dispatch CPU overhead measured separately); this limited semantic is recorded in
`semantic-delta.json` and NOT_RUN tables. All 290 canonical runs PASS with independent raw
recomputation; scheduler candidates all qualify but aging/DRR/fair-queue/EDF variants
regress CONTROL latency at 100–110% overload so the existing bounded WRR is retained;
rendezvous placement is retained over consistent ring by the simplest-stable rule with
zero dual-owner/stale-loop/neighbor violations; Q1 grouping chooses 16 logical
partitions/WAL and Q2 grouping chooses 4 logical partitions/RF=3 Raft group under the
convergent 2× median isolation budget, with explicit Pareto frontiers and limits.
Attempts 1–4 are preserved separately as invalid measurement/reporting evidence and never
pooled; attempt 5 copies attempt 4 raw measurements unchanged after a report-only
rendering/pin correction. H1/multi-host, production auth/mTLS, hardware power loss,
per-group Q2 fsync counters (`UNKNOWN`), production shared-WAL migration, physical WAL
deletion (`UNSUPPORTED`), hot-key load balancing (`UNSUPPORTED`), VAL-01/TEST-016 and
held-out V1–V5 remain NOT_RUN/UNKNOWN; frozen methodology, thresholds and holdouts are
unchanged. Evidence is in
[`benchmarks/evidence/m0.1f-m0c/REPORT.md`](../../benchmarks/evidence/m0.1f-m0c/REPORT.md)
and [ADR-003](adr-003-scheduler.md), [ADR-004](adr-004-placement.md),
[ADR-005](adr-005-durable-shard-sizing.md).
