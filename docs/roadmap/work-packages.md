# Dependency-ordered executable work packages

**Do not invent new architectural goals when implementing these tasks.** Each task identifies the contract chapter and a minimum proof. Work packages may be subdivided into smaller commits without changing interfaces. Status of a task is tracked in \`tasks.json\`, not by issue/PR bureaucracy. A task is DONE only after its test actually ran.

## D0 — Architecture and repository preparation

**D0-01 — Normative sources.** Commit exact English requirements and historical change register to \`docs/requirements\`; link them from README; confirm source precedence. Done when both files are readable in main and no content is summarized away.

**D0-02 — Formal reference architecture.** Write \`docs/architecture/00–16\`, C4 context/deployment, PlantUML publish/ACK/ownership flows, contracts for Q0/Q1/Q2 and failure matrices. Done when every MVP subsystem has state owner, inputs, output, durability boundary, failure behavior and test.

**D0-03 — Autonomous agent workflow.** Add AGENTS.md, docs checker, concise task protocol and focused CI; no mandatory PRs/approvals/releases. Done when docs check runs successfully and main is writable.

**D0-04 — Consistency audit.** Check source requirements against design for FR-QOS, FR-STO, FR-GRP, FR-CLU, INV-01…16 and prototype deviations; resolve contradictory claims; keep open only documented M0 experiment choices. Done when cross-reference checker and manual contract checklist pass. Do not mark complete simply because docs exist.

## R0 — Minimal M0 experimental groundwork

**R0-01 — Rust workspace bootstrap** (depends D0). Create Cargo workspace rooted at \`Cargo.toml\`; library crates/modules as architecture 02; single \`rovqet\` runnable binary with \`--version\` and \`--config\`; Rust SDK crate. Avoid empty crates if modules are sufficient. Proof: \`cargo fmt --check && cargo check --workspace\`.

**R0-02 — Independent load generator and oracle** (depends R0-01). Implement open-loop publisher/consumer driver with real independent TCP sessions, deterministic PRNG seed, 1:N/N:N, configurable 256B/1KiB payload, JSONL oracle of send/ACK/delivery/recovery and HDR percentile summarizer. Use external process and independent storage. Proof: generator self-test and known artificial transport fixture; no claims about broker performance yet.

**R0-03 — Baseline runner** (depends R0-02). Supply reproducible NATS Core Q0 and JetStream reliable reference configs, scripts to bring up isolated baseline and run equal-rate workload; record versions/semantics and raw results. No invented baseline measurements. Proof: one successful repeatable baseline smoke with committed fixtures, or explicit NOT_RUN if unavailable.

**R0-04 — Transport and storage spikes** (depends R0-01). Use the existing Tokio/TCP and segmented WAL reference defaults unless a concrete defect requires a bounded spike. A documented reference-default rationale is sufficient; do not build QUIC solely for a checkbox. If a filesystem experiment is needed, record exact commands, bounded workload and observed sync/rotation behavior without an extended performance study. Proof: executable evidence or explicit default rationale in architecture chapter 15.

**R0-05 — Reference decision freeze** (depends R0-03,R0-04). Freeze the existing major-1 wire registry, basic session and concrete local WAL API, exact MVP profile and OpenRaft integration assumption. Proof: architecture updated with decision and a runnable codec fixture plan; no approval ceremony.

## A — Single-node Q0 and Rust SDK

**A-01 — Core types and binary framing** (depends R0-01). Implement IDs/QoS/priority/request errors, canonical varint, bounds-first framing, TLV parsing, version/cap negotiation, central registry/golden vectors. Files: \`crates/protocol\` or equivalent. Proof: malformed length/varint/duplicate critical field tests and binary golden vectors.

**A-02 — Session and transport** (depends A-01). Implement loopback TCP listener, HELLO/WELCOME/AUTH/AUTH_OK test identity, session state, heartbeat and bounded inflight/outbound writer. Files: transport/server. Proof: 1,000 sessions smoke, no per-connection thread, rejects data pre-auth, no unbounded read buffer.

**A-03 — Topic routing and subscriptions** (depends A-01). Fixed topic config, partition hash, exact-topic indexed subscribe/unsubscribe, later bounded wildcard trie; server policy selected priority. Files: router. Proof: stable hash fixture, concurrent subscribe/unsubscribe, wrong topic not delivered.

**A-04 — Budgeted scheduler/admission** (depends A-02,A-03). Hierarchical reservation of byte/message/session/egress capacity, basic weighted priority queues, resource reserve, overflow states. Files: scheduler. Proof: hitting each limit rejects rather than growing memory; Q0 drops have explicit reason.

**A-05 — Q0 fan-out vertical slice** (depends A-02,A-03,A-04). Implement PUBLISH→ADMITTED, shared \`Bytes\` payload, subscription matching, per-subscriber queue, send credits, TTL and configured Q0 overflow policies. Proof: publisher→subscriber, 1:1000, one slow subscriber isolated, Q0 no WAL dependency.

**A-06 — Rust SDK and smoke CLI** (depends A-05). SDK connect, publish/subscribe, typed outcomes, reconnect/backoff; test-only CLI can wrap SDK. Proof: two independent SDK processes exchange and disconnect cleanly.

**A-07 — Q0 evidence gate** (depends A-06,R0-02). Run real sessions (10k smoke if environment permits), 1:N and N:N, oversubscription, p95/p99 and process+kernel memory. Proof: raw JSONL/histograms and profile including actual hardware, explicit unfinished PERF targets. A gate failure is fixed as code, not waived by opinion.

## B — Q1 local durability

**B-01 — Segment WAL writer/reader** (depends A-01,R0-05). Implement versioned manifest, record lengths/checksums, append, rotate/seal, fsync/group commit, bounded writer queues and record index. Proof: append/reopen, torn tail, checksum corruption before/after committed boundary.

**B-02 — Q1 partition actor and local PUB_ACK** (depends B-01,A-05). Immutable Q1 partition policy, local owner epoch, offset allocation, append+fsync, COMMITTED_LOCAL only after durable barrier; independent of Q0 queues. Proof: kill between write/fsync/ACK; every acknowledged record recovers on intact disk.

**B-03 — Idempotent producer and dedup** (depends B-02). Scope identity/epoch/sequence by principal+partition+lane; high-water + bounded outcomes, conflict/gap/fence, recovery from WAL. Proof: same/changed/gapped/outdated token; lost ACK and restart return same offset.

**B-04 — Replay and log incarnation** (depends B-02). \`FETCH\` by incarnation+offset/limits and bounded segments; REPLAY_NOT_AVAILABLE for expired or lost Q1 history; explicit reset after permanent owner loss. Proof: stable replay after crash, no same-incarnation continuity with unrecoverable history.

B-04 uses additive standalone READ_FETCH/READ_RECORD/READ_END frames with exact encoded
batch limits and mandatory completion. Existing group FETCH/MESSAGE remain unchanged.
Real TCP/SDK, restart/journal, fault and cancellation evidence is recorded in tasks.json.
Standalone inspection does not implement B-05 delivery, leases or cursor persistence.

**B-05 — Durable group lease/ACK/cursor** (depends B-03,B-04). Lease tokens, generation fencing, bounded sparse ACK set, contiguous cursor durable barrier and idempotent duplicate ACK read. Proof: out-of-order ACK gap, stale generation, crash before/after fsync result, redelivery.

B-05 uses FETCH/MESSAGE/CONSUMER_ACK/CONSUMER_ACK_RESULT with an additive terminal
FETCH_END (26). One generation per group is durably fenced when FETCH omits/zeros the
generation; leases are volatile and redelivery follows expiry or restart; CONSUMER_ACK and
CURSOR_CHECKPOINT records extend the existing v1 WAL without changing its binary layout.
Real external consumer processes, a parent-owned ACK/cursor journal and three ACK crash
windows are exercised by `scripts/test_q1_consumer.py`. B-06 owns NACK, quarantine/DLQ and
terminal disposition; B-07 is the crash/oracle gate.

**B-06 — Q1 terminal disposition** (depends B-05). Retry/NACK, quarantine and DLQ idempotent two-step protocol using Q1; keep source incomplete if DLQ fails. Proof: crash between DLQ commit and terminal record, no cursor skip. Can follow first Q1 PoC if strict time pressure; cannot claim terminal support until tested.

Implemented with CONSUMER_NACK/NACK_RESULT, bounded retry scheduling, durable PENDING/
COMMITTED terminal records and a separate explicitly configured Q1 DLQ partition. The DLQ
message is a real committed Q1 publication readable through READ_FETCH; the source terminal
record is appended only after the destination commit is proven. Crash windows, idempotence,
quarantine and cursor preservation are exercised by `scripts/test_q1_terminal.py`.

**B-07 — Q1 crash/oracle gate** (depends B-05,R0-02). External acknowledged set versus recovered WAL after repeated SIGKILL at controlled barriers; memory and fsync p99. Proof: 0 acknowledged Q1 losses with intact disk and honest uncertain outcomes. SIGKILL != physical power cut.

B-07 is executed by `scripts/test_q1_durability.py` with the append-only journal oracle in
`scripts/q1_oracle.py` and its self-corruption fixtures. The matrix covers publication and
ACK crash barriers, checkpoint append/sync, generation-claim fencing, sparse ACKs, all seven
WAL fault points across segment rotation, corrupt/missing storage and Q0 isolation; raw
journals, exact reconciliation and measurements live under `benchmarks/evidence/q1-durability-*`.
The campaign found and fixed a sparse-offset codec defect in the B-05 replay path.

## C — Cluster ownership and Q2 quorum

**C-01 — Inter-node RPC and snapshots** (depends A-01,A-02). Typed inter-node framing, bounded proxy hop, metadata snapshot version, node ID, cluster ID and owner epoch checks. Proof: stale map redirect, no uncontrolled forwarding loop.

Implemented as `crates/control` (identities, envelope codec, bounded peer transport,
immutable metadata snapshots, owner routing) plus an opt-in cluster mode in the server.
`scripts/test_cluster_routing.py` runs two local brokers with distinct node IDs, cluster
identity, peer ports, metadata fixtures and data directories and forwards a real Q1
publication to the owner. Consensus, membership, handover and Q2 remain C-02/C-03 work.

**C-02 — Metadata group and ownership** (depends C-01,B-04). Integrate external Raft for metadata; static 3 voters, topic/policy and placement snapshot, epoch+lease, staged Q1 transfer. Proof: stale owner fenced, no split brain under asymmetric partition.

Partially implemented: durable Q1 ownership fencing at the real commit boundary (owner, epoch
and bounded lease, applied to publication, FETCH, ACK, NACK and terminal disposition) is
implemented and verified, including across two real broker processes. The openraft 0.9.26
metadata group, committed-metadata ownership transitions and the staged Q1 transfer remain
open, so C-02 stays IN_PROGRESS.

**C-03 — Q2 Raft storage adapter** (depends B-01,C-02). Integrate pinned OpenRaft, durable log/term/vote and deterministic snapshot/apply. Keep library confined to consensus crate. Proof: 3-node library smoke, snapshot install, committed prefix invariant.

**C-04 — Q2 publish and dedup** (depends C-03,B-03). Immutable Q2 partition class; deterministic producer outcomes/offsets from committed state machine; quorum-only COMMITTED_QUORUM. Proof: leader crash before and after majority, retry same offset, NO_QUORUM when 1/3.

**C-05 — Q2 durable consumers** (depends C-04,B-05). Group ACK/cursor and optional DLQ state backed by Raft quorum, no local-only ACK. Proof: fail leader after ACK, recover cursor, no skip; stale generation forbidden.

**C-06 — Q1/Q2 class and migration gates** (depends C-04,B-04). TEST-017 incompatible publish rejects before append; Q1 owner migration with complete WAL+dedup; Q1 lost owner creates new incarnation; Q2 unaffected. Proof: external oracle across 3 nodes.

Focused increment: `scripts/test_q1_q2_isolation.py` journals Q1 restart and
fail-closed history loss, plus same-broker Q1 commits during loss of two of three
Q2 data voters. The bounded Q2 call is uncertain, Q1 advances from offset 0 to 2,
and restarting the original voter storage restores quorum commits. Evidence:
`benchmarks/evidence/c06-q1-q2-isolation/isolation.jsonl`. Static metadata fixtures
do not exercise metadata-quorum loss. This increment does not complete C-06 or
start C-07; the remaining migration/fault matrix is still unproven.

**C-07 — Cluster fault gate** (depends C-05,C-06). Kill 1 node, lose majority, stale metadata lease, log corruption; verify Q2 acknowledged records and Q0/Q1 isolation. Proof: raw failure matrix with oracle, explicit limitations on physical failure domains.

## D — Evaluate the concept

**D-01 — Resource/scheduling measurement** (depends A-07,B-07,C-07). Measure process+socket RAM per connection, CPU, Q0/Q1/Q2 p99, physical fan-out, fsync/quorum overhead and CONTROL isolation under mixed load. Proof: exact reproducible profile, raw histograms.

**D-02 — Semantically constrained comparisons** (depends D-01,R0-03). **DONE (exploratory).** NATS Core and JetStream versus Rovqet with matched ACK/durability/RF/TLS/recipients where possible. If no equivalent baseline, state semantic delta. Proof: honesty checker covers offered/admitted/committed/delivered and rejects/drops. Evidence: `benchmarks/evidence/d02-nats-comparison/REPORT.md`; 48-side replay coverage 38 PASS and 10 expected pressure-invalid; publication/consumer ACK and durability remain PARTIAL.

**D-03 — MVP verdict** (depends D-02). Summarize whether design demonstrates differentiated value, observed limitations, likely bottlenecks and next constraints. Explicit 'concept failed/inconclusive' is acceptable scientific outcome. Do not declare production SLO certification.

## P — Product delivery after D-03

The [ledger](tasks.json) owns dependency edges, paths, requirement references and executable exit criteria. The three original audit packages remain completion gates. Dotted IDs identify implementation or verification slices, never implicit dependencies on a parent. Use the actual graph. The [matrix](requirements-matrix.json) owns acceptance status. Several tasks may contribute to a requirement. A local test cannot certify the entire requirement.

| Workstream | Task | Working result |
|---|---|---|
| M0 | **M0.1a** | Capacity predictions and experiment design |
| M0 | **M0.1b** | Calibrate the common workload and external oracle |
| M0 | **M0.1c** | Matched NATS and MQTT pilots |
| M0 | **M0.1d** | M0-A transport decision |
| M0 | **M0.1e** | M0-B storage and dedup decision |
| M0 | **M0.1f** | M0-C placement, grouping and scheduler trials |
| M0 | **M0.1** | M0 capacity model and decision gate |
| P-01 | **P-01.1** | Secure client and cluster transports |
| P-01 | **P-01.1b** | Authentication and tenant authorization |
| P-03 | **P-03.1** | Wire compatibility and parser verification |
| P-02 | **P-02.1** | Complete single-node Q0 and SDK behavior |
| P-02 | **P-02.1b** | Resource enforcement and priority isolation |
| P-03 | **P-03.1c** | Second SDK and interoperability |
| P-01 | **P-01.2a** | Secured headless management endpoint |
| P-02 | **P-02.1c** | Bounded observability |
| P-03 | **P-03.1b** | M1 secure Q0 gate |
| P-03 | **P-03.2a** | Close Q1 storage and consumer gaps |
| P-01 | **P-01.2b** | CLI and end-to-end product demonstration |
| P-03 | **P-03.2b** | Cluster lifecycle and management routing |
| P-03 | **P-03.2c** | Q2 isolation and recovery hardening |
| P-01 | **P-01.2** | Complete administration and operational recovery |
| P-03 | **P-03.2d** | M2 local durability gate |
| P-03 | **P-03.2e** | M3 ownership and routing gate |
| P-03 | **P-03.2** | M4 full durability gate |
| P-02 | **P-02.2a** | Tune mixed traffic and transport |
| P-01 | **P-01.3** | Release packaging and external dashboards |
| P-02 | **P-02.2b** | Freeze and audit the comparison |
| P-02 | **P-02.2** | H1 full performance qualification |
| P-03 | **P-03.3** | Evaluate comparative evidence |
| P-02 | **P-02** | M5 scale and comparative gate |
| P-03 | **P-03.4** | Production candidate verification |
| P-01 | **P-01** | M6 security and operations gate |
| P-03 | **P-03.5** | Independent release reproduction |
| P-03 | **P-03** | M7 independent product acceptance |

### Execution boundaries

- **M0.1a first — DONE (preliminary).** Started from [A-07](../../benchmarks/evidence/a07-2708c7c/REPORT.md) and [D-02](../../benchmarks/evidence/d02-nats-comparison/REPORT.md); published the [capacity model](../../benchmarks/capacity-model-v1.json), [worked forecast/report](../../benchmarks/evidence/m0-capacity-model/REPORT.md) and [frozen ADR/baseline methodology](../architecture/17-m0-evaluation-methodology.md). Unknown kernel/TLS/durable-CPU coefficients are never zero; held-out points are frozen and disjoint from calibration. No full H1 run or production code change was made. M0.1b is next eligible.
- **M0.1b — DONE.** Added the Rust common-workload module and separate-process loopback control receiver/generator (`crates/testkit/src/m0b.rs`, `m0b-control`), an independent Python oracle (`benchmarks/m0_common_workload.py`) and evidence runner/tests. The committed [calibration report](../../benchmarks/evidence/m0.1b-common-workload/REPORT.md) records 6 real scenarios and 24 isolated synthetic vectors, exact 1,000-event replacement result (999 unique, 1 duplicate, 1 missing), t0/t1/t2/ta/tr/tc metrics, honest UNKNOWN, raw nearest-rank vs HDR bounds/overflow, dual Rust/Python recomputation and accessible single-host CPU/scheduling/telemetry with explicit NIC-attribution limitations. No broker behavior, frozen model/methodology or historical evidence changed. **M0.1c, M0.1d, M0.1e and M0.1f are now newly eligible** (their disjoint branches may proceed); M0.1 remains blocked until they complete.
- **M0.1c — DONE.** Published the frozen campaign passport/profiles, pinned Rovqet Q0 / NATS Core 2.11.10 / Mosquitto 2.0.22-via-Paho-v1.5.1 real-session matched traces (active, sparse, density-1,000/4,096, fan-out, scaling), Mosquitto 10,000-session eligibility probe, independent Python+Rust raw recomputation, semantic-delta rubric, resource/headroom slopes and graphs in the [evidence report](../../benchmarks/evidence/m0.1c-matched-pilots/REPORT.md). Attempt 1 (send-boundary timestamp defect) is preserved separately and was not selected; the frozen v2 campaign passed all 36 runs. No H1/PERF/VAL-01/TEST-016 acceptance, durability run, held-out validation or ADR winner is claimed.
- **M0.1d — IN_PROGRESS.** Canonical v1 126/126 safe isolated transport runs passed with provisional ADR-001 retaining TCP/TLS 1.3; supplemental v2/v3 campaigns added live per-role kernel socket-memory attribution (115 measured/11 not-applicable runs each; 125 PASS/1 preserved generator-lateness FAIL per attempt) resolving safe-rig association ambiguity. Mandatory actual NAT/mobile-radio profiles remain NOT_RUN; it is not an eligible TODO and M0.1 remains blocked by it.
- **M0.1e — DONE.** Published frozen profiles/passport, testkit-only WAL-derived/redb adapters, independent Python oracle, 100/100 PASS cardinality/flush/maintenance/SIGKILL-crash evidence and provisional [ADR-002](../architecture/adr-002-storage-dedup.md). The simpler existing WAL-derived reference is retained; redb stays experimental; RocksDB is conditional NOT_RUN and optional hybrid is not required. Attempts 1–2 are preserved separately as invalid packaging/reporting evidence; power-cut, H1/VAL-01/TEST-016, full redb TEST-011/015 migration and held-out capacity points remain NOT_RUN/unsupported.
- **M0.1f — DONE.** Published frozen profiles/passport/calibration, testkit-only `m0f` scheduler/placement/grouping trials, independent Python oracle and 290/290 PASS raw evidence with provisional [ADR-003](../architecture/adr-003-scheduler.md) (retain existing bounded WRR), [ADR-004](../architecture/adr-004-placement.md) (retain rendezvous) and [ADR-005](../architecture/adr-005-durable-shard-sizing.md) (Q1 16 partitions/WAL; Q2 4 partitions/RF=3 group). Attempts 1–4 are preserved separately as invalid measurement/reporting evidence; H1/multi-host, power-cut, production auth/mTLS, per-group Q2 fsync count (`UNKNOWN`), production shared-WAL migration, physical WAL deletion, hot-key balancing, VAL-01/TEST-016 and held-out points remain NOT_RUN/UNKNOWN. No production behavior changed.
- **M0.1 and later.** Follow the [testing protocol](../testing/protocol.ru.md) and [operator card](../testing/test-card.ru.md). Reuse verified experiments where scope matches. For external runner changes pin both repositories. Separate exploratory decisions from final validation. Do not prescribe an ADR winner before measurements.
- **Product development.** Deliver the [headless demonstration](../testing/reproducibility.ru.md) in P-01.2b before release qualification. Keep [management entry points](../architecture/12-security-and-ops.md) independent of metadata leadership. Dashboard definitions are optional to deploy. No bespoke web console is required. Preserve isolated defaults until the production controls are verified.
- **Qualification.** An unavailable physical rig blocks the affected proof only. Record the missing resource and continue eligible branches. Use fresh or demonstrably applicable evidence for the frozen candidate. Recheck affected gates after behavior, configuration or build changes. Preserve failed campaigns and all previous D-series evidence. Follow [§7 of the audit](requirements-audit.md) for environments and normative milestones.
- **Closure.** A negative comparison completes its analysis, but cannot satisfy VAL-01. If a target fails, record the defect and affected prerequisites, fix and requalify before closing the gate. Do not rewrite targets or mark research PASS_SCOPED as product PASS.

## Task dependencies and parallelism

Select implementation work by dependency readiness. For a single developer, prefer the first eligible item in ledger order unless its environment is unavailable. At the same milestone, prioritize unblocking the usable server and SDK. Independent tasks may share prerequisites.

## Per-task record

Every DONE transition records `evidence.commit`, `evidence.verification`, exact test command, observed result and limitations. Update affected matrix entries using their schema and rerun both repository checks. No extra sign-off for routine changes.
