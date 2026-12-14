# Normative requirements audit and product gap

**Audited head:** `8d119dee59e75479b4d2f84b2ae416818f2c46d0` (`origin/main`).
**Normative source:** [BROKER_REQUIREMENTS_v1.1.1.en.md](../requirements/BROKER_REQUIREMENTS_v1.1.1.en.md).
**Machine-readable matrix:** [requirements-matrix.json](requirements-matrix.json).
**Status:** review candidate. No feature, campaign, roadmap task, credential, auth or historical-evidence change was made by this audit.

This is the authoritative normative §10.1 traceability matrix. It does not replace the
research-MVP verdict in [D03-VERDICT.md](D03-VERDICT.md) or the work-package ledger in
[tasks.json](tasks.json); it maps the normative definitions to implementation, fixtures,
commands and evidence without duplicating the ledger.

## 1. Canonical schema

- `implementation_status`: **`COMPLETE` | `PARTIAL` | `MISSING` | `UNVERIFIED`**.
- `acceptance_status`: **`PASS` | `FAIL` | `NOT_RUN` | `WAIVED`**.
- Research scope is separate: `research.status` is `PASS_SCOPED | PARTIAL | NOT_RUN | NONE`
  and `observed_evidence` holds the artifacts. `PASS_SCOPED` is never a canonical
  acceptance `PASS`.
- A canonical `PASS` requires an exact production fixture, command and evidence set. None
  of the 135 definitions has that set, so every canonical acceptance is `NOT_RUN`.
- Commands are classified as `OBSERVED`, `HISTORICAL`, `PROPOSED` or `UNAVAILABLE`.
  `OBSERVED` is reserved for commands executed by this audit; prior evidence commands are
  `HISTORICAL`; repository commands without attached evidence are `PROPOSED`.

## 2. Method and precedence

Read in precedence order: the normative v1.1.1 requirements, the architecture index and
contract chapters, the MVP envelope, the roadmap/work packages, then implementation,
tests, configuration, CI and evidence. The audit walked normative definitions rather than
incidental mentions, checked each definition against code, fixtures, usable commands and
recorded evidence at its own SHA, and preserved historical, invalid and `NOT_RUN`
artifacts. No benchmark or fault campaign was rerun.

Preserved untouched: `.serena/`, the untracked D-03 diagnostic directory
`benchmarks/evidence/d03-diagnostic-2026-12-14/`, and the untracked
`benchmarks/evidence/q2-incremental-persistence/README.md` and `spikes/`. Historical
measurements were not rewritten.

## 3. Definition inventory

The matrix contains 135 normative definitions, plus 8 milestones and 8 §10.4
deliverables. `PERF-D` is a family mention, not an independently defined target, and is
excluded from the named-PERF count.

| Kind | Definitions | P0/P1/target |
|---|---:|---|
| `FR-*` | 67 | 46 P0, 21 P1 |
| `SEC-*` | 9 | 7 P0, 2 P1 |
| `NFR-RES-*` | 6 | 4 P0, 2 P1 |
| `OBS-*` | 5 | 3 P0, 2 P1 |
| `INV-01…16` | 16 | mandatory invariants |
| `TEST-001…017` | 17 | 14 P0, 3 P1 |
| `REL-01…07` | 7 | mandatory acceptance |
| `PERF-D1,D2,D3,R1,P1,M1,C1` | 7 | target hypotheses |
| `VAL-01` | 1 | mandatory architecture gate |
| **Total** | **135** | |

Milestones `M0…M7` and each of the eight §10.4 delivery-package bullets are recorded
separately. All 135 definitions are present exactly once; no orphan definition was found.

## 4. Canonical status counts

### 4.1 Requirements (135)

| Field | Counts |
|---|---|
| `implementation_status` | `COMPLETE` 21, `PARTIAL` 81, `MISSING` 33, `UNVERIFIED` 0 |
| `acceptance_status` | `PASS` 0, `FAIL` 0, `NOT_RUN` 135, `WAIVED` 0 |
| `research.status` | `PASS_SCOPED` 58, `PARTIAL` 7, `NOT_RUN` 70, `NONE` 0 |
| `acquisition_priority` | `P0` 98, `P1` 37 |

By kind:

| Kind | Implementation | Acceptance | Research |
|---|---|---|---|
| FR (67) | 8 complete, 51 partial, 8 missing | 67 `NOT_RUN` | 39 `PASS_SCOPED`, 28 `NOT_RUN` |
| SEC (9) | 3 partial, 6 missing | 9 `NOT_RUN` | 9 `NOT_RUN` |
| NFR-RES (6) | 3 partial, 3 missing | 6 `NOT_RUN` | 2 `PASS_SCOPED`, 1 `PARTIAL`, 3 `NOT_RUN` |
| OBS (5) | 3 partial, 2 missing | 5 `NOT_RUN` | 1 `PASS_SCOPED`, 4 `NOT_RUN` |
| INV (16) | 11 complete, 5 partial | 16 `NOT_RUN` | 11 `PASS_SCOPED`, 5 `NOT_RUN` |
| TEST (17) | 2 complete, 11 partial, 4 missing | 17 `NOT_RUN` | 2 `PASS_SCOPED`, 5 `PARTIAL`, 10 `NOT_RUN` |
| REL (7) | 5 partial, 2 missing | 7 `NOT_RUN` | 3 `PASS_SCOPED`, 1 `PARTIAL`, 3 `NOT_RUN` |
| PERF (7) | 7 missing | 7 `NOT_RUN` | 7 `NOT_RUN` |
| VAL (1) | 1 missing | 1 `NOT_RUN` | 1 `NOT_RUN` |

### 4.2 Milestones (8) and deliverables (8)

| Set | Implementation | Acceptance | Research |
|---|---|---|---|
| Milestones | 5 partial, 3 missing | 8 `NOT_RUN` | 2 `PASS_SCOPED`, 3 `PARTIAL`, 3 `NOT_RUN` |
| Deliverables | 7 partial, 1 missing | 8 `NOT_RUN` | 2 `PASS_SCOPED`, 3 `PARTIAL`, 3 `NOT_RUN` |
| Combined (151) | 21 complete, 93 partial, 37 missing | 151 `NOT_RUN` | 62 `PASS_SCOPED`, 13 `PARTIAL`, 76 `NOT_RUN` |

Milestones and deliverables are not acquisition-ranked; their `acquisition_priority` is
`NONE`. The 16 combined `NONE` entries plus 135 requirement `P0`/`P1` entries explain the
combined priority count.

`FAIL` is zero because no production acceptance test has been executed to fail; this is
not a success signal. `PARTIAL` research observations are research-scope evidence, not
canonical acceptance.

## 5. Verified versus scoped/research versus not run

- **Research-scoped and observed:** Q0 admission/fan-out/overflow, Q1 local fsync and
  process-crash recovery, producer dedup and fencing, consumer ACK/cursor/terminal
  ordering, Q2 Raft majority commit and committed-prefix reads, owner fencing, Q1/Q2
  class rejection, and bounded prototype resources. These are `PASS_SCOPED`, not
  production qualifications.
- **Research-scoped but partial:** `NFR-RES-002`, `TEST-001`, `TEST-003`, `TEST-004`,
  `TEST-014`, `TEST-016`, `REL-06`; C-06 `full_c06: NOT_RUN`; C-07 subset; full
  TEST-017.
- **Not run:** all seven named PERF targets, VAL-01, production TLS/auth/ACL/admin,
  security testing, 72 h soak, deployment/upgrade/rollback/backup, H1 and physical
  failure-domain campaigns, full C-06, and the complete FR-CLU-011 matrix.
- **Explicitly deferred by the MVP profile:** production multi-tenant identity, TLS/mTLS,
  JWT/JWKS, ACL hierarchy, admin HTTPS, QUIC, SBOM/security reports, long soak, backup,
  rolling upgrade and deployment packaging. Deferred is `MISSING` with a `deferral_note`;
  it is never `WAIVED`.

### 5.1 Evidence and command coverage

- 78/135 requirements cite observed evidence; 57 are explicitly
  `observed_evidence_status: UNAVAILABLE`. There are 13 unique requirement evidence paths.
- 102/135 requirements have an executable command; 33 have no command.
- 188 requirement command entries: 155 `HISTORICAL` and 33 `PROPOSED`.
- Five `OBSERVED` commands were executed by this audit; see §8.
- All recorded evidence SHAs resolve in the local non-shallow Git object database
  (`sha_objects=verified`). In a shallow checkout the checker validates SHA syntax but
  cannot object-verify history; it must not be read as evidence of a production pass.

### 5.2 Artifact audit

- **Implementation:** 14 Rust crates implement protocol, TCP transport, Q0 fan-out,
  segmented WAL/Q1, durable groups/terminal disposition, metadata Raft, Q2 Raft,
  ownership/fencing, routing and the SDK. There is no admin, security, QUIC, retention,
  backup or deployment implementation.
- **Wire/SDK:** the major-1 registry freezes frames 1–27 and error codes 1–27 with golden
  vectors; the Rust SDK covers Q0, Q1, Q2, read, group ACK/NACK and reconnect. No
  Python/Go SDK, OpenAPI, admin HTTPS or compatibility matrix exists.
- **Configs:** `configs/dev-local.yaml` is a development example. The server does not
  parse it and does not implement the normative §14 YAML schema validation; there is no
  secure single-node/three-node example and no `deploy/` tree.
- **CI:** `.github/workflows/fast.yml` runs documentation, formatting/compile, focused
  Rust/Python smoke and fault subsets. It does not run fuzz, security, soak, H1
  performance, physical-failure or VAL-01 campaigns. A green CI run is not acceptance.
- **Tests:** unit/integration/fault harnesses and independent journals exist for the
  research scope; property/fuzz, Loom-style concurrency, full network-impairment and
  deployment suites do not.
- **Named research evidence:** A-07, B-06/B-07, C-02…C-07, D-01/D-02 and D-03 are recorded
  at their own revisions. D-02 publication/consumer ACK and durability remain `PARTIAL`;
  D-03 is `RESEARCH_MVP_COMPLETE` with `VAL-01 NOT_RUN` and competitive value
  `INCONCLUSIVE`.

## 6. Critical gaps and blockers

### 6.1 Primary missing P0 definitions

- **Security:** `SEC-001` (TLS 1.3/mTLS), `SEC-002` (JWT/JWKS), `SEC-003` (ACL),
  `SEC-006` (audit), `SEC-009` (fresh-authority admin mutations) are `MISSING`.
  `SEC-004` and `SEC-005` are `PARTIAL`.
- **Operations:** `NFR-RES-003` (background-activity histograms) and `NFR-RES-006`
  (capacity model) are `MISSING`; `OBS-001`/`OBS-003` are `PARTIAL`.
- **Admin:** `FR-API-002` is `MISSING`; `FR-API-001` is `PARTIAL`.
- **SDK:** `FR-API-003` is `PARTIAL` (Rust SDK core exists, but metrics, tracing,
  backpressure callbacks and a fully idempotent publisher are incomplete);
  `FR-API-004` (second SDK) and `FR-API-005` (CLI) are `MISSING`.
- **Reliability:** `REL-02` (leader-change p95/p99 over 30 runs) and `REL-05`
  (one-million-message reconnect/retry) are `MISSING`; `REL-06`/`REL-07` are `PARTIAL`.
- **Other P0:** `FR-TOP-003` (pattern-subscription quotas/index), `TEST-006` (continuous
  fuzz) and `VAL-01` are `MISSING`.
- **P1 but product-critical:** `FR-API-004` (second SDK), `FR-API-005` (CLI),
  `FR-STO-009` (backup), `FR-TOP-006` (topic admin), `FR-GRP-005` (rebalance) and
  `FR-CON-007` (QUIC) are missing/deferred.

### 6.2 Other material blockers

1. **H1 and physical failure domains are unavailable.** The 50k/150k-session,
   five-repetition, 30-minute PERF profiles, `REL-01…07` physical assumptions and M7
   independent reproduction cannot be claimed on the current single-host loopback
   evidence.
2. **Full Q1/Q2 class and degradation acceptance is not executed.** C-06
   `full_c06: NOT_RUN`, C-07 F10 is a reused single-shard native artifact rather than a
   fresh two-route proof, and TEST-013/017 matrices are partial.
3. **Production durability edges are unproven.** Physical power loss/torn writes,
   ENOSPC/EIO/fsync timeout, retention/backup/restore, rolling upgrade and 72 h soak are
   `NOT_RUN`.
4. **Operational tooling is absent.** No admin API/CLI/OpenAPI, Prometheus/OTLP,
   dashboards, alert rules, runbooks, SLO, deploy assets or read-only CLI profile.
5. **Test rigor is incomplete.** No wire/topic/WAL fuzz campaign, no Loom-style
   concurrency model, no Toxiproxy/tc/netem packet-loss matrix, no one-million-message
   reconnect campaign and no automated full semantic-parity fixture.
6. **Release-package gaps.** No LICENSE, reproducible-build proof, SBOM, dependency
   audit, security-test report or independent review. These are §10.4/M6/M7 blockers.

## 7. Dependency-ordered completion plan

Use the existing `P-01`/`P-02`/`P-03` packages; do not invent a parallel program. The
true earlier prerequisite is **M0 closure**, not TLS: M0 is the normative milestone before
M1 and includes the capacity model and ADR-001…005 choices that M1/M5 depend on. TLS is
therefore the first **M1 security** task, not the first task overall. TLS alone also does
not complete `SEC-001` (mTLS/issuer validation) or AUTH (`SEC-002`/`SEC-003`); a
certificate failure is not an AUTH test.

| Order | Package / prerequisite | Work | Exit evidence | External need |
|---:|---|---|---|---|
| 0 | Audit (this change) | Accept canonical matrix, checker and gap report | `python3 scripts/check_requirements_matrix.py` PASS | none |
| 1 | **M0.1 — first development task** | Publish the capacity model (`NFR-RES-006`), freeze ADR-001…005 methodology and record the MQTT-oriented baseline plan | Versioned model with predicted-vs-measured slopes; ADR decisions; baseline methodology | Measured host; H1 validation later |
| 2 | **P-01.1** | TLS 1.3 data listener, inter-node mTLS identity boundary, plaintext refusal off loopback, config validation | Plaintext non-loopback refuses; TLS handshake completes; required certificate mismatch rejects | Test CA/certificates |
| 3 | **P-01.1b** | JWT/JWKS validation and ACL decision point; AUTH remains a distinct test | `SEC-002`/`SEC-003` M1 fixtures; unauthenticated data fails closed | JWKS issuer fixture |
| 4 | **P-03.1** | Freeze wire/error registry, golden vectors and fuzz/property harness (`TEST-001/006`) | Fuzz/property targets and M1 registry fixture PASS | none |
| 5 | **M1 gate** | Q0 + SEC P0 + no-OOM + 10k smoke + Q0 E2E + TEST-014 | Full M1 exit fixture set | TLS/issuer fixture; 10k-capable host |
| 6 | **P-01.2 / M6** | Admin HTTPS/OpenAPI, RBAC/dry-run/idempotency, audit, CLI, backup/restore, deployment assets | FR-API-001/002/005, SEC-006/009, TEST-010 | OIDC/test CA, disposable deploy host |
| 7 | **P-03.2 / M2–M4** | Complete TEST-011/012/013/017, REL-01…07, C-06 full, C-07 fresh two-route, retention/ENOSPC/EIO | Oracles and fault journals at exact SHAs | Three physical hosts, power-cut/torn-write rig |
| 8 | **P-02.2 / M5** | Scheduler isolation, multi-tenant quotas, QUIC decision, H1 50k/150k | PERF-D1…C1, TEST-014/016 | H1 rig, separate generators, 10GbE, NVMe, three hosts |
| 9 | **P-03.3 / M5** | VAL-01 preregistered equivalent-semantics comparison | VAL-01 gate plus semantic-delta report | NATS/MQTT/RabbitMQ baselines, five repetitions |
| 10 | **P-01.3 / P-03.4 / M6** | 72 h soak, security tests, SBOM/dependency audit, dashboards/runbooks | TEST-008/009, §10.4 items 7–8 | Long-lived soak/security environment |
| 11 | **P-03.5 / M7** | Cross-version, raw-artifact audit, repeat fault matrix, independent review | Traceability PASS with fixture/command/evidence and sign-off | Independent reviewer/host |

### 7.1 Mandatory gates

- **M0:** reproducible rig, preregistered parity rubric, transport/KV/shard selection
  methodology and preliminary capacity model frozen before evaluation.
- **M1:** wire fuzz, SEC P0, no-OOM, 10k connection smoke, Q0 E2E, TEST-014, fixtures
  for all M1 P0 requirements.
- **M2:** crash/power-cut, TEST-011, TEST-015, Q1 no-Raft/class policy TEST-017, no false
  local ACK, independent oracle.
- **M3:** no stale-map loops/dual ownership; TEST-013, TEST-017 Q1 owner loss/migration,
  rebalance.
- **M4:** REL-01…07, TEST-011/012/017, no-quorum fail-closed.
- **M5:** PERF-D1…C1 on H1, TEST-014/016, VAL-01 with equivalent semantics.
- **M6:** no critical security/correctness findings; TEST-008/009/010.
- **M7:** full traceability with fixture/command/evidence, independently reproducible
  raw evidence and documented limitations.

P0 requirements cannot be WAIVED for production acceptance. A performance PASS without
correctness PASS is invalid. A CI green run is not acceptance.

### 7.2 Required external hardware and environment

These are the normative §8.1 H1 numbers, not invented constraints:

- H1 reference rig: Linux x86-64, 16 dedicated vCPUs, 64 GiB RAM, NVMe SSD, dedicated
  10GbE, pinned kernel version and CPU frequency/governor, no noisy colocated workload.
- Q2: three equivalent nodes on separate physical hosts, inter-node RTT p50 ≤1 ms and
  p99 ≤3 ms absent injected faults.
- Generators: separate machines, at or below 60% aggregate CPU and NIC use during valid
  experiments.
- Measurement: at least 10 min warm-up, 30 min steady state, five independent
  repetitions, separate per-run results, equal payload/auth/connections; fault scenarios
  use 30 repeats or justified statistical precision.
- Baselines: NATS Core, NATS JetStream, EMQX or Mosquitto, RabbitMQ quorum
  queues/streams where comparable; Kafka only as a separate throughput/replay baseline.
- Security fixtures: test CA, certificates, JWT issuer/JWKS endpoint, OIDC/mTLS test
  infrastructure, disposable admin host.
- Fault/durability: physical power-cut or approved torn-write rig, ENOSPC/EIO injection,
  multi-host network impairment, 72 h soak host.
- Independent acceptance: separate reviewer/host with raw-artifact access.

### 7.3 Exact first development task

**M0.1 — publish the capacity model and freeze M0 decisions.** Add the versioned capacity
model required by `NFR-RES-006` and record the ADR-001…005 methodology/decisions and the
MQTT-oriented baseline plan. The model must link connection/publisher/subscriber counts,
fan-out and message sizes to CPU, process+kernel RAM, NIC ingress/egress, disk/IOPS/fsync,
durable backlog, inflight operations, queues/buffers and overload thresholds, and derive
admission-rate limits, quotas and reserves.

Definition of done: the model report explains measured versus predicted capacity/latency
across several profiles; ADR-001…005 have recorded decisions; the MQTT baseline plan is
recorded; no code feature is added. H1 numerical qualification remains a later M5 gate.

## 8. Normative ambiguities and revision process observed

- §8.1 calls all `PERF-*` values engineering target hypotheses and permits revision only
  through a formal specification change that preserves old/new values; §16 ADR-006
  repeats that change-control path. No target was changed by this audit.
- `PERF-D` appears only as a family mention; the named targets are D1, D2, D3, R1, P1,
  M1 and C1.
- `FR-QOS-006` is labelled P1 while its no-mixed-Q1/Q2 clause is P0-level and is restated
  in P0 `FR-QOS-007` and `INV-16`. The matrix keeps the P1 label and treats the
  prohibition as P0 through the invariant.
- The MVP profile defers production security and operations by explicit architecture-16
  exception; it does not waive P0 data semantics. Deferred items are `MISSING` with a
  deferral note and canonical acceptance `NOT_RUN`, never `WAIVED`.

## 9. Deterministic checks and results

Local non-shallow run at the audited head; no campaign was rerun and no broker source was changed:

```sh
python3 scripts/check_docs.py
# documentation checks PASS: 96 markdown files, 36 roadmap tasks

python3 scripts/check_requirements_matrix.py
# requirements matrix PASS: 135 definitions (FR 67, SEC 9, NFR-RES 6, OBS 5,
# INV 16, TEST 17, REL 7, PERF 7, VAL 1), 8 milestones, 8 deliverables;
# implementation {COMPLETE 21, PARTIAL 81, MISSING 33};
# acceptance {NOT_RUN 135};
# research {PASS_SCOPED 58, PARTIAL 7, NOT_RUN 70};
# acquisition {P0 98, P1 37}; observed evidence 78/135 requirements, 13 paths;
# sha_objects=verified

python3 -m py_compile scripts/check_requirements_matrix.py
# PASS

bash -n scripts/preflight.sh
# PASS

git diff --check
# PASS
```

The checker enforces exact normative definition text and source lines, complete ID
coverage, the canonical enums (and rejects legacy fields), every referenced path, every
command/fixture/evidence path, SHA syntax plus local Git-object existence when the clone is
non-shallow, P-01…P-03 mapping, M0…M7 and §10.4 inventory, and recomputed counts for
135 requirements, 8 milestones, 8 deliverables and the 151-item combined set.

## 10. Local candidate authority and scope

The matrix is the authoritative §10.1 traceability artifact; `tasks.json` remains the
work-package ledger and is not duplicated. CI/preflight changes are limited to running the
new deterministic check alongside the existing documentation check. No production
credential or auth configuration was changed.

Changed paths for review:

- `docs/roadmap/requirements-matrix.json` — canonical §10.1 matrix (new).
- `docs/roadmap/requirements-audit.md` — this report (new).
- `scripts/check_requirements_matrix.py` — deterministic coverage/schema/reference check
  (new).
- `docs/roadmap/README.md`, `docs/roadmap/architecture-coverage.md`,
  `docs/architecture/14-verification.md` — links to the matrix/check.
- `scripts/preflight.sh`, `.github/workflows/fast.yml` — run the matrix check with the
  existing fast documentation check.

No roadmap task is started. The next unblocked development item is M0.1 above, after
review of this candidate.
