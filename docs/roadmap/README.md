# Rovqet development roadmap

This is the **execution plan** for autonomous coding agents. The [requirements](../requirements/BROKER_REQUIREMENTS_v1.1.1.en.md) define the eventual product; the [architecture](../architecture/README.md) defines implementation contracts; the [MVP envelope](../architecture/16-mvp-scope.md) records deferred production features. Tasks are in [work-packages.md](work-packages.md) and machine-readable [tasks.json](tasks.json); contract coverage is tracked in [architecture-coverage.md](architecture-coverage.md). The normative §10.1 traceability matrix and product-gap audit are [requirements-matrix.json](requirements-matrix.json) and [requirements-audit.md](requirements-audit.md); `python3 scripts/check_requirements_matrix.py` checks them.

## Active product plan

The research MVP ends at [D-03](D03-VERDICT.md). Start the post-MVP graph with **M0.1a** then **M0.1b** (both DONE), then select eligible tasks from the ledger. M0.1 closes the capacity and design decisions before product implementation. P-01.1 and P-03.1 open the secure transport and wire work. P-01.2b delivers the first repeatable headless product demo. Physical fault and H1 campaigns have separate prerequisites. P-02, P-01 and P-03 now close M5, M6 and M7 respectively. Their numbering identifies scope, not order.

Run from the repository root to list runnable work. Check IN_PROGRESS and BLOCKED entries before selecting new work.

~~~sh
python3 - <<'PY'
import json
from pathlib import Path
tasks = json.loads(Path("docs/roadmap/tasks.json").read_text())["tasks"]
done = {t["id"] for t in tasks if t["status"] == "DONE"}
for t in tasks:
    if t["status"] == "TODO" and done.issuperset(t["depends_on"]):
        print(t["id"], t["title"])
PY
~~~

## Delivery order

~~~text
D0: complete formal architecture, diagrams, backlog and agent rules
      |
      v
R0: minimal test harness + M0 spikes and baselines, decisions at replaceable seams
      |
      v
A: wire + SDK + single-node Q0 pub/sub + fan-out + budgets  (first visible demo)
      |
      v
B: Q1 local WAL + recovery + replay + dedup + group ACK  (first honest durable demo)
      |
      v
C: metadata ownership + three-node cluster + Q2 quorum  (distributed PoC)
      |
      v
D: focused quantitative comparison + independent oracle (concept validated or falsified)
      |
      v
P: productionization, security hardening, full normative M5–M7 qualification
~~~

**D0 is performed before feature code.** R0 may be short: it is for making high-cost technology choices before implementing an incompatible backend, not a reason to delay the Q0 demo for weeks. Run narrow spikes, default to working TCP and append-only WAL, revisit later only on evidence.

## Relationship to normative M0–M7

| Research plan | Normative mapping | What is purposely different |
|---|---|---|
| D0 | added architecture preparation | no change to normative guarantees |
| R0 | M0 | focused spikes and baseline fixture ahead of feature code |
| A | M1 subset | loopback prototype skips production TLS/auth; retains bounded Q0 behavior |
| B | M2 subset | true local durable guarantees, recovery, dedup; limited groups/UI |
| C | M3+M4 subset | fixed three-node topology, true Q2 quorum, basic fencing |
| D | exploratory M5 subset | honest PoC comparison, not full H1/VAL-01 certification |
| P | remaining M0–M7 obligations | production security, full stress/fault suite and acceptance |

Prototype gates are not production gate substitutions. For final M7 require original full traceability, security and performance evidence.

## Primary success criteria

1. Q0 can serve many simultaneous socket connections and perform 1:N fan-out without unbounded RAM or one slow subscriber blocking everyone.
2. Q1 retains all acknowledged publications across process kill/restart with intact disk and retries don't create duplicate committed writes within its declared dedup window.
3. Q2 retains acknowledged publications after one independent node failure and refuses new quorum ACK without quorum.
4. The system measurably exhibits the selective-reliability separation (Q0 path does not await Q1 fsync/Q2 Raft).
5. Independent oracle and NATS comparison disclose actual admitted/committed/delivered rate, p99, CPU/RAM and semantic differences.
6. No claim of production SLO, security or operational readiness is made until full normative gate passes.

## Autonomy and merging

No mandatory issues, PRs, external approval or fixed review chain. Agents work dependency-ordered \`READY\` tasks, may commit directly to main after focused tests, and update task state with concrete evidence. For parallel work, use disjoint task-owned paths and short-lived feature branches only when they reduce conflicts. Never use force push to overwrite another agent. No build/release artifacts on routine documentation commits or routine main merges.

## Research evidence history

D0 architecture and agent preparation are **DONE** (source fidelity checked and documentation CI passed). R0-01 Rust workspace and A-01 protocol codec are **DONE** with passing Rust CI (22 tests). A-02/A-03 and the Q0 resource, overflow and SDK-credit slices are implemented with
real socket tests; exact completion evidence is in tasks.json. R0-02 independent load/oracle and R0-03 pinned NATS Core baseline are DONE. The
[comparative exploratory report](../../benchmarks/evidence/nats-438fa0c/REPORT.md)
retains semantic differences, invalid runs and per-run distributions. A-07 is **DONE**:
the [exploratory workload evidence](../../benchmarks/evidence/q0-f9221b3/REPORT.md)
covers 1:1, 1:1000, N:N, slow/credit-starved and oversubscription, and the
[2708c7c density addendum](../../benchmarks/evidence/a07-2708c7c/REPORT.md)
completes the safe 10,000-session idle smoke plus bounded controlled-rate points.
Maximum sustainable rate, production PERF/H1/VAL-01 and density/SLO claims remain
explicitly unfinished. A generated plan is not a test result.

D-01 is **DONE** as an exploratory selective-reliability envelope: the
[36-run matrix and focused 25 s confirmation](../../benchmarks/evidence/d01-selective-reliability/REPORT.md)
kept q0/q1/q2 semantics separate, exercised matched three-broker isolated and mixed
lanes, retained pressure and invalid artifacts, and made no unsupported sustained or
production claim. P5 full scheduler CONTROL/BULK isolation remains NOT_RUN. The
2,000-session P6 contrast and three-seed repetitions are exploratory, not a 10k
density or statistical-confidence result.

D-02 is **DONE** as an exploratory semantically constrained comparison: the
[canonical evidence bundle](../../benchmarks/evidence/d02-nats-comparison/REPORT.md)
keeps Core `PublishedUnconfirmed`, JetStream `STORED_ACK`, Rovqet `COMMITTED_LOCAL`/
`COMMITTED_QUORUM` and confirmed consumer ACK separate. It covers N1
low/moderate/fanout/overload/slow, N4-mixed and isolated RF1/RF3 finals at 25 s × 3
seeds. The 48-side replay audit reports 38 PASS and 10 expected pressure-invalid
outcomes, with raw journals unchanged. Publication/consumer ACK and durability remain
PARTIAL because no external per-ACK fsync/quorum proof exists; the original D-02
measurement-time source bytes are UNVERIFIED and the RF1 topology confound is
explicit. D-03 records the research verdict at
[D03-VERDICT.md](D03-VERDICT.md): **`RESEARCH_MVP_COMPLETE`** for the architecture-16
research envelope, with competitive value **INCONCLUSIVE independently**, tested receipt
advantage **FAIL**, and nonproduction confirmed. The verdict is committed at `a17a487`;
exact-head fast run
[49176155737](https://github.com/AlexandrShapkin/rovqet/actions/runs/49176155737)
succeeded in all seven jobs. D-03 is **DONE**; the verdict remains exploratory and makes
no production claim.

M0.1a is **DONE** as preliminary capacity predictions and experiment design.
The runnable versioned model is
[`benchmarks/capacity-model-v1.json`](../../benchmarks/capacity-model-v1.json)
with a [worked forecast and residual explanation](../../benchmarks/evidence/m0-capacity-model/REPORT.md);
measured/assumed/unknown/predicted classes, monotonicity, and fail-closed
missing-input behavior are tested. [Architecture 17](../architecture/17-m0-evaluation-methodology.md)
freezes ADR-001…005 selection rules, the SDK/baseline rubric and held-out
validation points before new evaluation. No new qualification experiment,
H1 run, broker change or ADR winner is claimed.

M0.1b is **DONE** as common-workload and external-oracle calibration. The Rust
testkit common-workload module and separate-process loopback control
receiver/generator plus independent Python oracle are documented in
[architecture 14](../architecture/14-verification.md) and
[`benchmarks/evidence/m0.1b-common-workload/REPORT.md`](../../benchmarks/evidence/m0.1b-common-workload/REPORT.md).
It demonstrates deterministic IDs/recipients/digests, t0/t1/t2/ta/tr/tc stage
metrics, honest UNKNOWN outcomes, raw nearest-rank vs HDR bounds/overflow,
corrupted/duplicate/missing receipt and timing-boundary rejection, exact
1,000-event replacement accounting, accessible single-host CPU/scheduling
telemetry with explicit NIC-attribution limitations, and matching Rust/Python
raw recomputation. Real and synthetic inputs are kept separate. No H1,
PERF/VAL-01, broker behavior change or ADR winner is claimed; M0.1c, M0.1d, M0.1e
and M0.1f became eligible after M0.1b.

M0.1c is **DONE** as exploratory matched Rovqet Q0, NATS Core 2.11.10 and Mosquitto
2.0.22 QoS0 pilots on the accessible loopback rig. The frozen passport/scenarios,
Mosquitto 10,000-session eligibility probe, six matched traces (active, sparse,
density-1,000/4,096, fan-out, scaling), real authenticated publisher/subscriber
sessions, raw generator/receiver/session journals, independent Python+Rust
recomputation, semantic-delta rubric, resource/headroom slopes and six SVG graphs are
documented in
[`benchmarks/evidence/m0.1c-matched-pilots/REPORT.md`](../../benchmarks/evidence/m0.1c-matched-pilots/REPORT.md).
The preserved attempt 1 (one send-boundary timestamp defect, 35 PASS/1 FAIL) is kept
separate in `benchmarks/evidence/m0.1c-matched-pilots-attempt1/`; the frozen v2
correction campaign passed all 36 runs. No H1, PERF/VAL-01, TEST-016 acceptance,
durability probe, held-out validation point, broker behavior change or ADR winner is
claimed.

M0.1d is **IN_PROGRESS** in the ledger (not an eligible TODO): 126/126 preregistered
safe transport profiles passed with provisional ADR-001; supplemental preregistered
campaigns v2 and v3 added live per-role kernel socket-memory attribution (115
`MEASURED`/11 `NOT_APPLICABLE` runs each, sealed and oracle-verified, each attempt with
one preserved generator-lateness FAIL and no replacement), resolving the safe-rig kernel
attribution ambiguity. Mandatory actual NAT/mobile-radio transport profiles remain
**NOT_RUN** with exact blockers, so M0.1d mandatory proof is not claimed complete;
M0.1d is not runnable TODO work and stays IN_PROGRESS.

M0.1e is **DONE** as the exploratory storage/dedup decision: 100/100 preregistered
cardinality, flush, maintenance and deterministic SIGKILL crash runs passed independent
oracle verification for the existing WAL-derived reference and a testkit-only
`redb =5.0.1` KV candidate. Under provisional ADR-002 the simpler WAL-derived reference
is retained (redb faster at recovery/snapshot restore but consistently slower dedup
lookup tail and higher memory/storage/write amplification); RocksDB is conditional
NOT_RUN (no system RocksDB/libclang dependency), optional hybrid is not required, and
power-cut/H1/VAL-01/TEST-016 are not claimed. Attempts 1–2 are preserved separately as
invalid packaging/reporting evidence. Evidence is in
[`benchmarks/evidence/m0.1e-storage/REPORT.md`](../../benchmarks/evidence/m0.1e-storage/REPORT.md)
and [ADR-002](../architecture/adr-002-storage-dedup.md).

M0.1f is **DONE** as the exploratory M0-C placement, grouping and scheduler decision:
290/290 preregistered isolated testkit runs passed independent oracle verification —
140 mixed-class scheduler runs (retaining existing bounded weighted round-robin; the
aging/DRR/fair-queue/EDF alternatives all qualified but regressed CONTROL latency at
100–110% overload), 60 placement runs through real metadata snapshot validation and
owner-aware routing (retaining rendezvous; zero dual ownership, stale loops, revision/
lease failures or neighbor violations), 45 Q1 local WAL grouping runs (provisionally 16
logical partitions per WAL, no Raft overhead) and 45 Q2 RF=3 OpenRaft shard-group runs
(provisionally 4 logical partitions per group with catch-up/snapshot checks). Provisional
[ADR-003](../architecture/adr-003-scheduler.md), [ADR-004](../architecture/adr-004-placement.md)
and [ADR-005](../architecture/adr-005-durable-shard-sizing.md) record explicit limits and
M5 recheck criteria. Attempts 1–4 are preserved separately as invalid measurement/reporting
evidence and never pooled; the canonical attempt 5 copies attempt 4 raw measurements after
a report-only rendering correction. No broker behavior, production default, H1/VAL-01/
TEST-016, power-cut or held-out validation is claimed. Evidence is in
[`benchmarks/evidence/m0.1f-m0c/REPORT.md`](../../benchmarks/evidence/m0.1f-m0c/REPORT.md).

**No eligible TODO remains while M0.1d mandatory proof is incomplete and M0.1 is blocked
by M0.1d (M0.1f is DONE).**

## Work package ownership rule

A work package describes input contracts, implementation steps, files, tests, and done conditions. If a narrow unforeseen design gap blocks it, update the precise architecture chapter and test and then implement; do not reopen the project-wide design from scratch.

Read [work-packages](work-packages.md), [MVP smoke tests](mvp-smoke-and-benchmarks.md), and [agent execution protocol](agent-task-protocol.md).
