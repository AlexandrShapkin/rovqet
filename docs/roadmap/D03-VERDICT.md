# D-03 — evidence-backed MVP verdict

**Status: integrated; D-03 is DONE against candidate commit `a17a487`.**
Exact-head fast run
[49176155737](https://github.com/AlexandrShapkin/rovqet/actions/runs/49176155737)
succeeded in all seven jobs. This document audits already committed evidence; it does not
rerun a benchmark or fault campaign, change broker behaviour, or claim production
readiness. No production SLO, H1/PERF/VAL-01, security or operational certification is
made.

**Overall research-MVP status: `RESEARCH_MVP_COMPLETE`.** The architecture-16 A/B/C/D
research gates have executed evidence and no audited artifact shows a nondeferrable
invariant violation. **Competitive value is INCONCLUSIVE independently of that
completeness**: the comparative advantage hypothesis is not satisfied, and no production
readiness follows.

## 1. Basis, precedence and evidence audited

The normative destination remains
[`BROKER_REQUIREMENTS_v1.1.1.en.md`](../requirements/BROKER_REQUIREMENTS_v1.1.1.en.md);
the research scope is the [MVP contract](../architecture/16-mvp-scope.md) and
[verification chapter](../architecture/14-verification.md). The D-03 work package asks
for an evidence-backed PoC verdict with limitations and no invented data
([`work-packages.md`](work-packages.md), D-03).

Evidence was read at its recorded revision and verified with the repository's existing
checksum/index/oracle tooling. No benchmark, soak or fault campaign was rerun. Historical
invalid and NOT_RUN artifacts were retained, not rewritten.

| Evidence | Recorded revision | Scoped role | Audit result |
| --- | --- | --- | --- |
| A-07 Q0 density | `2708c7c` | idle 10k, controlled 5k/10k, fan-out | `SHA256SUMS` 6/6 OK; cited values come from the committed report/results bundle |
| B-07 Q1 durability | `5c4f92d` | Q1 crash/recovery oracle | `source-index.json` 29/29 hashes OK; `matrix.json` 26/26 PASS |
| C-03 Q2 Raft | `9e9acaf` | 3-voter Raft storage/campaign | 18/18 scenario journals reconcile PASS with `reconcile_q2_raft` |
| C-04 Q2 publish | `2efa34d` | quorum publish/dedup/crash | journal oracle PASS (14 scenarios, 11 majority proofs); 23/23 proof matrix |
| C-05 Q2 consumer | `5c86086` | durable group ACK/cursor | oracle PASS; 12/12 scenarios; 16 ACKs, 16 majority proofs |
| C-06 class/isolation | `55f5436` | wrong-class wire rejection + Q1/Q2 isolation increment | oracle PASS (4 scenarios, 73 records, 0 violations); wrong-class wire PASS; `full_c06: NOT_RUN`; per-partition isolation unproven |
| C-07 fault gate | `fafa557c` capture; `fad202d` candidate | 5-scenario live gate | authoritative oracle PASS (217 records, 5/5, 0 violations); provenance/mutation suite 13/13 |
| D-01 envelope | `bffb133`, `a93ec43` | selective-reliability measurements | `SHA256SUMS` OK; raw archive checksum OK; 36 matrix + 6 long runs |
| D-02 comparison | `3a0b293`, `47c3daa`; replay `f244b2b/e5ebc90` | NATS-vs-Rovqet comparison | `verify_d02_evidence.py` PASS: 48 runs, 24 pairs, 48 summaries, 20 checksums |

C-07 authority in this verdict is the `authoritative-verification/` capture only:
[`oracle.json`](../../benchmarks/evidence/c07-cluster-fault-gate/authoritative-verification/oracle.json),
[`provenance.json`](../../benchmarks/evidence/c07-cluster-fault-gate/authoritative-verification/provenance.json)
and [`SHA256SUMS`](../../benchmarks/evidence/c07-cluster-fault-gate/authoritative-verification/SHA256SUMS).
The root `fault-gate.jsonl`/`oracle.json` and the `final-verification/` narrative are
historical and are not used as the current gate; the capture's own index says so in
[`README.md`](../../benchmarks/evidence/c07-cluster-fault-gate/README.md). The root C-07
README still contains stale historical candidate narrative (for example the 144-record /
four-scenario section and the superseded `final-verification/` discussion); it is retained
unchanged and is **not** evidence for this verdict.

## 2. Hypotheses and exact verdicts

The six hypotheses below are the scoped PoC claims audited by this verdict. They are not
new requirements and do not change the roadmap.

### H1 — Idle connection density

**Scoped claim:** the prototype accepts 10,000 concurrent authenticated idle TCP
sessions on the recorded host with zero failed attempts and measured peak RSS/FD bounds
during the 3 s hold.

**Verdict: PASS, host-scoped and exploratory.** Three repetitions reported
10,000/10,000 authenticated sessions with 0 failures, setup rates of 3,868–4,093
connections/s over a 3 s hold, peak broker RSS 105.81–106.30 MiB and 10,010 FDs. The
sampled kernel TCP socket memory was 700,416–1,748,992 bytes as a namespace aggregate,
not broker-exclusive ([A-07 Results](../../benchmarks/evidence/a07-2708c7c/REPORT.md),
[A-07 `results.json`](../../benchmarks/evidence/a07-2708c7c/results.json)).

**Counterevidence:** the host is a 4-logical-CPU Intel i3-9100F with about 31.7 GB
RAM ([A-07 Host and method](../../benchmarks/evidence/a07-2708c7c/REPORT.md)); the
13,803,520,000-byte connection envelope is an admission guard, not allocated resident
memory. The result proves this host state, not a general 10k capacity or the normative
50,000-session PERF-D1/PERF-M1 targets.

**NOT_RUN:** 50,000 idle TLS sessions, incremental idle RAM slope, 10k active
sessions, H1 rig, cgroup-exclusive broker memory. This 10k idle point is a
single-density observation, not the incremental slope required by PERF-M1
(≤96 KiB per idle client and ≤2 vCPU at 50k;
[requirements §8.2](../requirements/BROKER_REQUIREMENTS_v1.1.1.en.md)). The earlier 10k
`NOT_RUN` is retained as historical host state in
[`q0-f9221b3`](../../benchmarks/evidence/q0-f9221b3/REPORT.md) and is superseded only for
the `2708c7c` host state.

### H2 — Q0 delivery and fan-out

**Scoped claim:** Q0 delivers to all matching local subscribers under the stated
profiles, isolates slow/credit-starved subscribers, and accounts for every missing copy
as a policy drop/reject rather than an unclassified loss.

**Verdict: PASS for fan-out mechanics and accounting; no capacity claim.** The A-07
1:1000 profile delivered 20,000/20,000 measured copies per repetition; the 100p/10s
profile delivered 10,000/10,000 per repetition; the basic 1:1 profile delivered
1,000/1,000 ([A-07 and q0-f9221b3 summary](../../benchmarks/evidence/q0-f9221b3/REPORT.md)).
D-02 independently received every expected copy in N1-low, N1-moderate and N1-fanout
for both sides ([D-02 Pair labels and N1 table](../../benchmarks/evidence/d02-nats-comparison/REPORT.md)).

**Counterevidence:** the controlled 5,000/s point admitted all 5,000 but delivered only
3,311–3,887 (66.22–77.74%); the 10,000/s point delivered 9,973–10,000 (99.73–100.00%).
All missing copies were broker `DROP_NEWEST`, not rejects, client shedding or unknown
outcomes ([A-07 Results](../../benchmarks/evidence/a07-2708c7c/REPORT.md)). The
non-monotonic result is valid observed policy behaviour but is not a capacity curve.

**NOT_RUN:** maximum sustainable Q0 rate, mixed N:N capacity, 30-minute stability,
identical drop/credit policies versus NATS. D-01's 20,000/s overload point is
pressure-only and delivered 17,266–17,742/40,000
([D-01 Q0 points](../../benchmarks/evidence/d01-selective-reliability/REPORT.md)).

### H3 — Q1 and Q2 durability

**Scoped claim:** Q1 does not lose an externally acknowledged `COMMITTED_LOCAL` on
process kill with intact disk; Q2 returns `COMMITTED_QUORUM` only after a durable
majority and refuses a new quorum ACK without majority.

**Verdict: PASS inside the process-kill, loopback, three-process scopes.** B-07 reports
26/26 PASS campaigns covering publication and consumer crash barriers, generation
fencing, sparse ACKs and seven WAL fault points; every externally received
`COMMITTED_LOCAL` was recovered with the same identity, digest, incarnation and offset
([B-07 report](../../benchmarks/evidence/q1-durability-5c4f92d/REPORT.md)). C-03 reports
18/18 Raft scenarios PASS ([C-03 journals](../../benchmarks/evidence/c03-q2-raft/)),
C-04 reports 14/14 publish scenarios and 11 majority proofs
([C-04 proof matrix](../../benchmarks/evidence/c04-q2-publish/PROOF_MATRIX.md)), C-05
reports 12/12 consumer scenarios with 16 successful ACKs and 16 majority proofs
([C-05 oracle](../../benchmarks/evidence/c05-q2-consumer/oracle.json)), and C-07's
authoritative capture reports 5/5 scenarios, 8 majority proofs and 0 violations over
217 records ([C-07 oracle](../../benchmarks/evidence/c07-cluster-fault-gate/authoritative-verification/oracle.json)).

**Counterevidence:** C-06's own wire result says `full_c06: NOT_RUN`; it proves
wrong-class rejection and four focused isolation scenarios, not full C-06 acceptance
([C-06 `wire-result.txt`](../../benchmarks/evidence/c06-q1-q2-isolation/wire-result.txt)).
The **executed owner migration/fencing** evidence is separate: C-02's durable old-owner
fence and metadata migration were verified, and C-07's metadata election preserves the
committed ownership epoch while expired authority fails closed
([C-07 authoritative oracle](../../benchmarks/evidence/c07-cluster-fault-gate/authoritative-verification/oracle.json),
[C-02 safety matrix README](../../benchmarks/evidence/c02-safety-matrix/)). **Cross-class
and per-partition acceptance remain unproven**: wrong-class wire rejection is executed,
but per-partition wire isolation is not, and `full_c06` is NOT_RUN.
C-07's F10 is a reused native single-shard test, not a fresh two-route broker proof;
its artifact explicitly says “one real Raft shard group, not two broker routes”
([C-07 F10 `native.json`](../../benchmarks/evidence/c07-cluster-fault-gate/case-bound-run/native.json)).
D-02 publication/consumer ACK and durability remain `PARTIAL` because no external
per-ACK fsync/quorum barrier was demonstrated
([D-02 limitations](../../benchmarks/evidence/d02-nats-comparison/REPORT.md)).

**NOT_RUN:** physical power loss or torn-write hardware, independent physical failure
domains, multi-host Raft, metadata-quorum loss combined with Q2 data-quorum loss,
per-partition wire isolation, full C-06 migration matrix. A process kill on intact disk
is not a power-loss certificate.

### H4 — Functional separation, with performance isolation kept distinct

**Scoped claim:** Q0 admission/delivery does not await Q1 fsync or Q2 Raft; Q1 and Q2
remain distinct durability domains; a Q2 quorum loss does not fabricate an ACK or stop a
healthy Q1 commit.

**Verdict: functional separation PASS; full scheduler isolation NOT_RUN; observed
contention is not proof of cause.** C-06 records Q1 `COMMITTED_LOCAL 42 2` while two of
three Q2 voters are killed and a Q2 publish only times out as uncertain
([C-06 README](../../benchmarks/evidence/c06-q1-q2-isolation/README.md)). C-07 records
Q0 and Q1 continuity and a typed `StaleEpoch` refusal without a durable record
([C-07 authoritative oracle](../../benchmarks/evidence/c07-cluster-fault-gate/authoritative-verification/oracle.json)).
B-07's Q0 isolation fixture and Q1 crash matrix keep the volatile and durable paths
separate ([B-07 report](../../benchmarks/evidence/q1-durability-5c4f92d/REPORT.md)).

**Observed contention, not causal isolation proof:** D-01 observed Q0 ACK p99 at
1.565–1.865 ms in the mixed P4 profile versus 0.908–0.944 ms isolated; Q1 mixed
11.782–12.810 ms versus isolated 7.778–16.667 ms
([D-01 core isolated vs mixed](../../benchmarks/evidence/d01-selective-reliability/REPORT.md)).
D-02's mixed Rovqet lanes show multi-second Q1/Q2 offer-to-receipt tails while delivery
completes ([D-02 N4 table](../../benchmarks/evidence/d02-nats-comparison/REPORT.md)).
These are contention observations; they do not prove fsync, Raft or scheduler causation,
and full CONTROL/BULK scheduler isolation was not run.

**NOT_RUN:** full CONTROL/BULK scheduler isolation (D-01 `P5-scheduler-isolation`
`NOT_RUN`), per-operation fsync/Raft wait correlation, one Q2 route per broker in the
current live build, and any production priority contract.

### H5 — Tested comparative advantage

**Scoped claim:** against a semantically constrained NATS baseline, Rovqet shows a
measurable resource or latency advantage without weaker delivery or ACK semantics.

**Verdict: tested receipt advantage FAIL; overall H5 and equal durable ACK
INCONCLUSIVE; VAL-01 NOT_RUN.** Delivery identities were matched in N1-low,
N1-moderate, N1-fanout, N4-mixed and isolated RF1/RF3
([D-02 pair labels and isolated table](../../benchmarks/evidence/d02-nats-comparison/REPORT.md)).
But Rovqet's offer→receipt p99 was higher in the tested sustained points:

| Profile | Rovqet p99 ns | NATS p99 ns | Source |
| --- | ---: | ---: | --- |
| N1-low r1/r2/r3 | 1,422,070 / 1,448,870 / 1,423,787 | 828,836 / 838,010 / 818,758 | [N1 table](../../benchmarks/evidence/d02-nats-comparison/REPORT.md) |
| N1-moderate r1/r2/r3 | 12,963,163 / 19,180,896 / 19,336,833 | 983,294 / 1,019,141 / 971,085 | [N1 table](../../benchmarks/evidence/d02-nats-comparison/REPORT.md) |
| N1-fanout r1/r2/r3 | 72,173,426 / 82,662,944 / 36,810,217 | 31,712,444 / 31,230,903 / 30,560,370 | [N1 table](../../benchmarks/evidence/d02-nats-comparison/REPORT.md) |
| N4-mixed Q1 r1/r2/r3 | 18,466,044 / 2,814,276,350 / 11,904,473,642 | 4,600,291 / 4,473,906 / 4,751,552 | [N4 table](../../benchmarks/evidence/d02-nats-comparison/REPORT.md) |
| N4-mixed Q2 r1/r2/r3 | 49,189,454 / 1,894,093,387 / 6,179,957,652 | 12,612,821 / 13,443,253 / 15,565,498 | [N4 table](../../benchmarks/evidence/d02-nats-comparison/REPORT.md) |
| Isolated RF3 r1/r2/r3 | 47,086,034 / 45,588,242 / 46,258,260 | 12,516,188 / 16,038,231 / 12,019,341 | [Isolated Q1/RF1 and Q2/RF3 finals](../../benchmarks/evidence/d02-nats-comparison/REPORT.md) |

The RF1 Rovqet r2 offer→receipt p99 is 2,174,731,031 ns while NATS r2 is 3,938,007 ns
([isolated finals](../../benchmarks/evidence/d02-nats-comparison/REPORT.md)). The
corrected replay removed warm-up samples from NATS PubAck histograms; the corrected ACK
tables are the ones cited ([source pin and corrected replay](../../benchmarks/evidence/d02-nats-comparison/SOURCE-PIN.md)).

**Counterevidence in Rovqet's favour, not enough for an advantage:** a representative
isolated RF1 resource sample shows Rovqet broker RSS 9.72–10.82 MB versus NATS nodes
16.18–23.43 MB, but process counts and idle Q2 context differ
([D-02 isolated resources](../../benchmarks/evidence/d02-nats-comparison/REPORT.md)).
That is a resource observation, not a VAL-01 advantage.

**ACK comparison:** Core `PublishedUnconfirmed`, JetStream `STORED_ACK`, Rovqet
`COMMITTED_LOCAL`/`COMMITTED_QUORUM`, and confirmed consumer ACK are different
boundaries; publication/consumer ACK and durability are `PARTIAL` because no external
per-ACK fsync/quorum barrier was observed
([D-02 pair labels and limitations](../../benchmarks/evidence/d02-nats-comparison/REPORT.md)).
Therefore equal durable ACK is **INCONCLUSIVE**, not a Rovqet win or loss.

**Denominator caveat:** D-02's mixed Rovqet lanes reuse D-01 runs, but D-01 and D-02 do
not use the same warm-up convention in every count. The N4-mixed summary records Q1
1,500 total offers / 1,250 measured and Q2 300 / 250
([`summaries.json`](../../benchmarks/evidence/d02-nats-comparison/summaries.json),
[`replay-corrections-all.json`](../../benchmarks/evidence/d02-nats-comparison/replay-corrections-all.json)).
Compare measured denominators only; do not compare a D-01 raw total to a D-02 corrected
count.

**NOT_RUN:** H1/50k comparative runs, TLS/mTLS, equal per-ACK durability, equal
fan-out/drop policy, multi-host, VAL-01. A resource win on one 50 msg/s RF1 sample is not
a general advantage.

### H6 — Mixed-workload predictability

**Scoped claim:** mixed Q0+Q1+Q2 latency is predictable and stable at the tested
conservative load.

**Verdict: predictable latency FAIL; scoped delivery stability PASS.** Valid runs
contain counterexamples: Rovqet N4-mixed Q1/Q2 offer-to-receipt p99 reached
2.814 s / 1.894 s in r2 and 11.904 s / 6.180 s in r3
([N4 table](../../benchmarks/evidence/d02-nats-comparison/REPORT.md)); isolated RF1 r2
still reached 2.175 s ([isolated finals](../../benchmarks/evidence/d02-nats-comparison/REPORT.md));
D-01's conservative P4-long r3 recorded Q1 PUB_ACK p99 1,782.924 ms, Q2 PUB_ACK p99
1,520.563 ms and Q2 consumer-ACK p99 867.256 ms
([D-01 sustained confirmation](../../benchmarks/evidence/d01-selective-reliability/REPORT.md)).
These are valid observed tails, not pressure-invalid rows.

**Delivery stability is separate:** in the same points all measured deliveries completed
and measured backlog returned to zero; D-02's N4 mixed delivery was complete in all six
side runs, with post-SIGKILL ack floors Q1 1500/1500 and Q2 300/300
([N4 table](../../benchmarks/evidence/d02-nats-comparison/REPORT.md)). Q0-moderate-long
sustained 25 s at 2,000 msg/s with zero measured backlog and ACK p99 1.037–1.207 ms
([D-01 sustained confirmation](../../benchmarks/evidence/d01-selective-reliability/REPORT.md)).
Thus “delivery completed” and “latency was predictable” are separate claims; only the
former is supported.

**Counterevidence to a blanket “Rovqet is always slow”:** mixed r1 Q1/Q2 p99 was
18.5 ms / 49.2 ms, isolated RF3 was 45.6–47.1 ms, and Q0 was stable in its moderate
profile ([N4 table](../../benchmarks/evidence/d02-nats-comparison/REPORT.md),
[D-01 sustained confirmation](../../benchmarks/evidence/d01-selective-reliability/REPORT.md)).
The counterexamples falsify a stable-tail claim, not every individual run.

**NOT_RUN:** causal attribution of tails to fsync/Raft/generator/host scheduling; full
CONTROL/BULK isolation; longer soak; five-run H1 statistics.

## 3. Separate verdicts

### MVP completeness — `RESEARCH_MVP_COMPLETE`

The architecture-16 research-MVP ladder is complete at the prototype profile. This says
the research gates have executed evidence and an honest D verdict; it does **not** say
production-complete or competitive-value-successful. Competitive value remains
**INCONCLUSIVE independently** of this completeness verdict.

| Arch-16 gate | Minimum proof | Executed evidence | Verdict |
| --- | --- | --- | --- |
| A — Q0 | real 1:N and N:N exchange, steady load, slow-consumer isolation | A-07 1:1, 1:1000, 100p/10s; D-01 slow/credit-starved and mixed runs; D-02 matched delivery | PASS in prototype scope |
| B — Q1 | kill/restart with intact disk: no acknowledged loss; retry does not duplicate within the window | B-07 26/26 crash/fault campaigns; C-06 Q1 restart and fail-closed history | PASS in intact-disk process-kill scope |
| C — Q2 | 3-node cluster; fail one node after acknowledged write; no quorum denies new ACK | C-03 18/18, C-04 14/14 + 11 majority proofs, C-05 12/12 + 16 ACKs, C-07 5/5 + 8 majority proofs | PASS in loopback three-process scope; F10 shard-only, one Q2 route, physical failure NOT_RUN |
| D — evaluate | deterministic generator, semantic rubric, p95/p99/p99.9, resources/egress, fault oracle | D-01 36-run matrix + long confirmation; D-02 48-side replay; this verdict | Evidence complete as research; **competitive value INCONCLUSIVE** |

The A/B/C claims remain bounded by the caveats above: C-06 `full_c06` is `NOT_RUN`, C-07
F10 is a reused shard-level native artifact rather than a two-route proof, and D-02
publication/consumer ACK and durability are `PARTIAL`
([D-02 limitations](../../benchmarks/evidence/d02-nats-comparison/REPORT.md),
[C-06 wire result](../../benchmarks/evidence/c06-q1-q2-isolation/wire-result.txt),
[C-07 F10](../../benchmarks/evidence/c07-cluster-fault-gate/case-bound-run/native.json)).
No audited artifact shows a nondeferrable MVP invariant *violation*; the remaining gaps
are proof coverage and production scope, not a demonstrated blocker.

### Correctness — PASS inside the exercised scopes

The independent oracles are green on the audited artifacts: B-07 26/26, C-03 18/18,
C-04 14/14 with 11 majority proofs, C-05 12/12 with 16 ACKs and 16 majority proofs,
C-06 4/4 with 73 records and 0 violations, and C-07 5/5 with 217 records and 0
violations ([B-07](../../benchmarks/evidence/q1-durability-5c4f92d/REPORT.md),
[C-03](../../benchmarks/evidence/c03-q2-raft/),
[C-04](../../benchmarks/evidence/c04-q2-publish/PROOF_MATRIX.md),
[C-05](../../benchmarks/evidence/c05-q2-consumer/oracle.json),
[C-06](../../benchmarks/evidence/c06-q1-q2-isolation/oracle.json),
[C-07](../../benchmarks/evidence/c07-cluster-fault-gate/authoritative-verification/oracle.json)).
The oracle fixture suite passed 120/120 in this audit, and the C-07 retained-capture
mutation/provenance suite passed 13/13. This is correctness of the *exercised* claims,
not a proof of all production semantics.

### Reproducibility — PARTIAL

Strengths: deterministic seeds, append-only journals, exact identities/digests, source
indexes and checksums, and offline replay. D-02's 48-side replay audit is 38 PASS and 10
`EXPECTED_INVALID_PRESSURE`, with raw journal hashes unchanged; the breakdown is 9
JetStream replay, 30 Core/Q0 replay and 9 D-01 durable replay
([replay coverage](../../benchmarks/evidence/d02-nats-comparison/replay-coverage.json),
[replay corrections](../../benchmarks/evidence/d02-nats-comparison/replay-corrections-all.json)).
D-01's bundle checksums and raw archive checksum pass; B-07's 29-file index passes.

Limits: D-02's original measurement-time generator (`13ccf76c…`) and Python harness
source bytes are **UNVERIFIED**; the campaign executed from dirty trees. The corrected
replay binary (`992b500e…`) is proven from clean `f244b2b`, and the broker source bytes
are proven for `79f1689f…`; those do not retroactively prove the original measurement
harness ([D-02 source pin](../../benchmarks/evidence/d02-nats-comparison/SOURCE-PIN.md)).
C-03's journals have no separate checksum index; they were reconciled directly by the
existing oracle. The RF1 isolated topology remains a single-replica stream on a
three-process NATS cluster with an idle-Q2 Rovqet context, so it is not a single-process
or single-node comparison. One host and three seeds are exploratory, not a confidence
interval.

### Advantage — tested receipt advantage FAIL; overall/equal durable INCONCLUSIVE; VAL-01 NOT_RUN

VAL-01's initial hypotheses are ≥25% more sustainable connections at the same p99, or
≥20% lower CONTROL p99 at equal mixed traffic
([requirements §8.2](../requirements/BROKER_REQUIREMENTS_v1.1.1.en.md)). VAL-01 was not
run. The **tested receipt advantage fails**: delivery was matched, but Rovqet receipt p99
was higher in every sustained comparison cited above, and the mixed multi-second tails
are adverse evidence for a latency advantage. The representative lower Rovqet broker RSS
in one RF1 sample is not enough to offset that. The **overall advantage question and
equal-durable-ACK comparison are INCONCLUSIVE**, because ACK/durability semantics are
`PARTIAL` and no per-ACK fsync/quorum boundary was externally observed. No claim that
Rovqet is generally slower is made: the evidence is profile-specific, one host, three
seeds, with topology confounds.

### Nonproduction — CONFIRMED

The project is a loopback, plaintext, static-identity research prototype. The following
are explicitly **NOT_RUN** or deferred: 50,000/150,000 sessions, H1 rig, PERF-D1/D2/D3/
R1/P1/M1/C1, VAL-01, TLS 1.3/mTLS, JWT/JWKS, ACL, admin HTTPS/audit, production config
validation, physical power loss, independent physical failure domains, long soak,
rolling upgrade, backup/restore, multi-host clocks, and production SLOs
([MVP explicitly deferred](../architecture/16-mvp-scope.md),
[requirements §8](../requirements/BROKER_REQUIREMENTS_v1.1.1.en.md),
[D-01 limitations](../../benchmarks/evidence/d01-selective-reliability/REPORT.md),
[D-02 limitations](../../benchmarks/evidence/d02-nats-comparison/REPORT.md),
[C-07 limitations](../../benchmarks/evidence/c07-cluster-fault-gate/README.md)).
Nothing in this verdict may be quoted as production readiness.

## 4. Observed weaknesses and the smallest diagnostic for each

These are audit findings with a diagnostic, not a new phase or a request to expand the
backlog.

1. **Rovqet mixed durable tails.** Valid N4 Q1/Q2 p99 reached seconds
   ([N4 table](../../benchmarks/evidence/d02-nats-comparison/REPORT.md)). Smallest
   diagnostic: one repeated mixed run with per-operation fsync/Raft timestamps and
   `/proc/<pid>/io`, rather than inferring causation from end-to-end latency. Until
   then, record "observed tail, cause unproven".
2. **A-07 5k/10k non-monotonic delivery.** 5k delivered 66.22–77.74% while 10k delivered
   99.73–100.00% ([A-07 Results](../../benchmarks/evidence/a07-2708c7c/REPORT.md)).
   Smallest diagnostic: repeat both points with the same short window and record
   bounded queue occupancy/overload-state counters; do not claim a capacity curve.
3. **D-02 ACK/durability PARTIAL.** `STORED_ACK` and `COMMITTED_LOCAL/QUORUM` are not
   the same boundary ([D-02 pair labels](../../benchmarks/evidence/d02-nats-comparison/REPORT.md)).
   Smallest diagnostic: one externally observed per-ACK crash barrier per side, with
   the two ACK meanings kept separate; do not manufacture equivalence.
4. **D-02 original source provenance.** Original generator and Python harness bytes are
   UNVERIFIED ([SOURCE-PIN](../../benchmarks/evidence/d02-nats-comparison/SOURCE-PIN.md)).
   Smallest diagnostic: archive the exact source and rebuild hash during the next
   measurement; for this evidence, keep the UNVERIFIED label.
5. **C-06 is not full C-06.** `full_c06: NOT_RUN`; per-partition wire isolation and
   physical loss remain unproven ([C-06 wire result](../../benchmarks/evidence/c06-q1-q2-isolation/wire-result.txt),
   [C-06 README](../../benchmarks/evidence/c06-q1-q2-isolation/README.md)). Smallest
   diagnostic: a single native or wire per-partition cross-ACK rejection at the current
   head, or keep the claim scoped exactly as written.
6. **C-07 F10 is shard-only and reused.** The F10 artifact is a native
   `two_partitions_in_one_shard_group_stay_independent` test from `fafa557c`, not a
   fresh two-route broker observation ([F10 `native.json`](../../benchmarks/evidence/c07-cluster-fault-gate/case-bound-run/native.json)).
   Smallest diagnostic: rerun that exact native command at current head and save the
   output; do not present it as two-route wire isolation.
7. **C-04 archived-journal oracle ordering.** Calling `reconcile_q2_publish` with its
   default `require_conclusion=True` on the archived journal returns INVALID because the
   journal's final line is the appended `oracle_verdict`, not the `conclusion`
   ([C-04 journal](../../benchmarks/evidence/c04-q2-publish/q2-publish.jsonl)). The
   recorded campaign oracle and an independent call with `require_conclusion=False` are
   PASS. Smallest diagnostic: accept a conclusion anywhere in the journal, or document
   the non-default call; no campaign rerun is needed.
8. **B-07 ledger numbers differed from the canonical measurement artifact.**
   The prior ledger summary said 790 µs/1.28 ms publish and 66/125 µs fsync, while
   [`measurements.json`](../../benchmarks/evidence/q1-durability-5c4f92d/measurements.json)
   and the [B-07 report](../../benchmarks/evidence/q1-durability-5c4f92d/REPORT.md)
   record 883 µs/1.45 ms publish, 794/1.235 ms ACK and 56/163 µs fsync. This D-03 work
   corrects the ledger in the separate B-07 commit. This is a documentation
   inconsistency, not a durability failure.

## 5. Unverified and NOT_RUN facts

- Physical power loss, torn writes and filesystem corruption on real hardware: NOT_RUN.
- Independent physical failure domains or multi-host Raft: NOT_RUN. C-03/C-07 are
  loopback processes on one host.
- 50,000/150,000 sessions and H1/PERF/VAL-01: NOT_RUN.
- Full CONTROL/BULK scheduler isolation: NOT_RUN (D-01 `P5-scheduler-isolation`).
- Full C-06 acceptance, per-partition wire isolation, Q1 migration matrix: NOT_RUN or
  partial.
- D-02 per-ACK fsync/quorum equivalence and any advantage from it: PARTIAL/INCONCLUSIVE.
- Original D-02 measurement generator and Python harness source bytes: UNVERIFIED;
  original D-02 broker source bytes PROVEN by clean rebuild, but do not transfer that to
  the unverified harness.
- C-07 F10 fresh execution and two-route isolation: NOT_RUN; the current authoritative
  campaign reuses the earlier native shard-level artifact.
- Production security, operational procedures and SLOs: deferred by design.

## 6. Audit commands and observed outcomes

Run from repository root at `5dcf4d9`; no campaign was rerun and no broker source was
changed.

```sh
git status --porcelain=v1
# initial state before this D-03 work: ?? .serena/ only; .serena data untouched
# this D-03 work adds D03-VERDICT.md and edits README/tasks only

cargo fmt --all -- --check
# exit 0

cargo check --workspace --locked
# exit 0

cargo test --workspace --locked
# exit 0; 444 passed, 0 failed, 0 ignored

python3 scripts/check_docs.py
# documentation checks PASS: 74 markdown files, 36 roadmap tasks
# (the PASS line is the contract; the markdown count is an observation and may vary)

python3 -m unittest discover -s benchmarks -p 'test_*.py'
# Ran 36 tests ... OK

python3 benchmarks/verify_d02_evidence.py
# PASS: 48 runs, 24 pairs, 48 summaries, 20 checksums

sha256sum -c benchmarks/evidence/a07-2708c7c/SHA256SUMS
# 6/6 OK

python3 - <<'PY'  # B-07 source-index verification
# 29 files, 0 missing/mismatched
PY

sha256sum -c benchmarks/evidence/d01-selective-reliability/SHA256SUMS
# OK
sha256sum -c benchmarks/evidence/d01-selective-reliability/raw-generator-evidence.sha256
# raw-generator-evidence.tar.xz: OK

python3 - <<'PY'  # C-03 existing oracle over all 18 journals
# scenario-01..18: PASS
PY

python3 - <<'PY'  # C-04/C-05/C-06/C-07 existing reconciliers
# c04 PASS (require_conclusion=False), c05 PASS, c06 PASS, c07 PASS
PY

python3 scripts/test_q1_oracle.py
# Ran 120 tests ... OK

C07_MUTATION_JOURNAL=benchmarks/evidence/c07-cluster-fault-gate/authoritative-verification/fault-gate.jsonl \
python3 scripts/test_c07_capture_mutations.py
# Ran 13 tests ... OK

git diff --check
# exit 0 after documentation edits (see final handoff)
```

Recorded CI URLs in earlier evidence entries were not re-verified by this local audit. The
D-03 candidate itself was verified externally: run `49176155737` on `a17a487` succeeded
in all seven jobs, and the D-03 ledger records that run. The follow-up ledger/README
commit must pass its own exact-head CI. No benchmark campaign was rerun.

## 7. Final verdict

The concept is **not falsified on correctness** inside the exercised scopes and there is
**no observed nondeferrable MVP gate blocker**. It is **not validated on differentiated
value**: delivery is matched, but the tested receipt latency is adverse; durable ACK
equivalence is inconclusive; mixed latency tails are real counterexamples; and the
required scaling, security and physical-failure evidence is NOT_RUN. D-03 therefore
returns **`RESEARCH_MVP_COMPLETE`** for the research MVP, with **competitive value
INCONCLUSIVE independently**, correctness **PASS (scoped)**, reproducibility **PARTIAL**,
tested receipt advantage **FAIL**, overall/equal durable ACK **INCONCLUSIVE**, VAL-01
**NOT_RUN**, and production status **CONFIRMED NONPRODUCTION**.
