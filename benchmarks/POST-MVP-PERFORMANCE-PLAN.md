# Post-MVP performance/diagnostic plan — bounded research package

Status: **diagnostic research only.** No D-03 verdict edit, no broker optimisation, no
production or public-ingress work, no push. The authoritative correctness oracle remains
the D-01/D-02 replay and persisted-input path.

Baseline source for this package: clean local `cc0296f9e377aa325772cde36a194dabec8687c0`
(measurement code `348e350`; later evidence-only commits do not change binaries).

## 1. Actual Q1 sync boundary

`rovqet-wal::Wal::sync_inner` is a whole-log barrier, not an active-segment append:

1. `flush_inner()` flushes buffered bytes;
2. it opens and `sync_all()`s **every listed segment** (`for s in &self.segments`);
3. it writes and `sync_all()`s `MANIFEST.tmp`;
4. it renames `MANIFEST.tmp` to `MANIFEST`;
5. it `sync_all()`s the log directory.

Therefore the instrumented Q1 `sync_begin → sync_end` span includes all historical
segment `fsync`s plus manifest write/fsync/rename and the directory barrier. It is not a
single-segment fsync. The `server_timestamp` field remains logical dedup time and is not a
latency clock.

## 2. Safe device/resource limits

- One host: 4 logical CPUs, ~31.7 GB RAM, ext4 under `benchmarks/results`; no network
  ingress beyond loopback; no live/remote hosts.
- Max concurrent processes per run: 3 broker processes + 3 NATS processes + one generator
  and sampler. No parallel campaigns.
- Q1 segment profile: `max_segment_bytes=4096`, payload 256 B, preload bounded at 512
  messages (64 segments observed), measured 50 barriers, fresh directory per run.
  No more than 64 segments and ~1 MiB of diagnostic WAL per run; directories disposable.
- E3 client A/B: total offered rate unchanged; only publisher count changes (Q1 10→20,
  Q2 4→8). Unique producer identities per publisher; no same-identity parallel
  connections; no group-generation/lease change.
- E6: 5 s warm-up / 25 s measured / 12 s drain, 3 seeds; max 3 broker processes and one
  generator per run. Stop on any invalid run rather than averaging pressure away.
- E5: existing D-02 N1-fanout semantics; 1 s/3 s/3 s bounded shape, 3 seeds, pinned
  NATS binary; no JetStream durability equivalence claim.

## 3. Predeclared experiments and falsifiers

### E3-A/B — client publisher serialization (safe A/B)

**Intervention:** same mixed Q0/Q1/Q2 rates/payloads, same 3 seeds, but Q1 publishers
10→20 and Q2 publishers 4→8. The SDK remains serial per connection; increasing publisher
count adds independent connections and producer identities. Consumer group concurrency is
**NOT_RUN**: the current SDK/group path is one serial fetch/ACK loop per consumer, and
multiple consumers in one group would require real lease/generation/rebalance semantics.
Emulating in-flight work with parallel same-identity connections is prohibited.

**Falsifier:** if the 20-publisher variant does not reduce offer→send p99 relative to the
10-publisher variant in at least two of three seeds while send→ACK remains comparable,
the claim that per-publisher serialization is the dominant driver of this short mixed
profile is falsified. If it does reduce it, that is an observed client-serialization
effect, not a broker optimization.

### E2/E4 — controlled Q1 populated segment count

**Intervention:** direct WAL profile using the exact `Wal::sync` path. Fresh directory,
`max_segment_bytes=4096`, payload 256 B, same measured loop, three preload levels
(0, 64, 512 messages → observed 1, 8, 64 segments before the measured loop) and 3 seeds.
Only populated history/segment count changes; measured count/rate/payload are fixed.

**Falsifier:** if sync p50/p99 does not increase materially with populated segment count
across all three seeds, the all-segment sync boundary is not material in this profile. If
it does, that is an observed whole-log barrier cost; it does not by itself select an
optimization.

`/proc/self/io` deltas are recorded; `write_bytes` may be zero because of page cache and
is reported as observed, never converted to a claim. `wchar`/`syscw` are recorded.

### E6 — realistic isolated/mixed tails

**Intervention:** clean 5 s/25 s/12 s P2 (Q1 isolated), P3 (Q2 isolated), and
P4-long-conservative (mixed) runs, 3 seeds, no code change. Preserve every
nonreproduction and invalid run. Resource/backlog evidence comes from the existing
sampler and replay.

**Falsifier:** if the D-01-style mixed tails are absent in all three seeds under the same
workload and clean build, the old multi-second tail is not reproduced in this environment
and must not be treated as a stable property. If reproduced, distinguish observed stage
from cause; no causal claim without same-process spans.

### E5 — focused same-host fanout comparison

**Intervention:** existing D-02 N1-fanout semantics, short bounded window, 3 seeds,
pinned NATS 2.11.10. Compare delivery identities and same-process offer→receipt; keep
Core `PublishedUnconfirmed` separate from Rovqet `ADMITTED`.

**Falsifier:** a missing/extra delivery identity or unmatched workload invalidates the
comparison; a latency difference without equal semantics is not a competitive claim.

## 4. Candidate policy

A candidate is reported only if the diagnostic contrast is material and low-risk, with an
exact narrow diff and correctness gates. No durable boundary change is implemented before
independent review. The current all-segment sync is the main candidate to evaluate:
sync only segments dirtied since the previous barrier, then manifest + directory barrier.
Correctness gates would include every append/sync fault point, crash/restart recovery,
manifest inventory validation, fence/token/ordering invariants, and read-your-acks.


## 5. E7 — Q2 retained-history scaling (this package)

**Intervention:** genuine three-voter Q2 group, fixed measured workload 10 msg/s for
25 s; 0 s / 16 s / 64 s preload at 10/s gives 0/~160/~640
committed records before the measured window. Same payload, rate, group, producers and
3 seeds. Each voter gets an independent data directory and state; the oracle must show
identical committed message identities/digests and completed group cursors on all three
voters.

**Instrumented components (same process only):**

- server serialization/validation and command build (`q2_serialize_*`);
- committed-view clone (`q2_view_clone_*`) in FETCH and ACK;
- total FETCH work (`q2_fetch_*`), including the returned frame construction;
- proposal (`q2_propose_*`);
- Raft log append/fsync (`q2_log_append_*`);
- state apply, durable `state.json` persist and shared-view clone (`q2_apply_*`,
  `q2_state_persist_*`, `q2_shared_clone_*`).

If a component is absent or cannot be measured honestly, it is `UNAVAILABLE`, not zero.

**Falsifiers:** if proposal/FETCH p99 does not trend with retained history, the claim
that retained history causes the trend is falsified. If only proposal grows while view
clone/FETCH do not, the proposal trend alone does **not** prove which internal component
caused it. If durable persistence dominates and no verified safe read-only/projection
change exists, no optimization is applied.

**Safe limits:** 0/160/640 records, 256 B payload, three voters, one host, loopback, 3
seeds, fresh directories; the D-01 warm-up guard is raised from 60 s to 120 s solely to
allow the 64 s/640-record preload; no store copying; retain all files/timings/resources/replay
inputs. No semantic, ordering or durable-boundary change before independent review.

**Acceptance for any candidate optimization:** matched before/after profiles, same oracle
and independent Q2 histories/ACKs, 3 seeds, resource/timing evidence, targeted Q2
recovery/fault tests, and no regression in FETCH/PUBLISH correctness. If no material
avoidable read-only/copy hot path is isolated, record a negative result.


## 6. Final narrow competitive rule (predeclared before fresh 25 s comparison)

**Workload:** matched N1-fanout, 5 s warm-up / 25 s measured / 12 s drain, 3 seeds,
same 60 measured offers, 1,000 subscribers, pinned NATS Core 2.11.10, same host.

**Primary application metric:** matched delivery completeness and same-process
offer→receipt tail. Publication ACK is not the primary metric because Rovqet `ADMITTED`
and Core `PublishedUnconfirmed` are not comparable; publication/consumer durability
stays `INCOMPARABLE`/`PARTIAL` per D-02.

**Decision rule:** report a *tested fanout outcome*, not established superiority.
Rovqet has a practical fanout advantage only if: (a) both sides deliver exactly the
expected 60,000 identities in all three seeds; (b) Rovqet offer→receipt p99 is no higher
than NATS p99 in all three seeds; and (c) Rovqet's median p50 is no higher than NATS's
median p50. If any seed violates (a), the comparison is INCOMPARABLE. If (b) or (c)
fails, report no advantage or an adverse/mixed result. A single short run never
establishes superiority.

No density claim is attempted in this package; 10k/50k density is not rerun.

## 7. E8 follow-up — Q2 state persistence decomposition and exact encoder

Scope added before the 2026-12-14 follow-up measurements (instrumentation commit
`4563649`, candidate commit `2399545`). This extends §5 without changing it.

**Intervention (baseline):** same three-voter `P3` workload as E7 (0/16/64 s preload at
10/s → 0/~160/~640 committed, 250 measured, 256 B, seeds 42/43/44, fresh stores) with
the opt-in broker journal decomposed by exact Raft index into apply batch and class
counts, preimage serialization, sha256, container serialization, clone, temp write, file
fsync, rename, directory fsync and persist total. Userspace preimage/encoded/write bytes
are recorded exactly; the process-lifetime `/proc` write counters are reported only as
aggregate OS context. Percentiles are nearest-rank per process-run; components are never
summed as percentiles, and same-sample unaccounted time is reported.

**Candidate:** if the duplicate serialization/copy is material, serialize the state once,
hash that preimage and assemble the `{version,state,checksum}` container around it.
The candidate is accepted only if (a) its bytes are identical to the historic two-pass
encoding for an empty and a representative state (partitions, producer dedup including a
duplicate replay, consumer claim/sparse/closed cursor and ACK outcomes, membership,
blank), (b) persisted bytes, recovery and snapshot tests are unchanged, and (c) matched
before/after runs show a repeatable machine-level saving. A format, ordering or
transaction/checkpoint change is out of scope and must stop for independent review.

**Falsifiers:** if the second serialization/clone is not material, no candidate is
integrated. If the candidate changes a single on-disk byte, the checksum preimage, the
write order, recovery or a snapshot, it is rejected. If the end-to-end persist or ACK
p99 does not improve, that is reported as no end-to-end win rather than claimed.

**Mixed arm:** the same bounded `P4-long-conservative` 3-seed run with the opt-in journal;
same-process proposal spans may be intersected with persist/Raft-log spans and joined by
message id to generator durations. Cross-process timestamps are never subtracted, and
publisher serialization, storage work, replication, scheduler, GC or CPU causes are only
reported as observed/non-attributed. Nonreproductions are preserved.

**NATS:** no performance campaign is rerun. A matched idle comparison is assessed from
the existing harness and safety limits only; the current `P6-idle` shape is Rovqet-only
and the E5 shape always publishes, so a matched NATS no-traffic shape is not predeclared
and is not run.

## 8. E9 — matched isolated RF3 Q2 comparison after the validated encoder

Predeclared before execution on 2026-12-14, after the exact-byte encoder was validated
(commit `2399545`). This is a bounded tested-outcome comparison, not a superiority,
production-capacity or equivalent-durability claim.

**Profile:** the existing `N4-isolated-rf3` D-02 shape, unchanged: Q2 only, four
producers to one durable group, 10 msg/s, 256 B, three-voter Rovqet group (P3) and a
JetStream stream with three replicas on a three-node NATS cluster. 5 s warm-up /
25 s measured / 12 s drain, seeds 42/43/44, same host, fresh stores, no parallel
campaign.

**Sides and semantics:** the Rovqet side runs the release broker built from this
predeclaration's committed revision; the NATS side runs the pinned NATS Server 2.11.10
(`/tmp/rovqet-nats-server-2.11.10`). Rovqet `COMMITTED_QUORUM` publication ACK and
consumer-ACK commit are **not** claimed equivalent to JetStream PubAck/consumer ACK,
and neither side's fsync, disk layout, replication path or failure domain is claimed
equivalent. Both are single-host loopback processes; RF3 here is a process-replica
arrangement, not three physical failure domains.

**Metrics:** per side and seed, publication offered/acknowledged identities and
outcomes, delivery completeness by identity, generator-measured publication ACK and
consumer-ACK latency percentiles (same-process only), Rovqet same-process persistence
and apply stage percentiles with exact populations (all applied entries: publications,
consumer ACKs, membership/housekeeping, with class counts), and the existing resource
sampler. The persisted oracle and its replay remain authoritative; evidence is retained
in a new directory with checksums and the raw journals/events/resources.

**Pair rule:** a seed pair is latency-comparable only if both sides are COMPLETE, the
declared workload matches, and the delivered/acknowledged identity sets are exactly the
expected ones. Otherwise the pair is `INCOMPARABLE` and is preserved. A valid pair
yields only an observed tested outcome; no percentile is averaged or subtracted across
sides and no threshold declares a winner from one short campaign.

**Exclusions:** if a side is INVALID, or identity/count equality fails, that pair is
excluded from latency comparison with the exact reason recorded. The two INVALID H640
E7 baseline runs are unrelated and remain preserved in §7/§9 evidence; they are not
silently rerun or replaced.

**Limits:** no NATS idle campaign (the feasibility verdict from §7 stands), no sha
acceleration, no incremental transaction/checkpoint redesign, and no change to format,
ordering or recovery contracts.
