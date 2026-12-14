# Q2 fresh-only opt-in incremental persistence — rev 4

Status: **IMPLEMENTED, FRESH BACKEND OPT-IN; CORRECTNESS CAMPAIGNS EXECUTED.**
Revision 4 supersedes the rev 3 design and the independent-design review gate for this
slice. It is still a development-profile backend: loopback, plaintext, one host, and no
production/SLO/power-loss claim.

Source pin before this revision's changes:
`446a23131819bfb3513d8b92cf7c8baf20ea2699` (local `main`, equal to `origin/main`).
The rev 3 evidence directory, all 29 pre-existing untracked artifacts, `.serena/`,
D-03 and roadmap tasks P-01..P-03 were not modified. Historical C-03..C-07 evidence is
not overwritten: every rev 4 campaign writes to a separate directory below `rev4/`.

Changes in this revision (the review findings that rev 3 did not close):

| # | Rev 3 gap | Rev 4 disposition |
| --- | --- | --- |
| V1 | Sub-batching would publish durable and shared prefixes and could return a partial response vector. | **The entire OpenRaft `apply` batch is one SQLite transaction.** No row, full `LogId`, membership or revision is durable or shared before `COMMIT`; no partial prefix exists. |
| V2 | Bounds were accounting-time, after some entries had mutated memory. | A conservative upper bound is checked **before the first entry mutates memory**. An oversized batch fails without publishing and leaves the durable prefix unchanged. |
| V3 | A failed voter could keep answering. | A failed state-machine write sets a shared fence. The Q2 route reports `STORAGE_UNAVAILABLE` and never ACKs again until restart recovery. |
| V4 | An apply failure could be treated as a definite rejection. | A batch failure is fatal/uncertain: no response vector, no definite rejection, `OUTCOME_UNKNOWN` for the in-flight operation. |
| V5 | Install image and DB authority were separate steps. | The installed full `LogId`, membership, revision and the exact image bytes + SHA-256 are **one DB transaction**. A crash keeps both or neither. |
| V6 | Pre-Raft recovery could require a compacted entry or lower an acknowledged state. | Recovery compares DB applied `LogId`, log last/purged, entry-at-applied and image/provenance by full `LogId`; it never lowers the applied state and never needs a compacted entry. |
| V7 | Saved ACK could be served from a down Q2. | A configured-but-down Q2 returns `STORAGE_UNAVAILABLE`; it does **not** read a saved ACK or serve a stale FETCH. Q0/Q1 continue. |

---

## 1. Configuration and compatibility

- `--q2-state-backend legacy` (default): exactly the historic `state.json` backend.
- `--q2-state-backend fresh-sqlite` (opt-in): fresh-only SQLite backend.
- The same switch is available on `q2-raft-node` for the process harness and on the
  server Q2 route.
- `state.json` is the **v2 marker** for the fresh backend. The legacy reader refuses it
  (observed with the actual prior binary at `446a231`; see
  [`evidence/v2-marker-prior-binary.txt`](evidence/v2-marker-prior-binary.txt)).
- `fresh-sqlite` refuses an existing legacy `state.json`, legacy snapshot pair,
  `state.db` without a marker, or a log with committed entries/a purge pointer before
  any write. `legacy` refuses a v2 marker or `state.db`. There is **no migration** and
  no empty-start path.

Marker-first lifecycle:

1. acquire the state directory advisory lock;
2. refuse every existing legacy/new artifact when the directory is not fresh;
3. write the v2 marker with `db_ready:false`;
4. create `state.db.migrating`, schema and initial meta, `DELETE` journal + `FULL`;
5. close/fsync, rename to `state.db`, fsync the directory;
6. rewrite the marker with `db_ready:true`;
7. open the Raft log (the marker exists before the log is created);
8. run pre-Raft recovery, then `Raft::new`.

---

## 2. SQLite store and schema

`rusqlite = "=0.39.0"` with `features=["bundled"]`; the lock resolves
`libsqlite3-sys 0.37.0`. `PRAGMA journal_mode=DELETE`, `PRAGMA synchronous=FULL`,
`busy_timeout`, one connection per Q2 state machine. WAL remains rejected because the
recorded probe showed a corrupted WAL silently reverting committed state while
`integrity_check` returned `ok`.

Tables: `meta`, `partitions`, `messages`, `payloads`, `producers`,
`producer_outcomes`, `groups`, `sparse_acks`, `ack_outcomes`, `provenance`.

Encoding:

- 128-bit identifiers are 16-byte big-endian BLOBs; u64 keys are 8-byte big-endian
  BLOBs; a partition key is `tenant u64 | topic u64 | partition u32` (20 bytes);
  producer keys are `principal u128 | producer_id u128` (32 bytes).
- Each row stores canonical key columns, a JSON value and a SHA-256 over
  `table tag || key columns || value`.
- `meta` stores the identity, full applied `LogId`, membership, revision, row count and
  logical bytes, sealed by its own SHA-256.

Every startup and every recovery-image read:

1. requires `PRAGMA integrity_check == ok`; a structural error fails closed;
2. requires the schema, `meta` row and identity;
3. verifies every row checksum;
4. reconstructs the state and verifies message offsets are contiguous from 0, payload
   digests, retained payload bytes, producer outcomes below `next_sequence`, group
   cursors/sparse/ACK outcomes inside the committed range, and no orphan rows;
5. recomputes row count and canonical logical bytes and refuses a mismatch;
6. re-runs the existing committed-message validation.

This is a **full startup check**, not a per-commit history scan. A normal commit writes
only the exact rows changed by the batch.

---

## 3. Whole-batch apply contract

`ShardStateMachine::apply` first collects the batch and checks a conservative upper
bound (`MAX_TXN_ROWS=8192`, `MAX_TXN_BYTES=8 MiB`, and the 64 MiB logical shard bound).
If the bound cannot fit, it returns a storage error **before mutating memory**; no
offset, row or shared revision is published.

Otherwise it applies every entry in order, records the exact changed rows, and commits
all of them plus one `meta` row (last applied full `LogId`, membership, revision, row/
byte counters) in one `BEGIN IMMEDIATE` transaction. `COMMIT` returns only after the
durable barrier. Only then is the shared applied view published and the response vector
returned.

Consequences:

- a blank/membership entry and a normal command in one batch are atomic;
- a multi-entry batch has no durable prefix: a crash before commit loses the whole
  batch, a crash after commit keeps the whole batch;
- a failed commit leaves the previous durable prefix and sets the voter fence; the
  in-memory result is not published and the in-flight operation is `OUTCOME_UNKNOWN`,
  never a definite rejection;
- the original OpenRaft batch metric stays `q2_apply_batch`; the fresh store additionally
  emits `q2_store_txn`/`_end`, `q2_store_txn_rows` and `q2_store_txn_bytes`.

`GroupClaim`, stale/fenced decisions, duplicate publication and duplicate ACK remain
deterministic and are never blocked by the new-row budget. Admission still applies only
to new data rows.

---

## 4. Snapshot, install and recovery

A validated snapshot install writes all replacement rows, the applied full `LogId`,
membership, revision and a `provenance` row containing the exact image bytes and SHA-256
in **one transaction**. The image files are then published; if that file publication is
interrupted, the DB provenance is the trusted recovery source.

Pre-Raft recovery compares:

- DB applied full `LogId`;
- Raft log last full `LogId` and purge point;
- the stored entry at the DB applied index, when present;
- the published `snapshot.json` + `snapshot-meta.json` pair;
- the committed install provenance.

Rules:

- if DB applied is behind a purge, only a validated image whose full `LogId` covers the
  purge is installed forward;
- DB applied is never lowered; a stale image is replaced from the validated DB;
- an image at the same full `LogId` must agree byte-for-byte, otherwise recovery fails;
- a present but foreign/corrupt snapshot is refused by identity/checksum unless a
  committed provenance image covers it;
- a DB ahead of an empty/purged log is kept and its snapshot is rebuilt; no compacted
  entry is required;
- no acknowledged state is rolled back. A corrupt DB is never replaced by `state.json`.

OpenRaft 0.9.26 queues the full snapshot install and updates `purge_upto` before the
state-machine worker completes the install (`following_handler`). A kill in that window
can therefore leave the durable purge ahead of the DB commit.

The adapter now persists the verified full image as `install-pending.image` plus a
last-written `install-pending.meta.json` (target `LogId`, membership, image SHA-256 and
size) **before** the install DB transaction. Pre-Raft recovery installs that image when
the DB is behind the purge, so the voter is at the target full `LogId`/membership before
`Raft::new`. If the pending image is missing or does not cover the purge, startup fails
closed **before Raft starts**: no vote, election, replication ACK or Q2 authority exists
for the unproven prefix. The authoritative purge pointer is never lowered and recovery
never depends on a purged suffix.

The recorded C-03 snapshot/install/purge scenarios are in
[`c03-fresh-pending/`](c03-fresh-pending/); the prior binary's v2-marker failure is in
[`evidence/v2-marker-prior-binary.txt`](evidence/v2-marker-prior-binary.txt).

---

## 5. Q2-only configured-unavailable stub

Startup no longer exits the process when the Q2 route cannot open. The broker keeps
Q0/Q1 and exposes a `q2::Service` stub with the configured topic/partition/incarnation:

- startup failure or a fenced voter: new publish/fetch/claim/ACK return
  `STORAGE_UNAVAILABLE`;
- an in-flight operation that fails at the durable boundary is uncertain and returns
  `OUTCOME_UNKNOWN`, not a rejection or a success;
- **no saved ACK and no stale FETCH are served while down**;
- no Q1 fallback;
- Q0/Q1 continue;
- a healthy route is used exactly as before.

Unit coverage: `a_configured_but_down_service_refuses_definitely`.

### LIVE state-fault isolation

`scripts/test_q2_state_faults.py` (added to the `q2-publish` CI job) runs real broker
and SDK processes:

- **Startup unavailable:** node 1 is configured with `fresh-sqlite` over a legacy
  `state.json`; the Q2 route refuses before writing a marker/db. Q0 published and was
  delivered to a subscriber, Q1 committed and re-read through the external SDK, Q2
  publish returned `StorageUnavailable` with no success, and Q2 FETCH returned
  `StorageUnavailable` instead of a batch.
- **Runtime transaction failure, before commit:** after three healthy Q2 commits, a
  fault-injection build returns an injected apply error before `COMMIT`. The Q2 client
  receives `OutcomeUnknown` (never `COMMITTED_QUORUM`), the next FETCH returns
  `StorageUnavailable` and no old message, and Q0/Q1 still publish and deliver. Restart
  converges without a duplicate; the failed leader may lack the entry while the majority
  retains it, which is reported as uncertain, not as a definite rejection.
- **Runtime transaction failure, after commit:** the transaction returns an error after
  `COMMIT`; the client is uncertain, the voter is fenced, no stale FETCH is served, and
  restart recovers the committed entry exactly once.
- **Deterministic kill points:** `apply_before_commit` and `apply_after_commit` barriers
  write a reached marker and wait; the parent SIGKILLs the leader there. The client never
  reports success, and restart yields one consistent prefix without a duplicate.

Exact journal: [`q2-state-faults/faults.jsonl`](q2-state-faults/faults.jsonl).

`scripts/test_q2_snapshot_kill.py` (also in the `q2-publish` CI job) runs a real lagging
follower with the leader's snapshot and an actual log purge:

- one committed publication plus a consumer group cursor is retained on the follower;
- the follower is stopped, the leader publishes until its snapshot is published and its
  log purge passes the follower's **next needed entry**;
- the follower restarts with `install_before_commit` or `install_after_commit` armed at
  the store transaction, writes a reached marker, and is SIGKILLed there;
- after a normal restart it must recover the same installed image, full `LogId`,
  membership, message identities, group cursor/ACK outcome, and baseline retained
  messages despite the actual purge;
- a second independent restart reproduces the same applied `LogId` and cursor;
- deleting the pending image after the kill (the residual OpenRaft purge-before-install
  window) makes the process refuse Q2 before `Raft::new`, with no Q2 authority.

Both install boundaries and the no-pending fail-closed case PASS. The journal is
[`q2-snapshot-kill/snapshot-kill.jsonl`](q2-snapshot-kill/snapshot-kill.jsonl). The
purge pointer is never rewound. The verified image is persisted as the pending image
before the install transaction, and pre-Raft recovery either installs a validated image
that covers the purge or fails closed before `Raft::new`; a voter with an unproven
prefix is never admitted to consensus. The kill/injection barriers used by these
scripts exist only in a `fault-injection` build; the default production path has no
test-only behaviour. This is not power-loss evidence.

---

## 6. Executed correctness evidence

All artifacts are isolated under this `rev4/` directory. The legacy runs use the same
harnesses and the new selector (`legacy`) to prove the default path did not regress.

| Gate | Legacy | Fresh SQLite | Evidence |
| --- | --- | --- | --- |
| Rust 1.85 `cargo check -p rovqet-consensus --locked` | PASS | PASS | local output recorded below |
| Rust 1.85 `cargo check --workspace --locked` | PASS | PASS | local output recorded below |
| Consensus unit tests | 50 PASS | 50 PASS (fresh subset 7) | `cargo test -p rovqet-consensus --lib` |
| C-03 Raft storage | 18/18 PASS | 18/18 PASS | `c03-legacy/`, `c03-fresh-pending/` |
| C-04 publish | 14 scenarios, 11 committed, 11 majority proofs | same | `c04-legacy/`, `c04-fresh-postfix/` |
| C-05 consumer | 12/12 PASS, 16 ACKs, 16 majority proofs | same | `c05-legacy/`, `c05-fresh-pending/` |
| C-06 isolation | 4/4 PASS | 4/4 PASS | `c06-legacy/`, `c06-fresh/` |
| C-07 fault gate | 5/5 PASS, oracle PASS | 5/5 PASS, oracle PASS | `c07-legacy/`, `c07-fresh-postfix/` |
| Live startup/runtime/kill state faults | n/a | 5/5 PASS | `q2-state-faults/` |
| Snapshot install kill points | n/a | 3/3 PASS | `q2-snapshot-kill/` |
| Q2-only down stub | unit PASS | unit PASS | `cargo test -p rovqet-server --bin rovqet a_configured_but_down_service` |

The C-04/C-05/C-06/C-07 harness read paths were extended to observe the fresh schema
read-only when the v2 marker is present; the legacy `state.json` path is unchanged.
Those changes are evidence tooling only and are not part of recovery. Every file in this
revision is listed in [`SHA256SUMS`](SHA256SUMS); `sha256sum -c` passes for all 1339 rows.

Exact commands (abbreviated; each campaign's own journal is authoritative):

```text
cargo +1.85.0 check -p rovqet-consensus --locked
cargo +1.85.0 check --workspace --locked
cargo test -p rovqet-consensus --lib
C03_EVIDENCE_DIR=$PWD/benchmarks/evidence/q2-incremental-persistence/rev4/c03-legacy \
  ROVQET_Q2_STATE_BACKEND=legacy python3 scripts/test_q2_raft.py
C03_EVIDENCE_DIR=$PWD/benchmarks/evidence/q2-incremental-persistence/rev4/c03-fresh-pending \
  ROVQET_Q2_STATE_BACKEND=fresh-sqlite python3 scripts/test_q2_raft.py
C04_EVIDENCE_DIR=.../c04-{legacy,fresh} ROVQET_Q2_STATE_BACKEND={legacy,fresh-sqlite} \
  python3 scripts/test_q2_publish.py
C05_EVIDENCE_DIR=.../c05-{legacy,fresh} ROVQET_Q2_STATE_BACKEND={legacy,fresh-sqlite} \
  python3 scripts/test_q2_consumer.py
C06_EVIDENCE_DIR=.../c06-{legacy,fresh} ROVQET_Q2_STATE_BACKEND={legacy,fresh-sqlite} \
  python3 scripts/test_q1_q2_isolation.py
C07_EVIDENCE_DIR=.../c07-{legacy,fresh-wrapper} ROVQET_Q2_STATE_BACKEND={legacy,fresh-sqlite} \
  python3 scripts/test_cluster_fault_gate_fresh.py
```

Observed failures during development are retained, not overwritten:
`c04-fresh-attempt1/`, `c05-fresh-attempt1/`, `c07-fresh-attempt1/`. They are not
counted as PASS evidence; the corrected runs are the directories cited above.
`scripts/test_cluster_fault_gate.py` is byte-for-byte unchanged so the retained C-07
capture provenance still verifies; `scripts/test_cluster_fault_gate_fresh.py` is a
read-only wrapper that patches only the two state observers and runs the original
scenario functions.

### Rust 1.85 result

`cargo +1.85.0 check -p rovqet-consensus --locked` and
`cargo +1.85.0 check --workspace --locked` both exited 0. The workspace
`rust-version` remains 1.85; no WAL switch and no MSRV raise was made. CI still has no
dedicated 1.85 job; that remains a process gap, not a build failure.

---

## 7. E7 retained-history rerun — partial, not a claim

A minimal committed E7 profile set is now
[`benchmarks/e7-profiles.json`](../../../e7-profiles.json). It uses the existing D-01
runner and testkit generator, the same release broker binary, and selects the backend
through `ROVQET_Q2_STATE_BACKEND`. Profiles are Q2-only, three voters, 10 msg/s, 256 B,
25 s measured, 0/16/64 s preload, 12 s drain, seeds 42/43/44.

Executed on 2026-12-14:

- **Fresh:** all 9/9 runs `COMPLETE` and oracle-valid.
- **Legacy:** 8/9 `COMPLETE`; `Q2-H640-r3` is `INVALID` because the independent replay
  reports `q2 measured publication 742 did not commit (Unknown)`. The invalid run is
  preserved in `e7-legacy-2/`; it was not rerun, averaged or hidden.
- Therefore H0 and H160 are valid matched pairs; **H640 is INCOMPARABLE**. No H640
  performance claim is made.
- An earlier legacy attempt is preserved as `e7-legacy/` (raw inputs in
  `e7-legacy-1-raw.tar.xz`); its H640 runs were `INVALID` because the generator timeout
  was still 60 s for a 64 s preload. They are retained, not counted.

Representative same-process state-persist distributions (p50/p99, ns; each voter written
separately, no percentile arithmetic):

| Run | Legacy persist p50 / p99 | Fresh persist (`q2_store_txn`) p50 / p99 |
| --- | --- | --- |
| H0 r1 | 11.40–12.22 ms / 23.31–23.80 ms | 8.54–9.76 ms / 14.35–16.39 ms |
| H160 r1 | 18.50–19.48 ms / 39.38–43.22 ms | 8.58–9.64 ms / 15.21–16.25 ms |
| H640 r1 | 25.65–26.70 ms / 61.55–66.37 ms | 8.35–9.22 ms / 13.48–13.84 ms |

The fresh backend is materially lower for every valid voter and seed in H0/H160, including
p99. Per-run `run.json`, `persisted.json`, generator `summary.json`, resource samples and
metadata are under `e7-legacy-2/` and `e7-fresh/`; the large raw voter/generator/diag
files are preserved in `e7-legacy-2-raw.tar.xz` and `e7-fresh-raw.tar.xz` with their
checksums. The compact per-run stage summaries are under `e7-stage-summaries/`.

### Bounded mixed regression

`benchmarks/e7-mixed-profiles.json` runs the same three-voter broker binary with Q0
500/s, Q1 50/s and Q2 10/s, 5 s warm-up / 25 s measured / 12 s drain, seeds 42/43/44.

- Both sides: 3/3 `COMPLETE` and generator-valid, with Q0 12,500 measured offers and
  25,000 deliveries, Q1 1,250 offers/1,250 deliveries/1,500 ACKs, Q2 250 measured
  offers/250 deliveries/300 ACKs, and zero missing measured deliveries.
- Q2 ACK p99: legacy 47–952 ms; fresh 28–41 ms. Q1 ACK p99: legacy 20–462 ms; fresh
  13–73 ms. Q0 ACK p99: legacy 3.4–3.6 ms; fresh 2.8–3.1 ms. These are observed
  same-host tails, not a scheduler-isolation or production claim.
- Raw inputs are preserved in `e7-mixed-{legacy,fresh}/` plus the corresponding
  `-raw.tar.xz`; compact values are in `e7-metrics.json`.

### Bytes, process writes and recovery timing

- Fresh `q2_store_txn_bytes` p50 is ~415 B/txn; legacy `q2_state_write_bytes` p50 is
  198–728 KB/persist across H0/H160/H640. These are canonical/userspace stage bytes, not
  physical device writes.
- Process `/proc/<pid>/io` write-byte deltas (broker + voters, sampled lifetime):
  H0 fresh ~57 MB vs legacy ~116–128 MB; H160 fresh ~104–109 MB vs legacy ~314–334 MB;
  H640 fresh ~326 MB vs legacy ~1.20–1.44 GB. OS write counters are not fsync
  attribution.
- Deterministic snapshot-install recovery took 0.55 s (`install_before_commit`, which
  uses the pending image) and 0.05 s (`install_after_commit`, DB already at target) from
  restart to the leader's applied message count on this host, with full
  LogId/membership/image and cursor 1 preserved. This is a restart timing, not
  power-loss recovery.

**Still NOT RUN:** P4 scheduler isolation and production operations. C-03's 18 scenarios
and C-07's 5 scenarios provide three-voter fault coverage; the pinned D-02 RF3 pair is
reported below as a scoped comparison, not a production claim.

### Pinned D-02 RF3 with the fresh backend

A bounded `N4-isolated-rf3` D-02 run (pinned NATS 2.11.10, 3 repetitions, same 25 s/
10 msg/s/256 B workload) used the fresh Q2 backend for the Rovqet side. The final
run was launched at tracked source `283d60c`; `working_tree_dirty` is true only because
the preserved untracked `.serena/`/rev3 evidence is intentionally not committed.

- All 3 Rovqet and 3 NATS runs COMPLETE; delivery `MATCHED`, replication factor
  `MATCHED`, publication/consumer ACK and durability `PARTIAL` by the existing D-02
  semantics. No equal-durable-ACK implication.
- Rovqet Q2 ACK p99: 24.0 ms / 1,571.0 ms / 23.6 ms. NATS: 7.75 / 7.81 / 8.53 ms.
  The Rovqet r2 outlier is preserved, not averaged. The NATS side is a stored
  acknowledgement, not a per-ACK quorum/fsync proof.
- Raw runs, pair verdicts and extracted summaries are under `d02-rf3-clean/` and
  `d02-rf3-fresh/`; the earlier dirty-run copy is retained separately.


**Still NOT RUN:** mixed P4 bounded diagnostics, recovery/snapshot duration, and
conditional RF3. RF3 was gated on a material win; the observed persistence win is
material for H0/H160, but the H640 pair is invalid and the mixed/RF3 campaigns were not
executed. No RF3, mixed, ACK-tail or production claim is made.

---

## 8. What this revision does not prove

- No production, public-ingress, TLS/JWT/ACL, multi-host or independent-failure-domain
  claim; loopback plaintext development profile only.
- No power-loss, ENOSPC/EIO/device-cache or torn-hardware proof. SIGKILL on intact disk
  is not power loss.
- SQLite structural integrity was checked; per-row checksums close the sampled payload
  corruption gap, but no proof covers every possible page/bit flip.
- The fresh DB is trusted only as local disk state. It does not independently authenticate
  a whole-store rollback to an older internally consistent prefix; none of the probes
  proves that, and the design does not claim it.
- No WAL support; WAL is rejected.
- No online or offline legacy migration; existing legacy directories must stay on the
  legacy backend until a separately reviewed offline tool exists.
- Mixed P4, conditional RF3, 1.85 CI gating and production operations are NOT RUN.
