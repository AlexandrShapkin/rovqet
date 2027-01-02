# Q0 exploratory measurements

Build the broker and independent Rust client/oracle in release mode:

```sh
cargo build --release --locked -p rovqet-server -p rovqet-testkit
python3 -m unittest discover -s benchmarks -p 'test_*.py'
python3 benchmarks/run_q0.py --output benchmarks/results/q0-unique-run
```

The output directory must be new. Every repetition starts a separate broker and
separate generator process. The default matrix uses three independent repetitions
with seeds 42, 43 and 44. Select a bounded subset with, for example:

```sh
python3 benchmarks/run_q0.py --profiles A-basic,B-fanout,C-many-to-many \
  --repetitions 3 --seed 42 --output benchmarks/results/q0-throughput
```

`profiles.json` contains the exact CLI workload configurations. `rate` is total
open-loop offered messages/second; zero means a burst. `messages` is the measured
message count; warmup messages are additional and remain in the event evidence.
All participants use real authenticated TCP sessions. `D-idle-*` establishes and
holds real connections; no virtual clients are substituted for failed sessions.
The tool is isolated plaintext loopback research software, not a production or
H1/PERF/VAL-01 qualification.

## Evidence files

- `manifest.json`: source commit, dirty-tree flag, environment, seeds and per-run
  completion/invalid/NOT_RUN status.
- `<profile>-rN/run.json`: exact commands, configuration, generator summary,
  resource summary and every broker metric snapshot.
- `resources.jsonl`: 100 ms samples by default, broker and generator RSS, CPU
  seconds, FD count, loopback counters and `/proc/net/sockstat` evidence.
- `broker.stderr`: periodic and final `BROKER_METRICS` records, including actual
  broker admission/delivery/drop/expiry and outstanding queue accounting.
- `generator/`: independent JSONL event evidence, aggregate oracle result and raw
  latency distributions produced by `rovqet-testkit`.

The generator uses a single monotonic clock origin for offers, send/ACK and
subscriber reception. The runner never subtracts broker timestamps and never
averages percentiles across repetitions. Preserve each histogram and run result
separately. CPU is reported as one logical core = 100%; the mean covers sampled
process lifetime, including setup and drain, while peak interval CPU helps expose
load-generator saturation. It is not a steady-state CPU claim. Cgroup quotas are
recorded where accessible; host CPU count alone may overstate the available CPU.

Loopback RX/TX and socket memory are not broker-exclusive. Loopback counters cover
the network namespace, and `/proc/net/sockstat` memory may include host activity.
These values must not be silently attributed to Rovqet alone. Missing metrics are
`UNAVAILABLE`, not zero. The resource summary does not replace raw samples.
Connection-density incremental RSS should compare actual authenticated connection
counts and held-session RSS across profiles, not treat the configured limit as a
measurement. The connection envelope is a conservative configured safety bound,
not actual RSS or allocated memory.

Above 1,024 broker connections, the runner adds an explicit connection-memory
budget only if its envelope (1,380,352 bytes per configured session) fits within
75% of current `MemAvailable` and accessible remaining cgroup memory. Otherwise
the run is `NOT_RUN`, with the exact limiting factor in `run.json`. Other process,
FD, port or authentication failures remain visible in generator evidence. The
10,000-connection profile is attempted only when the safety calculation permits.

Raw output is ignored by Git. Commit selected compact summaries/histograms and a
reproducible report, preserving the full local event/resource evidence separately
and retaining content hashes if raw files are not committed. An invalid process
exit, missing/malformed summary, logger failure or resource evidence error must
not be reported as a successful broker measurement.

Direct tool example and independent append-only evidence replay:

```sh
cargo run -p rovqet-testkit -- q0-load --endpoint 127.0.0.1:7443 \
  --publishers 1 --subscribers 1 --messages 1000 --rate 1000 \
  --payload-bytes 256 --seed 42 --output /tmp/rovqet-example-new
cargo run -p rovqet-testkit -- replay --run /tmp/rovqet-example-new
```

Each publisher has a bounded pending queue (default 128). Open-loop offers keep
following their schedule without waiting for broker ACKs; a full generator queue
is counted as `client_dropped`, separately from a broker rejection. Scheduler
lateness, generator CPU and offered-to-delivery latency expose generator limits.
`--duration-secs` derives the message count from `--rate` when `--messages` is
omitted; `--warmup-secs` or `--warmup-messages` excludes warmup from measured
histograms while preserving all warmup events. Queue, oracle and logger state
have explicit caps. Evidence saturation invalidates the run, never silently
omits events. Connection setup and publisher settlement have deadlines; uncertain
or incomplete outcomes remain separate from missing admitted copies.

The oracle correlates run-scoped unique IDs in deterministic payloads, along
with publisher IDs and SHA-256 digests. SDK wire message IDs remain session-scoped;
no broker dedup state is used. `--check-order true` diagnoses inversions only
within each publisher's fixed partition key at each subscriber; it makes no
cross-partition/global ordering claim. JSONL replay must match every oracle
aggregate. Exact nanosecond-value frequency maps retain the complete distribution,
with p50/p95/p99/p99.9 calculated by nearest rank, not averaged percentiles.

Rates expose both observation-window goodput (including final settlement/drain)
and active-window goodput (first measured offer through last measured offer,
ACK or delivery). The latter excludes empty drain time but retains rejected,
client-dropped and unknown counts. Latencies include ACK and same-generator-clock
send-to-receipt and offer-to-receipt distributions, so publisher queue delay is
visible. Missing admitted copies are Q0 observations and are never reclassified
as expiry without broker telemetry; unknown outcomes are never called definite
loss. Broker drop/expiry telemetry includes warmup, while oracle measured counts
exclude it. These totals must not be compared without that distinction.

## Pinned NATS Core baseline (R0-03)

Use the same release testkit and profiles for both backends. The official Linux
amd64 NATS Server 2.11.10 release archive is SHA-256 pinned in `install_nats.py`:

```sh
python3 benchmarks/install_nats.py --output /tmp/rovqet-nats-server-2.11.10
python3 benchmarks/run_q0.py --backend nats \
  --nats-server /tmp/rovqet-nats-server-2.11.10 \
  --profiles A-basic,B-fanout,C-many-to-many,D-idle-128,D-idle-512,D-idle-1024,D-idle-4096,E-slow,F-overload,F-burst \
  --repetitions 3 --seed 42 --output benchmarks/results/nats-new
```

`nats/core.conf` is an isolated plaintext loopback development configuration with
static test credentials, 256KiB maximum payload and 256KiB per-connection pending
output ceiling (NATS requires max_payload <= max_pending; Rovqet allows1MiB frames,
while both compared workloads use at most1KiB). The runner copies it into every run directory, substitutes only
the profile's maximum connection count, verifies the server version, starts a
fresh server, discovers its actual ephemeral TCP listener and stops it on exit.
Resource sampling, deterministic seed, offered schedule, payload identities,
JSONL event oracle and histograms reuse the Rovqet path. The generator uses the
official `async-nats` Rust client, isolated in the testkit crate. No queue groups
are used: exact subject `demo` subscriptions all receive physical copies. Rovqet
routes the same demo topic across four partitions; NATS Core has no partition
ownership or matching priority/resource hierarchy.

NATS Core publishes are **unconfirmed client enqueue operations**, never Rovqet
`ADMITTED`. In pinned async-nats0.39, `flush()` only flushes the local socket
writer. The generator separately uses a bounded unique temporary-subject
self-echo barrier to establish server processing after authentication, SUB
registration, publisher settlement and closure. This is not a per-publication
admission or recipient-delivery acknowledgement. These control publications are
outside workload ID accounting but remain in resource and network samples. Compare actual received
IDs and same-process monotonic send-to-receipt distributions. Never compare Core
publish-enqueue latency with Rovqet PUB_ACK latency. Missing unconfirmed copies
remain separate from missing admitted copies. Server rejection/expiry reasons
that Core cannot expose per publication are UNAVAILABLE, rather than invented.

The slow consumer configurations are deliberately semantically different:
Rovqet enforces delivery credits, DROP_NEWEST and broker queue TTL; NATS Core has
no equivalent credit replenishment or per-message TTL in this profile and may
disconnect slow consumers at its pending-output boundary. SDK/client channel
capacities do not imply identical effective kernel/runtime buffering.
`E-credit-starved` is explicitly NOT_RUN for NATS. A slow/overload observation is
useful but does not establish an equivalent drop policy or durability advantage.
The high-density resource-envelope safety check is retained for both baselines;
10,000 sessions remain NOT_RUN when the host cannot safely cover the envelope.

Sustained-rate runs are INVALID for capacity claims if actual offered rate is
below90% of requested, maximum scheduling lateness exceeds the larger of5ms and
10% of the offer window, or the bounded generator queue sheds offers. Reasons
remain in `run.json`; original traces and distributions are retained. A burst has
no sustained target and its client-side shedding is counted explicitly.

Future-only `nats/jetstream-single.conf` and `nats/jetstream-cluster.conf` prepare
isolated bounded storage templates. They do not create streams or consumers and
are not executed Q1/Q2 comparisons. Separate store directories, replica counts,
fsync/commit and consumer-ACK semantics need validation when corresponding Rovqet
functionality exists. No durable equivalence is claimed here.

## D-02 semantically constrained comparison harness

Revision 2 of the D-02 harness is predeclared in [D02-PLAN.md](D02-PLAN.md) and
[d02-profiles.json](d02-profiles.json). The main matrix is N1-low, N1-moderate,
N1-fanout, N1-overload, N1-slow and N4-mixed, with three seeds and 5 s warm-up / 25 s
measured / 12 s drain (N1-overload uses its declared shorter pressure window). N1 uses
the proven `run_q0.py` Core runner. N4-mixed runs Q0 500/s + Q1 50/s RF1 + Q2 10/s RF3
concurrently on one real three-process NATS cluster and the analogous Rovqet P4 lanes.
Revision 3 also runs isolated `N4-isolated-rf1` and `N4-isolated-rf3` at the same
25 s × 3 seeds and same lane rates/clients/payloads, with the RF1 three-process/idle-Q2
topology confound disclosed. The earlier N2/N3/N5/M1 smoke definitions are historical.

```sh
cargo build --release --locked -p rovqet-testkit --bins
python3 benchmarks/run_d02.py --shapes N1-low,N1-moderate,N1-fanout,N1-overload,N1-slow,N4-mixed \
  --repetitions 3 --output benchmarks/results/d02-main \
  --nats-server /tmp/rovqet-nats-server-2.11.10 --verify-release
python3 benchmarks/run_d02.py --shapes N4-isolated-rf1,N4-isolated-rf3 \
  --repetitions 3 --output benchmarks/results/d02-isolated \
  --nats-server /tmp/rovqet-nats-server-2.11.10 --verify-release
```

The executed revision-2/3 main and isolated matrices are retained in
[evidence/d02-nats-comparison/REPORT.md](evidence/d02-nats-comparison/REPORT.md).
JetStream PubAck histograms were corrected by offline replay from unchanged raw
journals; original oracle outputs and replay corrections are retained separately.
The earlier initial smoke remains in [evidence/d02-initial-smoke/REPORT.md](evidence/d02-initial-smoke/REPORT.md).
This is exploratory research, not D-03 or a production/H1/PERF/VAL-01 claim. JetStream
stores must be on a checked persistent mount; each node's effective
`store_dir` from `/jsz?config=true` is recorded, and a tmpfs/ramfs/overlay/unknown
store fails closed. The existing `nats/jetstream-*.conf` files remain future templates
and are not used as evidence; their `/tmp` paths are commonly tmpfs on this host.

The raw journal records `published_unconfirmed` for Core local enqueue and `stored`
for JetStream PubAck separately from Rovqet `ADMITTED`/`COMMITTED_LOCAL`/
`COMMITTED_QUORUM`. A confirmed JetStream consumer ACK is a double-ACK server
response, not per-ACK consumer-state fsync. `/proc/<pid>/io`, all cluster members being
current, and SIGKILL survival are supporting observations only. The runner captures a
bounded same-store SIGKILL/restart, then reconciles actual stream sequences,
identities/digests, consumer ack floor and pending count. Missing or unproven actual
RF/sync/store/restart evidence downgrades the comparison to `PARTIAL` or
`NOT_COMPARABLE`; the delivered-copy metric can remain `MATCHED` independently.

Source/config anchors for the pinned server are listed in D02-PLAN.md §7. The release
binary hash, exact version, `go version -m`, release/source archive SHA-256 values,
per-node config hash, effective `sync_always`/`sync_interval` and store mounts are
recorded in the manifest before API success is trusted.

## D-01 mixed-QoS envelope

The bounded exploratory D-01 profiles and their validity criteria are predeclared in
[D01-PLAN.md](D01-PLAN.md) and [d01-profiles.json](d01-profiles.json). The runner
starts real broker/voter processes and a real-SDK generator, then replays the raw
class-specific event log against persisted Q1 WAL identities/digests, Q2 voter
states, and durable cursors:

```sh
cargo build --release --locked -p rovqet-server -p rovqet-testkit -p rovqet-sdk --bins --examples
python3 benchmarks/run_d01.py --profiles P1,P2,P3,P4 --output benchmarks/results/d01-new
```

`P5-baseline`, `P5-pressure-low` and `P5-pressure-high` keep the same 10 publishers,
1 subscriber and 256-byte payload while varying only the offered rate. They measure
the actual protected wire `PUB_ACK` reply under ordinary Q0 data pressure. Pressure
points are pressure evidence only, never sustainable samples. Full scheduler
`CONTROL`/`BULK` topic isolation remains `NOT_RUN`: the development broker has no
supported topic-class route, and client hints are not trusted.

`Q0-low`, `Q0-moderate` and `Q0-overload` provide safe low, moderate and bounded
overload points with the same 10 publishers and 2 subscribers. `Q0-overload` is
count-reconciled pressure evidence only.

`P6-idle` and `P6-active` are a focused comparable active-client contrast: the same
2,000 real idle sessions, with and without a concurrent 1p→2s Q0 active lane. This
does not rerun the A-07 10k idle profile and does not create a combined 10k density
claim.

`resources.jsonl` retains per-process `/proc/<pid>/io` alongside RSS, CPU and FD
samples for each broker/voter and generator. The D-01 bundle's `resources.jsonl.gz`
contains the complete combined samples for all final runs; its
`latency-distributions.jsonl.gz` is a representative exact histogram export, while
full exact distributions remain re-derivable from each run's oracle summary. The runner also records the
filesystem/mount and statvfs facts for the output, Q1 and Q2 directories, Q1 segment
count/bytes plus MANIFEST presence, and SHA-256 hashes of every binary used. A
tmpfs/ramfs path is explicitly not a persistent-disk claim. Q1 evidence is a live SDK
read of the current owner's file-backed WAL, not an offline post-crash replay.
Fsync/quorum latency, replication wire bytes and exclusive kernel socket memory remain
`UNAVAILABLE`; CPU means include setup/drain and are not steady-state claims; a
Q1−Q0 or Q2−Q1 latency difference is never attributed solely to fsync or replication.

Per-run tables and observation-derived SVG plots are generated with:

```sh
python3 benchmarks/summarize_d01.py --results-root benchmarks/results \
  --prefix d01-bffb133-core --prefix d01-bffb133-q0 \
  --prefix d01-bffb133-p5 --prefix d01-bffb133-p6 \
  --prefix d01-a93ec43-long-confirm \
  --output benchmarks/evidence/d01-selective-reliability
python3 benchmarks/plot_d01.py --results-root benchmarks/results \
  --output benchmarks/evidence/d01-selective-reliability/graphs
python3 benchmarks/analyze_d01_sustained.py --results-root benchmarks/results \
  --prefix 'd01-a93ec43-long-confirm/*' \
  --output benchmarks/evidence/d01-selective-reliability/sustained
python3 benchmarks/plot_d01_sustained.py \
  --analysis benchmarks/evidence/d01-selective-reliability/sustained/sustained-analysis.json \
  --output benchmarks/evidence/d01-selective-reliability/graphs/sustained
```

The executed exploratory bundle is
[evidence/d01-selective-reliability/REPORT.md](evidence/d01-selective-reliability/REPORT.md).
It keeps pressure and negative points separate from safe points, commits the compact
generator JSONL/persisted/oracle archive, and does not mark D-01 DONE pending
independent review.

Official references: [server release](https://github.com/nats-io/nats-server/releases/tag/v2.11.10),
[configuration](https://docs.nats.io/reference/config/),
[Core publish](https://docs.nats.io/using-nats/developer/sending), and
[slow consumers](https://docs.nats.io/running-a-nats-service/nats_admin/slow_consumers).

The repeated Core/Q0 results and invalid-run details are in
[evidence/nats-438fa0c/REPORT.md](evidence/nats-438fa0c/REPORT.md). Pair matching
workloads without equating publication acknowledgment semantics:

```sh
python3 benchmarks/compare_q0.py --rovqet benchmarks/results/new-rovqet \
  --nats benchmarks/results/new-nats --output /tmp/new-comparison.json
```

A result with event-evidence overflow is INVALID even if some subscriber copies
were received. Its partial recorded offer/delivery counts cannot represent the
complete workload. The runner preserves this failure, and replay rejects it.


## Sparse-activity exactly-10,000-session comparison

The predeclared packet is in
[evidence/high-density-sparse-activity/METHODOLOGY.md](evidence/high-density-sparse-activity/METHODOLOGY.md)
with [sparse-activity-profiles.json](sparse-activity-profiles.json). A run uses one
broker process plus an independent idle-session generator and, for B/C, an independent
active Q0 generator:

```sh
python3 benchmarks/run_sparse.py --profiles S-A-idle-10000 \
  --backend rovqet --output benchmarks/results/sparse-activity-nats-comparison/...
python3 benchmarks/reconcile_sparse.py --bundle
```

`run_sparse.py` records raw journals and process samples; `reconcile_sparse.py`
independently re-parses the journals, verifies exact identities/digests and retention,
binds samples to the measured offer window, and writes the evidence summary/graphs.
Keep Rovqet `ADMITTED` separate from NATS `PublishedUnconfirmed`; this is loopback
exploratory work, not TLS, production or general-capacity evidence.

## Post-MVP performance diagnostics

The bounded post-MVP research package is predeclared in
[POST-MVP-PERFORMANCE-PLAN.md](POST-MVP-PERFORMANCE-PLAN.md). Its canonical evidence
report is
[evidence/post-mvp-performance/REPORT.md](evidence/post-mvp-performance/REPORT.md)
and its scoped [LEDGER.md](evidence/post-mvp-performance/LEDGER.md), with compact observations, hash-indexed raw inputs (stores excluded) and observation-
derived graphs. It records the Q1 whole-log sync boundary, E3 publisher-count A/B,
E2/E4 segment-count contrast, E6 25 s isolated/mixed tails, Q2 retained-history
scaling, and the final N1-fanout rule/outcome. The historical D-03 verdict is
unchanged; no optimization was selected or implemented.

## M0.1a capacity model

The versioned preliminary capacity model is
[capacity-model-v1.json](capacity-model-v1.json), implemented by
[capacity_model.py](capacity_model.py) and tested by
[test_capacity_model.py](test_capacity_model.py). It distinguishes measured,
assumed, unknown and predicted values and fails closed when unknown kernel/TLS/
durable-CPU inputs are not explicitly assumed. Run the worked forecast with:

```sh
python3 benchmarks/capacity_model.py --scenario-id worked_example
python3 -m unittest benchmarks.test_capacity_model -v
```

The supporting report, residual explanation and frozen validation points are in
[evidence/m0-capacity-model/REPORT.md](evidence/m0-capacity-model/REPORT.md);
the frozen ADR-001…005 and baseline selection methodology is
[architecture 17](../docs/architecture/17-m0-evaluation-methodology.md). No new
benchmark was executed by this publication.

## M0.1b common workload and external oracle calibration

The Rust `rovqet-testkit` common-workload module (`crates/testkit/src/m0b.rs`) and
`m0b-control` binary provide deterministic IDs/recipients/payload digests, independent
append-only generator and real loopback-TCP receiver journals, t0/t1/t2/ta/tr/tc
metrics, honest `UNKNOWN` outcomes, raw nearest-rank quantiles and an explicit
log-linear HDR-style histogram with precision bounds and overflow/underflow counts.
`m0_common_workload.py` is an independent Python recomputation of the plan, counts,
verdicts and quantiles; `run_m0_common_workload.py` runs the real control-receiver
scenarios and isolated synthetic vectors, writes manifests/checksums and verifies the
archive:

```sh
python3 benchmarks/run_m0_common_workload.py
python3 benchmarks/m0_common_workload.py verify \
  --evidence-dir benchmarks/evidence/m0.1b-common-workload
python3 -m unittest benchmarks.test_m0_common_workload -v
```

Committed evidence and limitations are in
[evidence/m0.1b-common-workload/REPORT.md](evidence/m0.1b-common-workload/REPORT.md).
Real runs (`real/`) use two separate processes on the available single-host loopback
rig; deterministic control vectors (`synthetic/`) are never pooled with them. This is
exploratory calibration for the common workload and oracle: no H1/PERF/VAL-01 result,
ADR winner or production claim is made.
## M0.1f placement, grouping and scheduler trials

`crates/testkit/src/m0f/` and `m0f-trial` implement the isolated M0-C scheduler,
placement and durable-shard grouping trials; `m0f-profiles.json`,
`m0f-calibration.json` and `m0f-passport.json` are the frozen inputs, `m0f_oracle.py`
independently recomputes raw journals and `run_m0f_trials.py` runs/seals the archive.
`test_m0f_trials.py` covers deterministic plans, model properties, reconciliation and
negative/tamper cases. Evidence is in
[evidence/m0.1f-m0c/REPORT.md](evidence/m0.1f-m0c/REPORT.md); attempts 1–4 are preserved
separately as invalid measurement/reporting evidence and never pooled. Reproduce:

```sh
cargo build --release -p rovqet-testkit --bin m0f-trial --locked
python3 benchmarks/run_m0f_trials.py --evidence-dir benchmarks/evidence/m0.1f-m0c \
  --profiles benchmarks/m0f-profiles.json --passport benchmarks/m0f-passport.json \
  --calibration benchmarks/m0f-calibration.json --binary target/release/m0f-trial
python3 benchmarks/m0f_oracle.py verify --evidence-dir benchmarks/evidence/m0.1f-m0c
python3 -m unittest benchmarks.test_m0f_trials -v
cargo test -p rovqet-testkit --lib m0f --locked
```
