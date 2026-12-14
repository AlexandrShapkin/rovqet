# Sparse-activity authenticated-session comparison — predeclared methodology

Status: **PREDECLARED (2026-12-14T10:57:39Z). No canonical measurement was taken before
this file was committed.** This file fixes the profiles, run order, validity rules and
acceptance criteria so they cannot be changed after seeing results.

This is an exploratory loopback development comparison. It is not a production, TLS/JWT/
ACL, multi-host, power-loss, SLO or PERF/VAL-01 qualification. It does not generalize
beyond the measured host, profile and 60 s measured window.

## 1. Question

At exactly 10,000 real authenticated sessions on one broker process and one loopback
interface, does Rovqet retain complete sessions while processing sparse Q0 traffic, and
does it use lower broker-process RSS than pinned NATS Core 2.11.10 in every paired seed?

Two primary profiles keep the total session count fixed at exactly 10,000:

- **A — 60 s idle:** 10,000 authenticated idle sessions held for 60 s. No application
  publication or subscription traffic.
- **B — sparse activity:** 9,900 idle sessions continuously retained while 95 publishers
  and 5 subscribers use 100 additional sessions. The measured work is exactly 6,000 Q0
  offers at 100 offers/s for 60 s, 256-byte payloads, and 5 physical copies per offer
  (30,000 expected copies). Total sessions: 9,900 + 95 + 5 = 10,000.

A conditional **C** profile changes only the active/idle split: 9,500 idle + 495
publishers + 5 subscribers = 10,000 total, with the same 6,000 offers / 30,000 copies /
60 s measured work. C is executed only if every B pair is valid and the host safety
envelope allows it. C is confirmatory, not part of the primary A/B decision.

The question is about retained-session cost under sparse Q0 activity, not an idle-only
result, a TLS result, or a general capacity result.

## 2. Pinned inputs and authentication

| Item | Pin |
| --- | --- |
| NATS server | `/tmp/rovqet-nats-server-2.11.10`, exact version `nats-server: v2.11.10`, SHA-256 recorded in the evidence manifest |
| NATS client | official `async-nats = "=0.39.0"` from the workspace `Cargo.lock` |
| Rovqet | tracked `HEAD` at execution time; release `rovqet-server`/`rovqet-testkit` binaries with SHA-256 in the manifest |
| Rovqet authentication | development protocol AUTH method `0`, data `dev`; server replies `AuthOk` with `PRINCIPAL_ID=1`; plaintext loopback only |
| NATS authentication | static `authorization { user: "rovqet", password: "development" }`; server reports `auth_required=true`; plaintext loopback only |
| NATS config | run-local copy of `benchmarks/nats/high-density.conf` with only `max_connections` substituted to 10,000 |
| Rovqet command | `--listen 127.0.0.1:0 --max-connections 10000`; endpoint discovered from startup output |
| Sampling | 100 ms process RSS/CPU/FD samples; 1 s broker-scoped socket samples and NATS `/connz` samples |

Both sides are explicitly authenticated. No system-wide limit is changed, no privileged
operation is used, and no non-loopback listener is created. The pre-existing conservative
connection envelope (`1,380,352 bytes/configured session`) must fit within 75% of measured
available/cgroup memory; otherwise the run is `NOT_RUN` with the computed reason.

**Idle liveness:** Rovqet's transport closes a session after a 30 s protocol heartbeat
window. A real idle client must therefore keep the session alive with protocol Ping/Pong
control traffic; the harness sends one Ping/Pong round per idle session every 10 s. This
is control-plane liveness, not application publication/subscription traffic, and it is
recorded as `heartbeats_sent`/`heartbeat_failures`. NATS uses its own internal protocol
keepalive. This was added in a pre-measurement amendment after a smoke-only 40 s hold
showed that a completely silent Rovqet client is disconnected at the 30 s server
heartbeat boundary; no canonical run had been taken under the silent-client draft.

## 3. Profiles and execution order

Profile file: `benchmarks/sparse-activity-profiles.json`. Payload bytes are 256. Warm-up
is 600 offers (6 s at 100/s); it is excluded from measured offers and measured resource
windows. Drain is bounded at 2,000 ms after publisher settlement. Idle B/C sessions use a
100 s hold so the hold spans idle setup, the active generator's setup, warm-up, the 60 s
measured window and bounded drain; A uses exactly 60 s.

| Profile | Total sessions | Idle | Publishers | Subscribers | Offers/s | Measured | Offers | Copies | Payload |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A `S-A-idle-10000` | 10,000 | 10,000 | 0 | 0 | 0 | 60 s | 0 | 0 | — |
| B `S-B-95p-5s-9900idle` | 10,000 | 9,900 | 95 | 5 | 100 | 60 s | 6,000 | 30,000 | 256 B |
| C `S-C-495p-5s-9500idle` | 10,000 | 9,500 | 495 | 5 | 100 | 60 s | 6,000 | 30,000 | 256 B |

Seeds are 42, 43 and 44. Each seed is paired across backends. The balanced sequential
order balances temporal drift by alternating which backend runs first:

```text
A: Rovqet 42 -> NATS 42 -> NATS 43 -> Rovqet 43 -> Rovqet 44 -> NATS 44
B: Rovqet 42 -> NATS 42 -> NATS 43 -> Rovqet 43 -> Rovqet 44 -> NATS 44
C: (only if B is valid and headroom allows) same order as B
```

Every run starts a fresh broker, a fresh idle generator process and (for B/C) a fresh
active generator process, and writes to a new directory. Existing evidence is never
overwritten. The active generator is started only after the idle generator has emitted a
`hold_start` event in which the requested idle sessions were established.

## 4. Measured interval

- **A:** the idle generator's `hold_start` event through its `hold_end` event. The span
  must be at least 60 s.
- **B/C measured offer window:** the first measured offer through the last measured
  offer (60 s at 100/s). Warm-up offers and their copies are excluded. This window is
  used for retention, steady broker/generator RSS/CPU/FD and broker socket/`/connz`
  samples. A measured copy that arrives after the last offer during bounded drain is
  still counted as measured work and contributes to latency distributions, but it does
  not extend the steady resource window.
- **B/C completion window:** first measured offer through the last measured ACK/delivery
  for a measured offer, used only for delivery completeness and receipt latency. It is
  not used for steady resource/socket metrics.

The active generator closes publisher connections immediately after its last publication.
To keep that close transition out of the steady socket/resource window, B/C resource and
socket samples stop 250 ms before the last measured offer. Retention samples cover the
full measured offer window, including the end sample. This 250 ms close guard was added
in a pre-measurement amendment; no canonical run had been taken when it was committed.

This interval is used independently for retention samples, broker/generator resource
samples and broker socket/`/connz` samples. Startup, warm-up, publisher settlement and
post-measurement drain are not mixed into the steady metrics.

Both generator processes record one monotonic origin and an epoch-ns origin. The
reconciler maps each event to epoch time as `origin_unix_ns + at_ns`; each resource/socket
record carries its own epoch timestamp. A run whose epoch and monotonic timestamps
disagree is invalid rather than silently re-aligned.

## 5. Evidence required per run

- `run.json`: profile, seed, source SHA, dirty flag, environment, exact commands, binary
  hashes, endpoint, process exit codes and basic status.
- `broker.stderr` / `broker.stdout`: startup, shutdown and Rovqet `BROKER_METRICS`.
- `nats.conf` for NATS: exact run-local config bytes.
- `generator-idle/events.jsonl` and `generator-idle/summary.json`: connection/identity
  events, hold samples, end-of-hold sample and idle-only counts.
- `generator-load/events.jsonl` and `generator-load/summary.json` for B/C: independent
  offer/send/ACK/delivery journal, exact latency distributions and oracle aggregates.
- `resources.jsonl`: 100 ms per-process samples for broker, idle generator and (B/C)
  active generator kept as separate named samples.
- `sockets.jsonl`: 1 s broker-scoped established TCP sockets and NATS `/connz` identity
  samples.
- Source/config/binary SHA-256 values and every command in the campaign manifest.

## 6. Predeclared validity rules

A run is `COMPLETE` only if all of the following hold. Any failure is `INVALID` with the
exact reason; an unsafe host condition is `NOT_RUN`. No failed rule is waived.

1. **Total sessions and identity.** Exactly 10,000 distinct authenticated sessions are
   established across the idle and active generators, with zero connection failures and
   zero unattempted sessions. Rovqet reports the server principal identity for every
   session; NATS reports `auth_required=true`, distinct server-issued `client_id`s, and
   `authorized_user=rovqet`.
2. **Continuous retention.** During the measured interval, every idle retention sample has
   `retained == requested idle sessions`; the sample immediately before and after the
   measured end and the `hold_end` sample are also full. A hold sample gap above 2 s or a
   hold that does not span the measured interval invalidates the run. For a Rovqet hold
   longer than 30 s, at least one protocol heartbeat round must have been sent and
   `heartbeat_failures` must be zero; a silent client that the server disconnects is not
   retained even if a local SDK flag still says open.
3. **Complete measured work (B/C).** Exactly 6,000 measured offers are scheduled, exactly
   6,000 publication outcomes are observed, and exactly 30,000 valid unique
   `(message, subscriber)` copies with the deterministic payload identity and SHA-256
   digest are received (6,000 per subscriber). There are zero client-shed offers,
   rejects, unknown outcomes, missing copies, duplicates, corrupt copies, unexpected
   copies and incomplete outcomes.
4. **Admission/PublishedUnconfirmed distinction.** Rovqet must record 6,000 `ADMITTED`
   outcomes and zero `PublishedUnconfirmed`. NATS Core must record 6,000
   `PublishedUnconfirmed` outcomes and zero `ADMITTED`. The two labels are never
   combined, and no NATS delivery result is called an admission ACK.
5. **Schedule.** Actual measured offer rate is at least 98% of 100/s; the existing
   measured-lateness guard is applied and reported. Client-shed offers are zero. The
   measured offer count is exact.
6. **Independent replay.** Each active-generator journal replays through
   `rovqet-testkit replay` and matches every oracle aggregate exactly. A replay mismatch
   invalidates the run.
7. **Resource timing/accounting.** The measured interval has at least two live samples for
   the broker and each generator, no gap above three 100 ms intervals, numeric RSS/CPU/FD
   values, and monotonic epoch/monotonic timestamps. Missing or malformed accounting is
   `UNAVAILABLE`/`INVALID`, never zero.
8. **Kernel/server scope.** During the measured interval, broker-scoped established TCP
   sockets are at least 10,000 and distinct remote ports equal 10,000. NATS `/connz`
   reports exactly 10,000 connections, 10,000 distinct client IDs and 10,000
   `authorized_user=rovqet` connections.
9. **Host safety.** The conservative connection envelope fits within 75% of available
   memory/cgroup remainder, the FD limit covers 10,000 sessions, and no limit is raised or
   bypassed. The loopback-only, plaintext development profile is preserved.
10. **Journal integrity.** Every JSONL line parses, the journal ends with a newline, no
    error events are present, and event counts agree with the summaries. A truncated or
    missing journal invalidates the run.

Negative fixtures must cover: missing connection/identity evidence; retained count below
requested; missing or malformed resource accounting; truncated event journal; invalid
sampler timing; client-shed/missing copies; wrong digest/duplicate copy; schedule below
98%; and `ADMITTED`/`PublishedUnconfirmed` mislabelling.

## 7. Metrics and acceptance

For every run, per-run values are retained; no percentile or resource value is averaged
across runs.

- broker peak RSS over the run;
- broker RSS mean, minimum and maximum over the measured interval ("steady mean/max");
- broker peak RSS per retained session (`peak / 10,000`), labelled a total-session cost,
  not an incremental slope;
- broker CPU seconds and mean percent over the measured interval, plus peak interval
  CPU; idle-generator and active-generator CPU are reported separately;
- broker FD maximum, broker-scoped socket counts, NATS `/connz` counts;
- retention minimum/end samples, measured work counts, per-subscriber copies, exact
  offer/receipt latency distributions and schedule/shed counts;
- setup and drain wall times, host memory/FD/cgroup facts, and binary/config hashes.

**Primary A/B acceptance:** for each of A and B, all three seed pairs must be `COMPLETE`
with complete retention/work on both backends, and Rovqet broker RSS must be lower than
NATS broker RSS in all three paired seeds. The direction must be consistent. If any pair
is invalid, the profile is `INCOMPARABLE` or `NOT_RUN` with the exact reason and no
advantage is claimed.

**Conditional C:** execute only if all B runs are `COMPLETE`, the source/host safety check
passes, and disk/memory headroom remains. Report C separately; it does not rescue a failed
B primary.

**Historical incremental note:** a separate, clearly labelled calculation may compare the
historical 1,000-session and 10,000-session high-density peaks
(`(peak_10k - peak_1k) / 9,000` bytes per additional session). It uses a different source,
a 5 s idle hold, no sparse activity and a cross-run denominator; it is not part of the
current primary and is not an incremental slope within one run.

## 8. Commands

Implementation, tests and the exact final commands will be recorded in the evidence
manifest/README after execution. The intended shape is:

```sh
cargo build --release --locked -p rovqet-server -p rovqet-testkit
python3 -m unittest benchmarks.test_run_sparse benchmarks.test_sparse_reconcile
python3 benchmarks/run_sparse.py --profiles S-A-idle-10000,S-B-95p-5s-9900idle \
  --repetitions 3 --seed 42 --backend rovqet \
  --output benchmarks/results/sparse-activity-nats-comparison/...
python3 benchmarks/reconcile_sparse.py
```

## 9. Known limits

- One host, one loopback interface, Linux development profile, plaintext static auth.
- NATS Core has no Rovqet admission, partition ownership, durability or consumer
  semantics; only retained-session cost and Q0 delivery completeness are compared.
- RSS is user-space process resident memory. Namespace-wide socket memory and loopback
  bytes are never added to broker RSS or called broker-exclusive.
- The 60 s measured window is bounded; it is not a soak, leak proof or peak-capacity
  claim. No TLS, production security, multi-host or general capacity claim follows.
- Idle-session retention uses protocol heartbeat control traffic (Rovqet 10 s Ping/Pong;
  NATS internal keepalive). It is not application workload and is reported separately.
