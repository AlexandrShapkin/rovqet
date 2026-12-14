# High-density idle-session comparison — predeclared methodology

Status: **PREDECLARED (2026-12-14). No measurement has been taken yet.**
This file is committed before any canonical run so the profiles, validity rules and
acceptance criteria cannot be adjusted after seeing results.

This is an exploratory loopback development comparison of retained, authenticated
idle sessions. It is not a production, TLS/JWT/ACL, multi-host, power-loss, SLO or
PERF/VAL-01 qualification.

## 1. Question

At the same host, same loopback, same number of real idle sessions, same setup/hold
duration and same sampling cadence, what are the peak broker RSS and the actual
authenticated continuously-retained session counts for:

- Rovqet's Q0 broker;
- pinned NATS Core `nats-server` 2.11.10.

Primary point: 10,000 sessions. Secondary points: 1,000 and 4,096 sessions.

No application publication, subscription or consumer traffic is generated in the
measured window. Only connection establishment, an authenticated protocol liveness
check, the hold, and a bounded close are performed.

## 2. Pinned inputs

| Item | Pin |
| --- | --- |
| NATS server | release binary `/tmp/rovqet-nats-server-2.11.10`, exact version `nats-server: v2.11.10`, SHA-256 recorded in `manifest.json` |
| NATS client | `async-nats = "=0.39.0"` from the workspace `Cargo.lock` |
| Rovqet | tracked `HEAD` at execution time, release broker/testkit binaries with SHA-256 in `manifest.json` |
| Rovqet authentication | development protocol AUTH: method `0`, data `dev`; server replies `AuthOk` with `PRINCIPAL_ID=1`; plaintext loopback only |
| NATS authentication | static `authorization { user: "rovqet", password: "development" }`; server reports `auth_required=true`; plaintext loopback only |
| Config | NATS run-local copy of `benchmarks/nats/high-density.conf`; Rovqet CLI `--listen 127.0.0.1:0 --max-connections N`; both listener endpoints discovered from startup output |

Both sides are explicitly authenticated. Neither side changes a system-wide limit,
uses a privileged operation, disables authentication, or exposes a non-loopback
listener.

## 3. Profiles and order

New profile file: `benchmarks/high-density-profiles.json`.

| Profile | Sessions | Hold | Broker max connections |
| --- | ---: | ---: | ---: |
| `H-idle-1000` | 1,000 | 5 s | 1,000 |
| `H-idle-4096` | 4,096 | 5 s | 4,096 |
| `H-idle-10000` | 10,000 | 5 s | 10,000 |

Sampling interval is 100 ms for every run. Per-process CPU/RSS/FD samples are taken at
100 ms; broker-scoped socket scans at 500 ms; NATS `/connz` server-identity samples at
1 s. Repetitions are seeds 42, 43 and 44, independently paired by seed.

Idle NATS sessions use the authenticated `async-nats` CONNECT and the server-issued
`client_id`/`auth_required` fields; the per-connection echo barrier used by load runs is
not sent because no application traffic exists in this profile. Rovqet sessions use the
protocol `AuthOk` with the server-issued `PRINCIPAL_ID`. Setup time therefore measures the
backend's real authentication/connection path, not an artificial uniform barrier.

Execution order is size-major and backend-alternating:

```text
Rovqet 1000 (42,43,44) -> NATS 1000 (42,43,44)
Rovqet 4096 (42,43,44) -> NATS 4096 (42,43,44)
Rovqet 10000 (42,43,44) -> NATS 10000 (42,43,44)
```

Every run starts a fresh broker and generator and writes to a new directory. Existing
evidence is never overwritten.

## 4. Evidence required per run

Each run directory retains:

- `run.json`: profile, seed, status, source SHA, dirty flag, environment, exact broker
  and generator commands, endpoint, monitor endpoint, binary hashes, validity result;
- `broker.stderr`/`broker.stdout`: startup, optional server metrics, shutdown;
- `broker.conf`/`nats.conf`: the exact config bytes;
- `generator/events.jsonl`: independent append-only client events;
- `generator/summary.json`: idle counts, setup/hold/drain durations, auth identities,
  retained samples;
- `resources.jsonl`: per-process CPU/RSS/FD and `/proc/<pid>/io` samples, broker-scoped
  established TCP socket counts, and namespace-scoped loopback/socket counters;
- phase summaries for setup, idle hold and drain;
- source/command/config hashes in `manifest.json`.

## 5. Predeclared validity rules

A run is `COMPLETE` only if all of the following hold; otherwise it is `INVALID` or
`NOT_RUN` with the precise reason retained:

1. **Connections:** requested idle sessions are all attempted; `established` equals
   requested; no connection failure is hidden.
2. **Authentication:** every established session has an authenticated server-issued
   identity. NATS: `auth_required=true`, a distinct server `client_id` per session and
   `authorized_user=rovqet` in the server monitoring `/connz` output. Rovqet: server
   `AuthOk` with `PRINCIPAL_ID=1` for every session.
3. **Retention:** during the hold, at least one liveness sample per second checks every
   session; the minimum retained count equals requested; the end-of-hold retained count
   equals requested; no disconnect/error event is observed. Configured limits and the
   cumulative `connection_attempts` count are never used as retention evidence.
4. **Kernel/FD scope:** broker-scoped established TCP sockets reach at least requested
   (plus the listener) at the end of the hold. FD counts are per-process and include all
   descriptors. Namespace socket memory and loopback bytes are reported as
   namespace-scope observations, never as broker-exclusive use.
5. **Sampler timing:** timestamps are monotonic; the hold phase has at least two live
   process samples for both processes and no gap greater than three sample intervals;
   per-process CPU/RSS is reported separately for setup (broker startup plus connection
   establishment), idle and drain. A short setup or
   drain shorter than two sample intervals is marked `UNAVAILABLE` with the reason
   instead of inventing a value, and does not invalidate the run. An available setup or
   hold phase with non-monotonic/stretched samples is invalid; a missing or invalid hold
   phase always invalidates the run.
6. **Journal integrity:** `events.jsonl` ends with a newline, every line parses, and the
   connection/authentication/liveness event counts agree with the summary. A truncated
   or missing journal invalidates the run. Generator drops/errors must be zero for idle
   profiles.
7. **Resource accounting:** broker and generator samples must each contain numeric RSS,
   CPU seconds and FD counts; socket samples must exist; missing or non-numeric
   accounting invalidates the run.
8. **Host safety:** the existing conservative connection envelope
   (`1,380,352 bytes/session`) must fit within 75% of measured available memory (or the
   cgroup remainder), the process FD limit must cover the requested sessions, and the
   testkit bound must allow the profile. If not, the run is `NOT_RUN` with the computed
   reason; no limit is bypassed.

Negative fixtures must cover missing connection/identity evidence, a retained count
below requested, missing or malformed resource accounting, a truncated event journal,
and invalid sampler timing.

## 6. Metrics and acceptance

Primary (10,000 sessions):

- peak broker RSS (sum of the broker process peak RSS over the run);
- actual authenticated retained session count (minimum across hold samples and end of
  hold);
- all three seeds must be valid on both sides;
- the RSS direction (which side is lower) must be the same in all three paired seeds.

If any of those conditions fails, the primary is reported `INCOMPARABLE` or `NOT_RUN`
with the exact reason, and no direction claim is made.

Secondary (1,000 and 4,096 sessions):

- setup wall time and connections/s;
- idle-hold per-process CPU seconds/percent and RSS;
- drain/close wall time;
- FD and broker-socket scope notes;
- namespace loopback RX/TX and socket memory, explicitly labelled namespace-wide.

No percentile is averaged across runs. No claim is made beyond the measured window.
Raw journals, phase samples, exact config/auth policies, hashes, seeds, checker
results, graphs/tables, checksums and commands are retained.

## 7. Commands

Implementation, tests and the exact final commands are recorded in `manifest.json` and
`README.md` after execution. The intended shape is:

```sh
cargo build --release --locked -p rovqet-server -p rovqet-testkit
python3 -m unittest benchmarks.test_run_q0 benchmarks.test_nats_runner
python3 benchmarks/run_q0.py --profile-file benchmarks/high-density-profiles.json \
  --profiles H-idle-1000 --repetitions 3 --seed 42 --backend rovqet \
  --output benchmarks/results/high-density-nats-comparison/rovqet/H-idle-1000
python3 benchmarks/run_q0.py --profile-file benchmarks/high-density-profiles.json \
  --profiles H-idle-1000 --repetitions 3 --seed 42 --backend nats \
  --nats-server /tmp/rovqet-nats-server-2.11.10 \
  --output benchmarks/results/high-density-nats-comparison/nats/H-idle-1000
# ... same for 4096 and 10000 in the predeclared alternating order
```

## 8. Known limits

- One host, one loopback interface, Linux development profile.
- NATS Core has no Rovqet admission, partition ownership, durability or consumer
  semantics; only retained idle session cost is compared.
- RSS is user-space process resident memory; kernel socket memory is namespace-wide and
  not added to broker RSS.
- The hold is a bounded idle window, not a soak, leak proof or peak-capacity claim.
