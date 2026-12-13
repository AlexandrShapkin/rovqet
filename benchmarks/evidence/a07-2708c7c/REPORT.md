# A-07 Q0 density and controlled-rate evidence — 2708c7c

A-07's remaining gate item was the `10,000` idle actual-TCP smoke. The existing
high-density guard now admits it on the current host, and three independent
repetitions completed. The earlier `NOT_RUN` entries in
[q0-f9221b3](../q0-f9221b3/REPORT.md) and [nats-438fa0c](../nats-438fa0c/REPORT.md)
are historical host state and are retained unchanged; they are superseded only for
this host state.

This is still exploratory loopback plaintext research, not H1/PERF/VAL-01
qualification. No maximum sustainable rate or production density/SLO claim follows.

## Safety admission

The runner's existing rule requires the configured connection envelope
`10000 * 1,380,352 = 13,803,520,000` bytes to fit within 75% of current memory
headroom. The three archived run starts recorded `/proc/meminfo` `MemAvailable`
of `24,638,578,688`, `24,656,654,336` and `24,739,328,000` bytes (no cgroup
memory limit was present). The review's exact minimum check is
`24,638,500,288` bytes, 78,400 bytes below the archived r3 sample (a different
sampling instant); both figures are above the envelope. `75%` headroom is
`18,478,875,216-18,554,496,000` bytes across those figures. The broker received
the explicit `--connection-budget-bytes 13803520000`; the envelope is an
admission guard, not preallocated resident memory. No envelope, cap, listener or
safety rule was changed or bypassed.

## Host and method

- CPU: Intel Core i3-9100F @ 3.60 GHz, 4 logical CPUs; kernel `7.0.0-44-generic`;
  glibc2.43. `/proc/meminfo` total 31,745,008 KiB.
- FD soft/hard limit `[524288, 524288]`; ephemeral ports `32768-60999`;
  somaxconn `4096`. No cgroup CPU/memory limit files were accessible.
- Separate release broker and independent generator processes, each fresh per run;
  seeds 42/43/44. Broker listener `127.0.0.1:0` (loopback only).
- One generator monotonic origin for offers/sends/ACK/receipt; no broker clock is
  subtracted. Exact nanosecond distributions retained; no percentile averaging.
- `100%` CPU is one logical core. CPU means cover sampled setup/hold/drain lifetime;
  peaks are 100 ms interval observations. Kernel socket memory is a
  network-namespace aggregate, not broker-exclusive usage.

Run-time tree: Git `2708c7c8bf5f368324badc9a4fe404e51062848c`, `working_tree_dirty=true`
because untracked `.serena/` agent tooling was present. Tracked Rust source was at
that commit; the release binaries were built with `--locked`.

## Results

No cross-run `D/s` aggregation is used; each rate below carries its explicit
denominator. For the idle rows, load metrics are not applicable. For the
controlled rows, `delivered` is measured SDK application copies and `missing` is
the measured admitted-copy shortfall; broker telemetry includes the additional
warmup 100 messages.

| Run | Profile | Auth/attempted | Failed | Setup conn/s | Delivered (measured) | Missing | DROP_NEWEST (incl. warmup) | E2E p50/p95/p99/p99.9 ms | ACK p99 ms | Broker peak RSS MiB | Broker/gen mean CPU % |
|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|
| r1 | D-idle-10000 | 10000/10000 | 0 | 4015.7 | — | — | — | — | — | 105.94 | 31.7/36.1 |
| r2 | D-idle-10000 | 10000/10000 | 0 | 3868.3 | — | — | — | — | — | 105.81 | 32.7/36.7 |
| r3 | D-idle-10000 | 10000/10000 | 0 | 4093.0 | — | — | — | — | — | 106.30 | 33.4/35.8 |
| r1 | F-controlled-5000 | 11/11 (10p,1s) | 0 | 4267.3 | 3883/5000 | 1117 | 1117 | 12.917/55.536/68.478/70.185 | 1.325 | 7.07 | 35.2/39.4 |
| r2 | F-controlled-5000 | 11/11 | 0 | 4413.5 | 3311/5000 | 1689 | 1689 | 37.798/72.776/76.373/78.310 | 1.420 | 6.79 | 38.4/44.8 |
| r3 | F-controlled-5000 | 11/11 | 0 | 4599.3 | 3887/5000 | 1113 | 1113 | 0.626/73.817/76.167/77.459 | 1.331 | 7.18 | 30.2/35.0 |
| r1 | F-controlled-10000 | 11/11 (10p,1s) | 0 | 4355.0 | 10000/10000 | 0 | 0 | 0.942/1.715/2.009/2.388 | 0.507 | 6.94 | 27.0/28.9 |
| r2 | F-controlled-10000 | 11/11 | 0 | 3703.2 | 9973/10000 | 27 | 27 | 1.383/11.203/12.856/13.916 | 0.640 | 6.93 | 26.5/28.8 |
| r3 | F-controlled-10000 | 11/11 | 0 | 4363.3 | 10000/10000 | 0 | 0 | 0.922/1.694/1.933/2.343 | 0.515 | 6.98 | 26.7/29.3 |

Idle density: peak broker FDs were `10010` in every repetition; peak broker RSS was
`105.81-106.30 MiB`. Kernel TCP socket memory sampled max was
`700,416-1,748,992` bytes (`0.67-1.67 MiB`) as a namespace aggregate. Setup rate was
`3868-4093` authenticated connections/s; the hold was 3 s. No connection attempt
failed.

Controlled offer separation (all runs declared `valid=true`, no generator
saturation reason, no client-queue shedding). The runner's saturation guard uses
`(n-1)/offer_secs`; the archived `throughput.offered_per_sec` is `n/offer_secs`.
The two differ only by the one-message offset, not by workload:

| Requested | Archived offered (n/offer_secs) | Saturation metric ((n-1)/offer_secs) | Rejected | Client shed | Admitted | Delivered | Delivered / offered | Active delivery goodput (delivered/active_secs) | E2E p99 ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 5000/s | 5003.665-5003.912/s | 5002.7-5002.9/s | 0 | 0 | 5000 | 3311-3887 | 66.22-77.74% | 3287.17-3804.63/s | 68.478-76.373 |
| 10000/s | 9990.134-10009.841/s | 9989.1-10008.8/s | 0 | 0 | 10000 | 9973-10000 | 99.73-100.00% | 9895.31-10003.87/s | 1.933-12.856 |

Max offer lateness stayed `1.996-6.519 ms` on the 10k point and `2.113-2.640 ms`
on the 5k point, below the runner's sustained-validity guard. The short offered
windows were approximately 1.0 s. `active_measured_secs` was `1.0072-1.0218 s`
for the 5k point and `0.9996-1.0079 s` for the 10k point; the longer
observation/drain-window `physical_deliveries_per_sec` (3 s denominator) is
`1103.44-1294.77/s` and `3323.03-3332.30/s` respectively and is not a sustained
rate.

The two controlled points are **not monotonic**: the 5,000/s schedule admitted all
offers but shed 1,113-1,689 with the configured DROP_NEWEST boundary, while the
10,000/s schedule delivered 9,973-10,000. All 5k and 10k missing copies were
broker DROP_NEWEST, not broker rejects, client shedding, duplicates, corruption or
unknown outcomes. This is an observed short-window interaction between the offered
schedule and the bounded fan-out queue; it is not a capacity curve, and no rate
above or between the measured points is inferred. The broker was not changed to
improve it.

Generator-side validity held at both points: the saturation metric was
`99.9-100.1%` of requested, max lateness stayed below the runner guard, and no
client queue shed. The delivered fractions are nevertheless non-monotonic and
each point is only three ~1 s trials, so **no sustainable region, maximum rate or
capacity boundary is claimed**. Per exact window: at `10,000/s` the broker
admitted all `10,000` and delivered `9,973-10,000` (`99.73-100.00%`); at
`5,000/s` it admitted all `5,000` but delivered `3,311-3,887`
(`66.22-77.74%`), with the entire shortfall counted as DROP_NEWEST.

## Verification and provenance

- `cargo fmt --all -- --check`: exit 0.
- `cargo test --workspace --locked`: exit 0; 417 passed, 0 failed, 0 ignored across
  57 test binaries.
- `python3 -m unittest discover -s benchmarks -p 'test_*.py'`: 22 tests, OK.
- Independent replay of all nine generator event logs:
  `PASS: independent JSONL replay matches every oracle aggregate` (9/9, exit 0).
- No duplicates, corruption, ordering violations or unknown outcomes in any run;
  all generator summaries declared `valid=true`; broker and generator exited 0.
- `source-index.json` hashes every raw file. The full raw run directories are also
  retained under the ignored `benchmarks/results/a07-2708c7c/`; the representative
  idle event trace and all 45 exact latency distributions are committed here.
- Every prior invalid/NOT_RUN record (including the old 10k safety skips and the
  invalid generator-limited overload traces) remains in its original evidence.

Reproduce:

```sh
export PATH="$HOME/.cargo/bin:$PATH"
CARGO_HOME=/tmp/rovqet-cargo cargo build --release --locked -p rovqet-server -p rovqet-testkit
python3 benchmarks/run_q0.py --profiles D-idle-10000 --repetitions 3 --seed 42 \
  --output /tmp/a07-idle-10000 --timeout 300
python3 benchmarks/run_q0.py --profiles F-controlled-5000,F-controlled-10000 \
  --repetitions 3 --seed 42 --output /tmp/a07-controlled --timeout 300
target/release/rovqet-testkit replay --run <each generator directory>
python3 benchmarks/export_q0.py --source <merged results dir> \
  --output <new evidence dir> --representative D-idle-10000-r1
```

## Limitations

- Maximum sustainable broker rate and production PERF/H1/VAL-01 targets remain
  unfinished and unclaimed; the controlled points are one-second exploratory
  windows, not a soak or a capacity envelope.
- Exclusive broker kernel socket memory, ingress and cgroup quotas are UNAVAILABLE;
  loopback and socket counters are namespace aggregates.
- The 10k measurement proves the configured idle session count and observed RSS/FDs
  on this host state only. The 13.8 GB envelope is a conservative guard, not
  allocated memory, and it is not evidence that all queued/frame worst cases fit.
- The two controlled points used one subscriber (`F-controlled-*`), so physical
  fan-out is one copy per admitted message; the earlier committed 1:1000 and N:N
  evidence remains in `q0-f9221b3`.
- CPU includes setup/drain and is not a steady-state claim.
