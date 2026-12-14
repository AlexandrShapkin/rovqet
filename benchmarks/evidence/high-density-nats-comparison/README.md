# High-density authenticated idle-session comparison — results

Status: **MEASURED (2026-12-14), all 18 runs COMPLETE, primary 10k comparison valid.**
Methodology was committed before measurement in [`METHODOLOGY.md`](METHODOLOGY.md).
Measured tracked source: `05898a76f67564437103f0244acf5abd9e6a2040`.
The tracked tree was clean at that SHA; `working_tree_dirty` is true only because the
pre-existing untracked `.serena/` and rev3 evidence were intentionally preserved and are
not part of this campaign.

This is an exploratory loopback development comparison of retained authenticated idle
sessions. It is not a production, TLS/JWT/ACL, multi-host, power-loss, SLO or PERF/VAL-01
qualification. No application publication or subscription traffic was generated in the
measured window.

## Pinned inputs and authentication

| Item | Observed pin |
| --- | --- |
| NATS server | `/tmp/rovqet-nats-server-2.11.10`, version `nats-server: v2.11.10`, SHA-256 `60138396dbd173a2f1661132ea6aa3c06aaa937f332eb55a32e6e35107ee26d3` |
| NATS client | `async-nats = "=0.39.0"` from `Cargo.lock` |
| Rovqet broker | release `target/release/rovqet`, SHA-256 `09eac64e2199c841c4c7ba411bdd8b63f9bf7d17a7ddb6410ee7ae724da80d24` |
| Rovqet testkit | release `target/release/rovqet-testkit`, SHA-256 `3ee1980e3d6a535ab31f1db658dce6a9e549639c1cd02a42f6a1b9b5cc7a5658` |
| Config | `benchmarks/nats/high-density.conf`, SHA-256 in [`manifest.json`](manifest.json), copied run-locally |
| Profiles | `benchmarks/high-density-profiles.json`, SHA-256 in [`manifest.json`](manifest.json) |

Both sides were explicitly authenticated over plaintext loopback:

- **NATS:** static `authorization { user: "rovqet", password: "development" }`; the
  server reported `auth_required=true`; `/connz` reported `authorized_user=rovqet` for
  all 10,000 sessions with distinct server-issued `client_id`s.
- **Rovqet:** development protocol AUTH method `0` with data `dev`; the server replied
  `AuthOk` with `PRINCIPAL_ID=1` for every session.

No authentication was disabled, no system-wide limit was changed, and no privileged
operation was used.

## Method executed

Three independent seeds (42/43/44), size-major and backend-alternating, fresh broker and
generator per run, 5 s idle hold, 100 ms process sampling, 500 ms broker-scoped socket
sampling, 1 s NATS `/connz` sampling:

```text
Rovqet 1000 -> NATS 1000 -> Rovqet 4096 -> NATS 4096 -> Rovqet 10000 -> NATS 10000
```

Exact commands are in [`manifest.json`](manifest.json) and repeated in
[`COMMANDS.md`](COMMANDS.md). Every run was `COMPLETE`; there is no `INVALID` or
`NOT_RUN` entry to preserve.

Validation required, per run:

- all requested sessions established and authenticated;
- server-issued identity evidence (NATS distinct `client_id`, Rovqet server principal);
- every 500 ms hold sample retained the full count and the end-of-hold count was full;
- broker-scoped ESTABLISHED TCP sockets (PID fds intersected with `/proc/<pid>/net/tcp`)
  equal to the requested count;
- NATS `/connz` connection and distinct-client counts equal to the requested count;
- valid 100 ms sampler timing for the hold phase;
- a complete, parseable event journal with no generator error events.

The checker result is [`checker.json`](checker.json); the individual-observation table is
[`table.md`](table.md); all raw bytes are in [`raw.tar.xz`](raw.tar.xz) with
[`source-index.json`](source-index.json).

## Primary result: 10,000 sessions

All three paired seeds are valid and the direction is the same in all three: **Rovqet
used materially lower peak broker RSS while both sides retained all 10,000 authenticated
sessions**.

| Seed | Rovqet peak RSS | NATS peak RSS | Rovqet retained | NATS retained | Rovqet FD max | NATS FD max |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 42 | 106.6 MiB | 455.8 MiB | 10,000 | 10,000 | 10,010 | 10,008 |
| 43 | 106.6 MiB | 470.0 MiB | 10,000 | 10,000 | 10,010 | 10,008 |
| 44 | 105.8 MiB | 399.5 MiB | 10,000 | 10,000 | 10,010 | 10,008 |

The peak RSS is the broker process only. Kernel socket memory is namespace-wide and is
not added to broker RSS. The observed difference is a retained-idle-session cost
observation on this host and profile, not a capacity or production claim.

## Secondary observations

| Size | Seed | Rovqet peak RSS | NATS peak RSS | Rovqet setup / drain | NATS setup / drain | Rovqet idle CPU | NATS idle CPU |
| ---: | ---: | ---: | ---: | --- | --- | ---: | ---: |
| 1,000 | 42 | 15.9 MiB | 72.9 MiB | 1.00 s / 0.02 s | 2.48 s / 2.85 s | 0.2% | 9.9% |
| 1,000 | 43 | 16.0 MiB | 73.5 MiB | 0.55 s / 0.02 s | 2.51 s / 2.82 s | 0.0% | 9.3% |
| 1,000 | 44 | 16.2 MiB | 76.0 MiB | 0.53 s / 0.02 s | 2.39 s / 2.79 s | 0.0% | 9.8% |
| 4,096 | 42 | 46.3 MiB | 209.4 MiB | 0.73 s / 0.07 s | 9.49 s / 11.22 s | 0.2% | 9.5% |
| 4,096 | 43 | 46.3 MiB | 231.0 MiB | 0.68 s / 0.07 s | 8.40 s / 11.27 s | 0.0% | 10.5% |
| 4,096 | 44 | 47.3 MiB | 203.9 MiB | 0.66 s / 0.07 s | 8.96 s / 11.02 s | 0.0% | 10.9% |
| 10,000 | 42 | 106.6 MiB | 455.8 MiB | 1.62 s / 0.20 s | 19.21 s / 26.06 s | 0.0% | 13.6% |
| 10,000 | 43 | 106.6 MiB | 470.0 MiB | 1.62 s / 0.21 s | 18.29 s / 25.77 s | 0.0% | 12.6% |
| 10,000 | 44 | 105.8 MiB | 399.5 MiB | 1.67 s / 0.19 s | 16.64 s / 26.63 s | 0.0% | 11.5% |

Idle CPU is broker CPU during the 5 s hold; 100% means one logical core. Rovqet's idle
CPU is at or below the 10 ms tick resolution in these runs (reported as measured 0.0%,
not estimated). Setup is broker startup plus connection establishment; NATS setup
includes the official client's connection tasks and close protocol, which are materially
slower than Rovqet's development handshake.

Namespace-scoped loopback counters at 10,000 sessions were 8.8–8.9 MB RX/TX for Rovqet
and 119.7–131.9 MB for NATS. These are `/proc/net/dev` namespace observations that may
contain unrelated traffic; they are not broker-exclusive measurements. The broker
process reported zero disk read/write bytes in the idle window.

## Host safety

- Total memory recorded at the first run: 30.3 GiB; available: 19.54 GiB; load average
  0.20/0.20/0.45 (1/5/15 min).
- The conservative 10,000-session envelope is 13,803,520,000 bytes
  (1,380,352 bytes/session). It remained below 75% of available memory
  (14.66 GiB), so the predeclared safety rule authorized the 10k runs.
- FD soft/hard limit: 524,288; `fs.file-max`: 9,223,372,036,854,775,807; ephemeral port
  range: 32768–60999; `somaxconn`: 4096.
- The broker process actually reached about 106 MiB RSS at 10,000 sessions and
  10,010 FDs. No limit was raised or bypassed, and no process was left running.

Exact values are in [`manifest.json`](manifest.json).

## What this does not claim

- No production, TLS/JWT/ACL, multi-host or independent-failure-domain claim.
- One host, one loopback interface, Linux development profile.
- No soak, leak, sustained-load, peak-capacity or worst-case memory promise; the hold is
  a bounded 5 s idle window.
- NATS Core has no Rovqet admission, partition ownership, durability or consumer
  semantics; only retained idle session cost is compared.
- RSS is user-space process resident memory; kernel socket memory is not broker-exclusive
  and is not added to RSS.
- The NATS `/connz` and Rovqet socket counts are current counts at sampled instants, not a
  proof of every nanosecond of the hold; the client-side liveness sampler checks every
  500 ms and found no disconnect.

## Evidence inventory

| File | Content |
| --- | --- |
| [`METHODOLOGY.md`](METHODOLOGY.md) | Predeclared profiles, validity rules, commands and acceptance |
| [`manifest.json`](manifest.json) | Source, host, pins, auth policies, exact commands, run statuses |
| [`summary.json`](summary.json) | Per-run observations, paired seeds, primary acceptance |
| [`checker.json`](checker.json) | Per-run checker booleans and negative-fixture references |
| [`table.md`](table.md) | Full individual-observation table |
| [`graphs/`](graphs/) | Observation-derived SVG charts (individual seeds) |
| [`raw.tar.xz`](raw.tar.xz) | Complete raw run directories |
| [`source-index.json`](source-index.json) | Byte size and SHA-256 for every raw file |
| [`COMMANDS.md`](COMMANDS.md) | Reproduction and verification commands |
| [`SHA256SUMS`](SHA256SUMS) | Checksums for this evidence bundle |
