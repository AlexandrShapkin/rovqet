# ADR-001 — Transport (M0.1d, provisional record)

**Status:** PROVISIONAL / EXPLORATORY — M0.1d isolated single-host rig; not a
production default change and not a claim of H1, PERF/VAL-01 or TEST-016 acceptance.
**Date:** 2027-01-02. **Owner:** M0.1d transport spike.

## Candidates and pinned inputs

- **Candidate A (selected provisionally as baseline):** bounded native TCP with TLS 1.3
  (`rustls =0.23.46`, `tokio-rustls =0.26.6`, ring provider, TLS 1.3 only, ALPN
  `rovqet-m0d/1`, server certificate validation enforced, no 0-RTT).
- **Candidate B (tested alternative, retained as experimental adapter):** QUIC
  `quinn =0.11.12` (`quinn-proto 0.11.19`, TLS 1.3 via rustls/ring), identical bounded
  frame codec and real fan-out relay; separately delimited unreliable QUIC DATAGRAM mode.
- **Isolation:** spike only in `crates/testkit` (`m0d-transport`, `m0d.rs`); no production
  listener, wire frame registry, or broker behavior was changed.
- **Frozen campaign inputs:** `benchmarks/m0d-passport.json` (state
  `FROZEN_BEFORE_COMPARATIVE_MEASUREMENTS`, frozen `2027-01-02T07:25:32Z`),
  `benchmarks/m0d-profiles.json` SHA-256
  `990eeed0d9b0b5040420dd60c2e47ba23130dc7b9688b54cc8343f89fbc1d19f`, test binary
  SHA-256 `15288fe8da823c836b9e5013dad216a32d800f2fd81738782f0cf555fb7439ec`,
  independent oracle SHA-256 `cd35effd3f19bc5b5b0bef3dc9e3861d90acce1578436b115deaa7499ec2d6e4`.
  Test PKI is an EC P-256 test CA/server certificate with SAN `DNS:localhost`; only
  public certificate/CA and public-key hashes are committed; private keys stayed outside
  the repository. TLS/QUIC test certificates are not production identity/mTLS/JWT/ACL.
- **Frozen method:** `docs/architecture/17-m0-evaluation-methodology.md` (PCI/P0 rule and
  ADR-001 decision rule) and the M0.1c send-boundary clarification
  `docs/architecture/14-m0.1c-send-boundary-clarification.md`. No historical M0.1c
  campaign/raw/checksum/passport or frozen methodology file was modified.

## Profiles, order and validity

The passport predeclares 126 runs in frozen order: 5 paired blocks for every comparative
profile (seeds 42–46, transport order alternated by `(profile_index + block) % 2`), one
boundary run (`quic-stream-limit`), separate QUIC-only mobility and datagram series.
Profiles cover: `idle` (1,000 authenticated sessions), `sparse-90` (90% idle, 200
sessions), `fanout` (1:50 real broker fan-out), `concurrent` (20 concurrent publishers ×
20 recipients), `loss-0/0.1/1/3` (netem on isolated namespace loopback), `ipv6` (`::1`),
`wan-rtt-bw` (10 ms delay ±2 ms jitter, 20 mbit/s), `reconnect` (50 clients × 3
handshake-confirmed reconnects), `mobility` (QUIC client UDP rebind), `datagram-0` and
`datagram-loss-1` (unreliable QUIC DATAGRAM separate series), and `quic-stream-limit`
(configured max 1 bidirectional stream; second stream blocked). Every run used a fresh
unprivileged `unshare -Urn` user+network namespace and fresh server/receiver/generator
processes; impairment touched only that namespace's loopback qdisc. No shared host, VPN,
physical or live network was changed.

Journals distinguish `scheduled` (t0), `attempted` (t1), `send_invocation` (t2_invoke),
observable logical `send_completion` (t2_complete with completed/failed/unknown),
publication/admission `outcome` (admitted/rejected or explicit unknown with no `ta`), and
complete payload `received` (only after full length and deterministic M0.1b digest/
identity validation). E2E is signed from `t2_complete` to complete receipt adjusted by
before/after clock sync; signed negative observations are retained with clock-error
classification (4 negative observations across 126 runs: 3 within clock error, 1 beyond
clock error as an explicit signed observation; 0 causal invocation violations).
Unreliable DATAGRAM uses separate `datagram_received` events and explicit UNKNOWN
publication outcomes.

All 126 planned runs were attempted; **126/126 valid PASS**, verified independently from
raw journals by `benchmarks/m0d_oracle.py` (manifest/checksums recomputed) and boundary
regression tests (Rust codec/stage tests + 15 Python oracle boundary tests). No run was
replaced, selected or pooled with M0.1c evidence.

## Measured effects and uncertainty (per-run nearest-rank; no percentile averaging)

Raw blocks and all 2,213 artifact hashes are under
`benchmarks/evidence/m0.1d-transport/` (see
[`REPORT.md`](../../benchmarks/evidence/m0.1d-transport/REPORT.md),
`summary.json`, `verdicts.json`, `graphs/`, and `runs/`). Representative per-profile block
medians/values (all 5 blocks valid; full per-block values in `summary.json`):

| Profile | TCP/TLS 1.3 | QUIC reliable stream | Observation |
|---|---|---|---|
| `idle` (1,000 sessions) | handshake p99 ~68–81 ms; ~1.86 CPU-s/1k sessions; ~120 KB process RSS/session | handshake p99 ~1.01 s; ~4.39 CPU-s/1k; ~291 KB process RSS/session | QUIC ≈2.4× CPU and ≈2.4× process memory per session; idle CPU after setup ≤30 vs 50 ns/session server (coarse 10 ms ticks) |
| `sparse-90` | E2E p99 417–666 µs; ~1.95 CPU-s/1k; ~689 KB RSS/session | E2E p99 823–1,150 µs; ~4.60 CPU-s/1k; ~906 KB RSS/session | QUIC higher CPU/RSS and higher loopback tail |
| `fanout` (1:50) | E2E p99 1.04–1.13 ms; ~6.86 CPU-s/1k; ~2.60 MB RSS/session | E2E p99 1.41–1.70 ms; ~13.5 CPU-s/1k; ~2.88 MB RSS/session | QUIC ~2× CPU; higher loopback p99 |
| `concurrent` (20×20) | E2E p99 0.58–0.74 ms; ~9.5 CPU-s/1k; ~3.31 MB RSS/session | E2E p99 0.97–1.07 ms; ~17.8 CPU-s/1k; ~3.57 MB RSS/session | QUIC ~1.9× CPU; higher loopback p99 |
| `loss-0` (netem 0%) | E2E p99 0.43–0.47 ms | E2E p99 0.78–0.83 ms | qdisc-matched baseline |
| `loss-0.1` | p99 0.52 ms–103.6 ms (one TCP RTO outlier block) | p99 0.73–1.55 ms | loss tail highly sensitive to RTO |
| `loss-1` | p99 188–253 ms; p99.9 208–413 ms | p99 20–31 ms; p99.9 21–34 ms | QUIC ~8–10× lower loss tail |
| `loss-3` | p99 357–428 ms; p99.9 408–579 ms | p99 32–61 ms; p99.9 40–94 ms | QUIC ~7–10× lower loss tail |
| `ipv6` | p99 0.41–0.50 ms | p99 0.82–1.07 ms | similar loopback relation |
| `wan-rtt-bw` (10 ms ±2 ms, 20 mbit/s) | p99 44.3–44.9 ms; p99.9 46.2–47.5 ms | p99 23.4–24.9 ms; p99.9 23.8–25.1 ms | QUIC lower tail on emulated RTT/bandwidth |
| `reconnect` (50×3) | handshake p99 8.7–11.0 ms; ~1.6 CPU-s/1k | handshake p99 24.7–35.9 ms; ~3.6 CPU-s/1k | QUIC slower reconnect handshakes/resource |
| `mobility` (QUIC only) | TCP/TLS connection migration **UNSUPPORTED** (tuple change requires reconnect) | 5/5 blocks: 1 rebind, 1 server path migration, delivery complete | capability observation, not paired performance |
| `datagram-0` (separate) | N/A | 5/5 blocks observed coverage 1.0; explicit UNKNOWN publication outcome | unreliable; never counted as reliable delivery |
| `datagram-loss-1` (separate) | N/A | 5/5 blocks observed coverage 0.958–0.996 | missing unobserved datagrams; no corruption/duplication |
| `quic-stream-limit` | N/A | 1/1 PASS: second bidi stream blocked until timeout at configured limit 1 | bounded stream config enforced |

Frozen priority weights (`concurrent` 0.25, `fanout` 0.20, `sparse-90` 0.20, `loss-3`
0.15, `wan-rtt-bw` 0.10, `ipv6` 0.10) give weighted relative p99 deltas (QUIC − TCP) of
+0.428, +0.303, +0.355, +0.223, +0.287 across blocks 0–4 (positive = QUIC worse), driven by
higher loopback CPU/tail overhead on the weighted majority; loss-3 and WAN blocks favor
QUIC. QUIC did not have a consistent p99 advantage on all priority blocks, and CPU/RSS
regressed consistently (`quic_better_all_priority_blocks=false`,
`resource_regressed=true`). Uncertainty: single-host loopback, one 8-core host, 5 blocks,
separate netns per run, no physical NIC/H1/multi-host; v1 kernel socket memory used
host-global `/proc/net/sockstat` counters (ambiguous per connection) and was corrected by
the supplemental campaigns below; live NAT/mobile-radio handover not testable here.

## Decision and operational outcome

**Chosen under the frozen ADR-001 rule: retain simpler TCP/TLS 1.3 as the provisional
production default candidate; keep QUIC reliable streams as a tested experimental
adapter; keep QUIC DATAGRAM separate and Q0-only.** The measured QUIC advantages under
loss/WAN were not consistent on the preregistered weighted priority set and came with
consistent CPU/process-memory regressions, so the predefined simplicity preference for
inconclusive/mixed evidence applies. This is a provisional research recommendation, not
a production default switch and not a final rejection of QUIC: a future H1/lossy-WAN
campaign can revisit the choice with fresh preregistered profiles. No production listener
was enabled for QUIC.

## Supplemental live kernel-socket attribution (versions 2 and 3; v1 unchanged)

Campaign version 1 (`benchmarks/m0d-passport.json`, evidence
`benchmarks/evidence/m0.1d-transport/`) remains the canonical 126/126 PASS decision
evidence. Its `/proc/net/sockstat` TCP/UDP `mem` counters are host-global and were
captured after process teardown, so per-connection kernel attribution was ambiguous.

Preregistered supplemental campaigns version 2 (`benchmarks/m0d-passport-v2.json`,
`benchmarks/evidence/m0.1d-transport-v2/`) and version 3 (`benchmarks/m0d-passport-v3.json`,
`benchmarks/evidence/m0.1d-transport-v3/`) use the identical binary, profiles, 126-run
plan, frozen methodology, thresholds and decision rule. They add unprivileged in-namespace
`ss` socket-diagnostic snapshots while receiver/server sessions are live, independently
reconciled by `m0d_oracle.py` per role and live session. Allocated kernel socket memory is
`skmem r+w+f+o+bl`; configured buffer limits (`rb+tb`) are reported separately; kernel
`struct sock` overhead not exposed by diagnostics is excluded. QUIC server uses one shared
UDP endpoint, so its per-session value is aggregate shared-endpoint memory divided by live
sessions, not isolated per-connection allocation. Reconnect and stream-limit boundary
modes have no live session checkpoint and record `NOT_APPLICABLE`.

Both supplemental attempts preserved every planned run: each sealed and oracle-verified
126-run set had 125 PASS and one preserved generator-lateness FAIL (v2 concurrent QUIC
block 2, message 128; v3 concurrent QUIC block 0, message 77) under unrelated host load;
no run was replaced, selected or pooled into v1. Kernel snapshots were `MEASURED` for all
115 idle/workload/mobility runs in each attempt (remaining 11 reconnect/boundary runs
`NOT_APPLICABLE`) and were consistent across blocks and attempts: TCP server allocated
`0 B/session` at the live checkpoint with per-socket configured buffer limit
`2,757,632 B/session` in v3 and all but two v2 runs (`2,770,740.2 B/session`, raw
retained); QUIC shared server endpoint allocated `4,096 B` total per run (`4.096`
idle/1,000 sessions up to `819.2 B/session` at 5 sessions) with configured limit
`425,984 B` total per run (`425.984` at 1,000 sessions up to `85,196.8 B/session`).
This resolves the safe-rig per-connection kernel-attribution ambiguity; v1 remains the
canonical comparative decision evidence because its run set is complete.

## Limitations and explicit NOT_RUN / UNSUPPORTED

- **NAT device traversal — NOT_RUN:** isolated unprivileged netns loopback has no NAT or
  firewall device; shared host/VPN/live infrastructure changes prohibited. Local QUIC
  endpoint rebind (mobility) is not claimed as NAT traversal proof.
- **Mobile radio handover — NOT_RUN:** no cellular/mobile interface in the isolated rig.
- **Kernel socket memory scope — LIMITED:** safe-profile attribution is resolved by live
  per-role socket diagnostics as above, but excludes unexposed `struct sock` overhead,
  reports QUIC's shared server UDP endpoint as aggregate per session, and has no live
  checkpoint for reconnect/boundary modes; it is not an H1 kernel-buffer measurement.
- **TCP/TLS connection migration — UNSUPPORTED:** TCP 4-tuple does not migrate; reconnect
  profile measures re-establishment instead.
- **Production JWT/ACL/mTLS identity — NOT_RUN:** prototype test-CA server-auth TLS 1.3
  only; no cryptanalysis/weakened security; 0-RTT writes prohibited and disabled.
- **H1 separate-generator/multi-host, physical NIC headroom — NOT_RUN/UNKNOWN:** single-host
  isolated rig only; generator/sideband overhead attribution limited.
- **Capacity model held-out V1–V5 — NOT_RUN:** preserved untouched; M0.1d does not fit or
  validate held-out points.
- **Q1/Q2 durability/ACK, scheduler/storage/placement ADRs, H1, migration — untouched.**

## Reproduce and verify

```sh
cargo build --release -p rovqet-testkit --bin m0d-transport --locked
python3 benchmarks/run_m0d_transport.py \
  --evidence-dir benchmarks/evidence/m0.1d-transport \
  --profiles benchmarks/m0d-profiles.json \
  --passport benchmarks/m0d-passport.json \
  --pki-dir /tmp/opencode/m0d-pki \
  --binary target/release/m0d-transport
python3 benchmarks/m0d_oracle.py verify --evidence-dir benchmarks/evidence/m0.1d-transport
python3 benchmarks/m0d_oracle.py verify --evidence-dir benchmarks/evidence/m0.1d-transport-v2
python3 benchmarks/m0d_oracle.py verify --evidence-dir benchmarks/evidence/m0.1d-transport-v3
python3 -m unittest benchmarks.test_m0d_transport -v
cargo test -p rovqet-testkit --lib m0d --locked
```

Raw per-run commands, `tc` qdisc commands/stats, journals, resource samples, network
counters, verdicts, summary, semantic delta, NOT_RUN table and SVG graphs are sealed by
`benchmarks/evidence/m0.1d-transport/manifest.json` and `checksums.sha256`; supplemental
v2/v3 evidence is sealed by their own manifests and checksums.
