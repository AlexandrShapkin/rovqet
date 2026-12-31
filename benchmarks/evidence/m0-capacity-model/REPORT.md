# M0.1a preliminary capacity model and worked forecast — v1.0.0

Status: **M0.1a preliminary predictive model published (2026-12-31).** No new
qualification experiment, H1 run, broker behavior change or ADR winner is
claimed. This report uses existing committed A-07, D-01, D-02 and post-MVP
evidence only. Historical evidence is unchanged.

- Model specification: [`benchmarks/capacity-model-v1.json`](../../capacity-model-v1.json)
- Calculator: [`benchmarks/capacity_model.py`](../../capacity_model.py)
- Focused tests: [`benchmarks/test_capacity_model.py`](../../test_capacity_model.py)
- Frozen ADR-001…005 methodology and baseline/comparison criteria:
  [`docs/architecture/17-m0-evaluation-methodology.md`](../../../docs/architecture/17-m0-evaluation-methodology.md)

Reproduce the worked forecast and focused checks offline:

```sh
python3 benchmarks/capacity_model.py --scenario-id worked_example
python3 -m unittest benchmarks.test_capacity_model -v
python3 -m unittest discover -s benchmarks -p 'test_*.py'
python3 scripts/check_docs.py
python3 scripts/check_requirements_matrix.py
```

## 1. Model scope and evidence classes

`capacity-model-v1.0.0` links connections, publishers/subscribers, fan-out,
payload size and durable rates to process+kernel RAM, CPU, NIC ingress/egress,
disk bytes/IOPS/fsync service, durable backlog, Q0/Q1 queues, reserves and
overload/admission bounds. Every coefficient is one of:

- **measured** — nominal plus observed range derived from a committed report;
- **assumed** — explicit nonzero planning value, not an established physical
  constant, carrying source/notes and always surfaced as assumed;
- **unknown** — no broker-exclusive evidence exists; value is `null`, never
  zero;
- **predicted** — calculated output of the model, not an observation.

A scenario that needs an unknown coefficient without declaring a positive
assumption fails closed with `UNDECIDABLE_UNKNOWN_INPUT` and explicit
`missing_inputs`; the affected aggregate is `null`. A scenario cannot override
a measured or assumed coefficient; recalibration requires a new model version.

### Measured coefficients used

| Coefficient | Nominal | Observed range | Source / caveat |
|---|---:|---:|---|
| `base_process_rss_bytes` | 6,323,302 B | 6,131,839–6,583,892 B | Linear intercept from high-density 1k/10k peak RSS pairs; later sparse commit baseline drift is a validation residual. |
| `connection_user_rss_bytes` | 10,517 B/conn | 10,434.5–10,561.5 B/conn | High-density 1k→10k incremental peak RSS; process RSS only, not kernel socket memory. A-07 10k is consistent. |
| `idle_cpu_cores_per_connection` | 2.82e-6 cores/conn | 2.79e-6–2.85e-6 | Sparse S-A 60 s idle 10k CPU 2.79–2.85% of one logical core including 10 s Ping/Pong heartbeat. |
| `base_process_fds` | 10 FDs | 10 | A-07 idle sweep peaked at sessions+10 FDs. |
| `q1_wal_sync_p50_ms` | 4.624 ms | 3.268–5.451 ms | Post-MVP E2/E4 direct `Wal::sync` path (50 barriers, 256 B, three seeds, preload 0/64/512). Whole-log sync plus manifest/dir sync. |
| `q1_wal_sync_p99_ms` | 12.310 ms | 4.295–84.100 ms | Same E2/E4; nominal is non-outlier maximum; 84.100 ms outlier is retained. |
| `q2_state_persist_p50_ms` | 15.0 ms | 14.41–15.76 ms | Post-MVP §9.3 preload-0 baseline; rises to 19.61–22.45 ms at ~410 entries and 29.34–30.20 ms at ~890. |
| `q2_state_persist_p99_ms` | 28.0 ms | 27.45–30.28 ms | Same; rises to 42.37–49.88 ms at ~410 entries and 74.58–76.67 ms at ~890. Lower bound for large history. |
| `q2_log_append_p50_ms` | 1.5 ms | ~1.5 ms | Post-MVP §5 Raft log append p50; wide p99 3.75–123.5 ms recorded but not used for queue extrapolation. |
| `q2_state_bytes_per_history_entry` | 1,684 B/entry/voter | 1,683.72–1,683.89 | Linear slope of measured state.json 420.6–421.1 KB at 250, 690.0–690.3 KB at 410, 1,498,310 B at 890 entries (256 B payload). |

### Assumed planning coefficients (not physical constants)

| Coefficient | Planning value | Reason it is only assumed |
|---|---:|---|
| `q0_cpu_cores_per_delivered_copy` | 0.0002 core·s/copy | Derived from steady sparse B/C minus A or P6 active observation; confounded by host/sampling and conservative versus short high-fan-out runs. Observed range 0.0001799–0.0002219 retained. |
| `subscription_state_bytes_per_subscription` | 256 B/sub | No broker-exclusive subscription-index memory measurement. |
| `wire_overhead_bytes_per_message` | 128 B/msg | No isolated Rovqet wire-byte measurement; includes framing/TCP/IP planning allowance; TLS overhead not included. |
| `allocator_page_cache_margin_fraction` | 0.15 | Planning margin for allocator retention/page cache; not measured. |
| `operating_reserve_fraction` | 0.10 | Planning admission headroom; not a normative constant. |
| `durable_headroom_fraction` | 0.20 | Planning disk snapshot/compaction/backlog headroom. |
| `q2_state_writes_per_commit` | 1 | Observed serial profile persists full state per apply; batching/coalescing not proven. |
| `q1_manifest_bytes_per_sync` | 512 B/sync | Planning manifest rewrite allowance; E4 write_bytes delta (~434 KB/50 barriers) lacks attributable per-sync meaning. |
| `q2_wal_record_overhead_bytes` | 128 B/record | Planning Q2 Raft-entry framing allowance. |
| `disk_ops_per_q1_sync` / `disk_ops_per_q2_commit` | 5 / 6 ops | Planning operation counts from WAL/Q2 code paths; not measured host IOPS. |

### Unknown coefficients requiring explicit scenario assumptions

| Coefficient | Status | Why unknown |
|---|---|---|
| `kernel_socket_bytes_per_connection` | **UNKNOWN** | Existing `/proc/net/sockstat` figures are namespace aggregates (e.g. ~0.67–1.67 MiB total at 10k in A-07), not broker-exclusive per-connection kernel memory. |
| `tls_state_bytes_per_connection` | **UNKNOWN** | No TLS/mTLS session memory evidence; existing runs are plaintext loopback. Required only when `tls_enabled=true`. |
| `tls_cpu_cores_per_connection` | **UNKNOWN** | No TLS crypto/connection CPU evidence. |
| `q1_cpu_cores_per_commit` | **UNKNOWN** | Existing D-series reports latency/memory, not an isolated steady broker CPU coefficient. |
| `q2_cpu_cores_per_commit` | **UNKNOWN** | Same for Q2 proposal/apply CPU. |

The worked example and frozen validation points declare illustrative positive
assumptions (`kernel_socket_bytes_per_connection=32768`,
`q1_cpu_cores_per_commit=0.002`, `q2_cpu_cores_per_commit=0.005`) and mark them
as scenario assumptions in every result. None is presented as measured. The
worked example's 32 KiB kernel allowance contributes 327,680,000 B (312.5 MiB)
to its RAM forecast; process-only accounted memory is separately shown in the
breakdown.

## 2. Equations and configured bounds

The model implements the following planning equations and reports every term
with units and provenance:

```text
RAM_required = base_process_rss
  + N_conn * (user_conn_rss + kernel_socket + TLS_state)
  + N_sub * subscription_state
  + outbound_reserved_bound
  + inflight_payload_and_metadata_bound
  + Q1_queue_and_WAL_pending_bound + Q2_state_buffer_bound
  + allocator_page_cache_margin

CPU_required_cores = N_idle_conn * idle_cpu_per_conn
  + Q0_delivered_copies_per_s * q0_cpu_per_copy
  + Q1_committed/s * q1_cpu_per_commit
  + Q2_committed/s * q2_cpu_per_commit
  + N_tls_conn * tls_cpu_per_conn

NIC_ingress = Q0_offered/s * (payload+overhead)
  + Q1_committed/s * (payload+overhead)
  + Q2_committed/s * (payload+overhead)
  + Q2 follower replication ingress + control_ingress

NIC_egress = Q0_offered/s * recipients * (payload+overhead)
  + Q1_delivery_copies/s * (payload+overhead)
  + Q2_delivery_copies/s * (payload+overhead)
  + Q2_leader_committed/s * (RF-1) * (payload+overhead) + control_egress

disk_service_seconds/s = Q1_syncs/s * WAL_sync_p50
  + Q2_commits/s * (Q2_state_persist_p50 + Q2_log_append_p50)
disk_write_bytes/s = (Q1_records + Q2_log + Q2_full_state_writes)
  * (1 + durable_headroom) / Q2_share accounting per node
disk_ops/s = Q1_syncs/s * ops_per_Q1_sync + Q2_commits/s * ops_per_Q2_commit
durable_backlog_bound = Q1_partitions * (queue_bytes + WAL_pending_bytes)
  + Q2_shards * history_entries * state_bytes_per_entry

usable_budget = host_budget * (1 - operating_reserve_fraction)
               * cluster_failover_factor
cluster_failover_factor = (N_nodes-1)/N_nodes for N_nodes > 1, else 1
PRESSURE at >70% usable, SHED rejection above >90% usable, OVER_BUDGET above
100% usable; hysteresis/recovery thresholds are exposed from the configured
prototype overload state (70/90/50/65%, 100 ms dwell).
```

Configured runtime snapshot (code-derived, not a hardware limit):
connection envelope 1,380,352 B = 1 MiB frame + 256 KiB outbound + 4096 B
protected control + 64 KiB metadata/allocator; default max connections 1024,
benchmark ceiling 20,000; per-subscriber default credit 64 msgs / 256 KiB;
Q0 global ingress 1024 msgs / 16 MiB, partition 8 MiB, session 1 MiB / 128
msgs; Q0 global outbound 64 MiB / 16,384 msgs, tenant 32 MiB, topic 16 MiB;
global egress bucket 256 MiB/s and 1,000,000 deliveries/s; Q1 queue 64 msgs /
4 MiB; WAL pending 1024 records / 4 MiB; WAL record overhead 88 B, outcome
payload 30 B, two records per Q1 publication. Reserve output includes the
10% operating reserve, optional cluster failover reserve, durable headroom,
40,960,000 B protected control allowance for 10k sessions (4,096 B each),
and the one-message scheduler CONTROL reserve.

## 3. Worked forecast

Scenario `worked-example-mixed-10k`: measured-lab planning envelope (4 logical
CPUs, 31.7 GiB total RAM, 524,288 FDs, assumed 1 GbE full-duplex, assumed
500 MB/s disk, 50 ms fsync p99 budget, 16 MiB durable backlog budget, explicit
connection budget 13,803,520,000 B for 10,000 sessions), 9,900 idle + 100
active sessions, Q0 100 offers/s × 5 recipients (256 B), Q1 50 commits/s,
Q2 10 commits/s RF3 with 250 retained entries, plaintext (TLS not applicable),
and the three declared illustrative assumptions above.

| Dimension | Predicted demand | Usable budget / utilization | Status |
|---|---:|---:|---|
| RAM total (includes assumed 312.5 MiB kernel socket) | 515,775,329 B (491.9 MiB) | 29.26 GiB usable, 1.76% | OK |
| — process-only accounted (base+user RSS+subs+outbound+inflight) | 106.8 MiB (112,010,678 B) | — | predicted |
| CPU | 0.2779 cores (0.0279 idle + 0.10 Q0 + 0.10 Q1 + 0.05 Q2) | 3.6 cores usable, 7.72% | OK |
| NIC ingress | 61,440 B/s (38,400 Q0 + 19,200 Q1 + 3,840 Q2) | 112.5 MB/s usable, 0.05% | OK |
| NIC egress | 222,720 B/s (192,000 Q0 + 19,200 Q1 + 3,840 Q2 + 7,680 RF3) | 112.5 MB/s usable, 0.20% | OK |
| Disk service / fsync | 0.3962 s/s (Q1 50 syncs × 4.624 ms + Q2 10 × 16.5 ms) | 0.9 s/s usable, 44.0% | OK |
| Disk write bytes | 5,115,048 B/s (includes Q2 state rewrite + 20% headroom) | 450 MB/s usable, 1.14% | OK |
| Disk IOPS planning demand | 310 ops/s | 90,000 usable, 0.34% | OK |
| Durable backlog bound | 8,809,608 B (Q1 8 MiB + Q2 421,000 B) | 15.1 MiB usable, 58.3% | OK |
| FDs | 10,010 | 471,859 usable, 2.12% | OK |
| Fsync p99 floor (measured components) | 29.5 ms | 50 ms declared budget | OK |
| Q0 queue bounds / drain at offered egress | 16 MiB ingress / 120 KiB outbound (320 msgs); 0.64 s drain | configured bounds | predicted |

Decision: **ADMIT**, overload state **NORMAL**; offered=admitted Q0 100/s
delivered 500 copies/s, Q1 committed/delivered 50/s, Q2 committed/delivered
10/s. Derived limits: max connections 10,000 (binding configured envelope;
RAM 587,374, CPU 1,187,943, FD 471,849), max Q0 offers 3,422/s (CPU-bound on
this envelope), max Q1 commits 194.6/s (disk-service-bound), max Q2 commits
54.5/s (disk-service-bound). Operating reserve 10% of each host budget; for a
3-node cluster failover reserve factor is 2/3 per node by the model rule.

## 4. Existing-evidence comparison (explanation, not new measurements)

| Existing observation | Model prediction | Comparison / explanation |
|---|---|---|
| High-density idle 1k/4096/10k peak RSS 15.92–16.23 / 46.3–47.3 / 105.8–106.6 MiB | Process-only base+N×10,517 B = 16.1 / 47.1 / 106.3 MiB | Consistent within ~1% on the calibration host. |
| A-07 D-idle-10000 peak RSS 105.81–106.30 MiB, FDs 10,010 | 106.3 MiB, FDs 10,010 | Consistent on that host. A-07 lifetime CPU mean 31.7–33.4% includes connection setup/drain; model's steady idle term is 2.82% and is not comparable to setup-inclusive lifetime mean. |
| Sparse S-A idle-10000 peak RSS 116.63–117.88 MiB | Process-only 106.3 MiB | Underprediction 8.8–9.8% on later commit; likely process-baseline/allocator drift. Preserved as model limitation; validation points test the current build. |
| Sparse S-B/S-C active CPU 12.49–13.92% / 11.82–13.22% at 500 copies/s | 0.1279 cores = 12.79% | Within observed range; active coefficient remains `assumed` due host/sampling confounding. Process-only RSS 106.8 MiB versus observed 121.5–122.2 MiB shows the same ~12% baseline residual; total model RAM includes explicit kernel assumption, not comparable to process RSS. |
| D-01 P6 active (2k sessions, 1k msg/s ×2) lifetime mean CPU 44.3–45.8%; peak RSS 26.09–26.61 MiB | 40.56% CPU; process-only base+conn+... ~26.1 MiB before margin | Same direction/scale (CPU ~10% lower, RSS consistent); lifetime mean vs steady model is noted. |
| E2/E4 Q1 sync p50 3.268–5.451 ms, p99 4.295–12.310 ms (outlier 84.1), independent of 1→64 populated segments | Model uses measured 4.624 ms p50 / 12.31 ms non-outlier p99 floor; no segment-count scaling term | Calibrated directly; latency is measured floor, not invented queueing prediction. E4 write_bytes anomaly (~434 KB/50 barriers) is not attributed to a coefficient. |
| Post-MVP Q2 state persist p50 14.41–15.76 ms, p99 27.45–30.28 ms at preload 0; grows to p99 74.58–76.67 ms at 640; state ~1,684 B/entry | Model linear state growth and full-state rewrite per commit; disk-service pressure rises with retained history | Explains why Q2 disk service, not only NIC, limits long-history capacity; compaction/retention bounds must be declared. |
| D-03 diagnostic Q1 sync p99 6.1–10.2 ms; Q2 propose p99 17.5–25.3 ms | Q1 within measured E4 range; Q2 model uses state persist p99 + log p50 (29.5 ms floor) | Consistent order; propose includes additional path stages and is not substituted as a fitted coefficient. |
| A-07 F-controlled-10000 (10k offers/s, 1 subscriber) lifetime mean CPU 26.5–27.0% | Steady active demand 2.0 cores with assumed coefficient (200% one-core scale) | Not directly comparable: source mean spans setup/drain and short windows; steady coefficient is deliberately conservative at high fan-out. No capacity boundary is claimed from that short run. |

Latency note: the model predicts resource demand, queue bounds and measured
fsync service floor only. General E2E/p99 latency is **UNKNOWN** until
calibration; no latency target is declared passed from existing exploratory
runs.

## 5. Frozen independent validation points (predictions recorded before runs)

Acceptance rules are in the model's `validation_acceptance` and architecture
17: ±25% aggregate error and hard no-OOM/no-false-ACK/bounded-queue safety;
admission forecasts must be checked against explicit reject/drop accounting;
raw results must be independently reconciled; no editing of frozen points.

| Frozen ID | Decision / state | Predicted RAM (total) | CPU cores | NIC egress B/s | Disk service s/s | Durable backlog B | Binding/result |
|---|---|---:|---:|---:|---:|---:|---|
| V1-idle-6400 | ADMIT / NORMAL | 310.8 MiB | 0.018 | 0 | 0 | 0 | Idle density check |
| V2-sparse-6400 | ADMIT / NORMAL | 311.3 MiB | 0.068 | 96,000 | 0 | 0 | Sparse Q0 50×5 |
| V3-fanout-250x50 | ADMIT / NORMAL | 26.1 MiB | 2.501 | 4,800,000 | 0 | 0 | CPU at 69.5% usable; fan-out check |
| V4-mixed-durable-3200 | ADMIT / NORMAL | 168.9 MiB | 0.153 | 167,040 | 0.175 | 8,725,408 | Mixed durable/disk check |
| V5-overload-fanout-1000x30 | REJECT_OVER_BUDGET / SHED | 82.1 MiB | 6.003 | 11,520,000 | 0 | 0 | CPU 6.003 cores > 3.6 usable; fail-closed saturation probe |

All five points are **NOT_RUN** until a future M0.1/M1 execution; these are
predicted values, not results. They are disjoint from calibration profiles.
The method, held-out points, primary VAL-01 effect (Q0 density ≥25% at equal
service), SDK choice, NATS/MQTT baseline selection criteria and ADR-001…005
selection rules are frozen in architecture 17 before any new experiment.

## 6. Limitations and unverified items

- No new load, crash, transport, storage or H1 experiment was run; all
  observed inputs are historical committed evidence on single-host loopback
  plaintext development profiles.
- Kernel socket memory, TLS state/CPU, and Q1/Q2 broker CPU per durable commit
  are unknown; the worked example's assumptions are illustrative and must be
  calibrated. Admission with missing unknowns fails closed.
- Process base RSS drifts across commits (~10% between high-density and sparse
  bundles); model v1 keeps the original fit and records the residual rather
  than silently refitting.
- Wire overhead and NVMe/disk bandwidth/IOPS budgets are planning inputs; the
  host's actual disk/network hardware was not measured. Disk sample numbers
  are ext4 lab-host observations, not H1 guarantees.
- Q2 state growth is fitted only at 256 B payload and small histories; no
  compaction/retention policy is modeled. Q1/Q2 group commit batching is not
  assumed to reduce syncs unless a scenario says so.
- General p99 latency, saturation points and production SLOs are not claimed.
  M0.1b–M0.1f, H1 M5 qualification and VAL-01 remain future work.
