# M0.1c matched Rovqet, NATS Core and Mosquitto pilots

Status: **PILOT_COMPLETE_WITH_NEGATIVE_RESULTS** (executed 2027-01-01 on the accessible single-host loopback rig; exploratory pilot evidence). This is **not** H1 qualification, PERF-*/VAL-01 acceptance, TEST-016 final audit, a capacity-model validation run or an ADR winner. Frozen capacity model/methodology/held-out points were not modified; held-out points V1–V5 were not run; historical srv0/D-series numbers are not pooled.

## Frozen campaign, pins and reproducibility

- Campaign passport: `campaign_passport.json` SHA-256 `beaf233a556267eee525496d0c253b94473cd95c1778d421b6c3a32bffcbccec` (source `benchmarks/m0c-passport.json`), committed before comparative measurements.
- Profiles: `benchmarks/m0c-profiles.json` SHA-256 `05325b5dd17e6e379737a5d6ec4096347091fceddb9b4389ad5fdd70f40e7436`.
- Rovqet source HEAD `813f91eb6259b7751abe48c084f7f8644c0bb090` (tracked clean: True); broker/client binaries: `target/release/rovqet` `3a955b32b22948a59c7e86d83e8d903000d523ab6d9b5e4b4a9db0e2f8bf2f01`, `target/release/m0c-client` `30b673e3572d28a766eaed327b99f8fdc36c879838e2f782ce03608c0880fb2f`, `target/release/m0b-control` `035980059513cb4c203ce3df64449c8da4aa17d04de1470f46a222dd21bac4c6`, `target/m0c-mqtt-client` `2d8911accbd13efa55bf1709166934e683c975ec7851d1b349b6c1172e8c17dc`.
- NATS Core: `None`, server binary SHA-256 `None`, client `None`.
- Mosquitto: image `None` digest `None`, broker binary SHA-256 `None`; MQTT client `{'module': 'github.com/eclipse/paho.mqtt.golang v1.5.1', 'go_mod_sha256': 'f25d5e6f4f4e0bccee4c323702ebbb2aa20a70199d7b3a8c846e9e86c5a25ea5', 'go_sum_sha256': 'd8149669f2d2283166dda962a0379d0625d495ea7a8470144b4bbef4aa884900', 'main_go_sha256': '8ff92e7bc32cbeff4844efa8b703e0716a5c0d640ce04ce324b4f8dad8313d03'}`.
- MQTT eligibility decision: **MOSQUITTO_ELIGIBLE** (Mosquitto satisfies all frozen criteria (a)-(f); preferred Mosquitto selected before comparative runs. Probe: 10,000 authenticated sessions (9,998 idle + 1 subscriber + 1 publisher), 20,000 max_connections, nofile=65536, one message PASS.).

## Profiles and matched traces

All three backends execute the same deterministic M0.1b plan (seed, message IDs, recipients, payload bytes, digests and t0 schedule). Every recipient is a real subscribed network session; every publisher is a real network client; no control receiver expansion or virtual client substitutes for broker fan-out.

| Profile | Family | Publishers | Recipients | Idle | Total sessions | Messages | Rate/s | Copies | Duration s |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `active` | active | 10 | 10 | 0 | 20 | 200 | 100 | 2000 | 2.0 |
| `sparse` | sparse | 90 | 10 | 900 | 1000 | 100 | 10 | 1000 | 10.0 |
| `density-1000` | density | 5 | 5 | 990 | 1000 | 50 | 5 | 250 | 10.0 |
| `density-4096` | density | 5 | 5 | 4086 | 4096 | 50 | 5 | 250 | 10.0 |
| `fan-out` | fan-out | 1 | 100 | 0 | 101 | 20 | 10 | 2000 | 2.0 |
| `scaling` | scaling | 50 | 50 | 0 | 100 | 100 | 20 | 5000 | 5.0 |

## Every run (including failed/invalid attempts)

| Run | Status | Verdict | Offered | Admitted/Unconfirmed/Rejected/Unknown | Expected pairs | Unique delivered | Missing | Dup | Corrupt | schedule p99 ms | send p99 ms | outcome p99 ms | delivery p99 ms | full p99 ms |
|---|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `active-rovqet-s42` | COMPLETE | FAIL | 200 | 200/0/0/0 | 2000 | 2000 | 0 | 0 | 0 | 1.717 | 0.179 | 0.485 | 1.702 | 2.874 |
| `active-nats-s42` | COMPLETE | PASS | 200 | 0/200/0/0 | 2000 | 2000 | 0 | 0 | 0 | 1.958 | 0.031 | 0.000 | 0.702 | 2.417 |
| `active-mqtt-s42` | COMPLETE | PASS | 200 | 0/200/0/0 | 2000 | 2000 | 0 | 0 | 0 | 1.013 | 0.231 | 0.000 | 0.658 | 1.613 |
| `active-nats-s43` | COMPLETE | PASS | 200 | 0/200/0/0 | 2000 | 2000 | 0 | 0 | 0 | 2.181 | 0.030 | 0.000 | 0.696 | 2.649 |
| `active-mqtt-s43` | COMPLETE | PASS | 200 | 0/200/0/0 | 2000 | 2000 | 0 | 0 | 0 | 1.024 | 0.239 | 0.000 | 0.649 | 1.636 |
| `active-rovqet-s43` | COMPLETE | PASS | 200 | 200/0/0/0 | 2000 | 2000 | 0 | 0 | 0 | 1.513 | 0.141 | 0.538 | 0.779 | 2.134 |
| `sparse-nats-s42` | COMPLETE | PASS | 100 | 0/100/0/0 | 1000 | 1000 | 0 | 0 | 0 | 2.168 | 0.045 | 0.000 | 1.729 | 2.915 |
| `sparse-mqtt-s42` | COMPLETE | PASS | 100 | 0/100/0/0 | 1000 | 1000 | 0 | 0 | 0 | 1.030 | 0.243 | 0.000 | 0.698 | 1.745 |
| `sparse-rovqet-s42` | COMPLETE | PASS | 100 | 100/0/0/0 | 1000 | 1000 | 0 | 0 | 0 | 1.873 | 0.133 | 0.463 | 0.763 | 2.689 |
| `sparse-mqtt-s43` | COMPLETE | PASS | 100 | 0/100/0/0 | 1000 | 1000 | 0 | 0 | 0 | 0.996 | 0.259 | 0.000 | 0.717 | 1.755 |
| `sparse-rovqet-s43` | COMPLETE | PASS | 100 | 100/0/0/0 | 1000 | 1000 | 0 | 0 | 0 | 1.434 | 0.175 | 0.530 | 0.892 | 2.006 |
| `sparse-nats-s43` | COMPLETE | PASS | 100 | 0/100/0/0 | 1000 | 1000 | 0 | 0 | 0 | 1.804 | 0.033 | 0.000 | 0.811 | 2.356 |
| `density-1000-mqtt-s42` | COMPLETE | PASS | 50 | 0/50/0/0 | 250 | 250 | 0 | 0 | 0 | 1.050 | 0.242 | 0.000 | 0.434 | 1.561 |
| `density-1000-rovqet-s42` | COMPLETE | PASS | 50 | 50/0/0/0 | 250 | 250 | 0 | 0 | 0 | 1.787 | 0.144 | 0.715 | 0.935 | 2.357 |
| `density-1000-nats-s42` | COMPLETE | PASS | 50 | 0/50/0/0 | 250 | 250 | 0 | 0 | 0 | 1.308 | 0.031 | 0.000 | 0.479 | 1.725 |
| `density-1000-rovqet-s43` | COMPLETE | PASS | 50 | 50/0/0/0 | 250 | 250 | 0 | 0 | 0 | 1.615 | 0.240 | 0.418 | 0.609 | 2.204 |
| `density-1000-nats-s43` | COMPLETE | PASS | 50 | 0/50/0/0 | 250 | 250 | 0 | 0 | 0 | 1.786 | 0.033 | 0.000 | 0.776 | 2.146 |
| `density-1000-mqtt-s43` | COMPLETE | PASS | 50 | 0/50/0/0 | 250 | 250 | 0 | 0 | 0 | 1.029 | 0.212 | 0.000 | 0.463 | 1.504 |
| `density-4096-rovqet-s42` | COMPLETE | PASS | 50 | 50/0/0/0 | 250 | 250 | 0 | 0 | 0 | 2.133 | 0.133 | 0.444 | 0.617 | 2.678 |
| `density-4096-nats-s42` | COMPLETE | PASS | 50 | 0/50/0/0 | 250 | 250 | 0 | 0 | 0 | 1.395 | 0.028 | 0.000 | 0.537 | 1.812 |
| `density-4096-mqtt-s42` | COMPLETE | PASS | 50 | 0/50/0/0 | 250 | 250 | 0 | 0 | 0 | 1.016 | 0.263 | 0.000 | 0.576 | 1.533 |
| `density-4096-nats-s43` | COMPLETE | PASS | 50 | 0/50/0/0 | 250 | 250 | 0 | 0 | 0 | 2.138 | 0.030 | 0.000 | 0.513 | 2.469 |
| `density-4096-mqtt-s43` | COMPLETE | PASS | 50 | 0/50/0/0 | 250 | 250 | 0 | 0 | 0 | 1.014 | 0.220 | 0.000 | 0.674 | 1.575 |
| `density-4096-rovqet-s43` | COMPLETE | PASS | 50 | 50/0/0/0 | 250 | 250 | 0 | 0 | 0 | 2.203 | 0.141 | 0.659 | 0.860 | 2.847 |
| `fan-out-nats-s42` | COMPLETE | PASS | 20 | 0/20/0/0 | 2000 | 2000 | 0 | 0 | 0 | 1.161 | 0.019 | 0.000 | 1.677 | 2.546 |
| `fan-out-mqtt-s42` | COMPLETE | PASS | 20 | 0/20/0/0 | 2000 | 2000 | 0 | 0 | 0 | 0.950 | 0.233 | 0.000 | 4.205 | 5.099 |
| `fan-out-rovqet-s42` | COMPLETE | PASS | 20 | 20/0/0/0 | 2000 | 2000 | 0 | 0 | 0 | 1.523 | 0.116 | 1.434 | 3.785 | 5.170 |
| `fan-out-mqtt-s43` | COMPLETE | PASS | 20 | 0/20/0/0 | 2000 | 2000 | 0 | 0 | 0 | 1.026 | 0.205 | 0.000 | 4.548 | 5.090 |
| `fan-out-rovqet-s43` | COMPLETE | PASS | 20 | 20/0/0/0 | 2000 | 2000 | 0 | 0 | 0 | 1.212 | 0.144 | 0.628 | 3.417 | 4.525 |
| `fan-out-nats-s43` | COMPLETE | PASS | 20 | 0/20/0/0 | 2000 | 2000 | 0 | 0 | 0 | 1.148 | 0.016 | 0.000 | 1.776 | 2.929 |
| `scaling-mqtt-s42` | COMPLETE | PASS | 100 | 0/100/0/0 | 5000 | 5000 | 0 | 0 | 0 | 1.023 | 0.242 | 0.000 | 2.353 | 3.056 |
| `scaling-rovqet-s42` | COMPLETE | PASS | 100 | 100/0/0/0 | 5000 | 5000 | 0 | 0 | 0 | 1.407 | 0.147 | 0.607 | 2.037 | 3.289 |
| `scaling-nats-s42` | COMPLETE | PASS | 100 | 0/100/0/0 | 5000 | 5000 | 0 | 0 | 0 | 1.831 | 0.030 | 0.000 | 1.758 | 2.837 |
| `scaling-rovqet-s43` | COMPLETE | PASS | 100 | 100/0/0/0 | 5000 | 5000 | 0 | 0 | 0 | 1.509 | 0.120 | 0.696 | 1.919 | 3.130 |
| `scaling-nats-s43` | COMPLETE | PASS | 100 | 0/100/0/0 | 5000 | 5000 | 0 | 0 | 0 | 1.511 | 0.048 | 0.000 | 1.944 | 2.995 |
| `scaling-mqtt-s43` | COMPLETE | PASS | 100 | 0/100/0/0 | 5000 | 5000 | 0 | 0 | 0 | 1.038 | 0.454 | 0.000 | 2.157 | 3.168 |

Stage semantics: `t1_minus_t0_ns` is generator scheduling/queue lateness (t1 attempt start − t0 plan); `t2_minus_t1_ns` is SDK logical send completion; `ta_minus_t2_ns` is the publication outcome latency; `tr_minus_t2_ns` is delivery after send (full payload received before digest processing); `tr_minus_t0_ns` is full plan-to-receipt latency; consumer ACK `tc` is N/A for all Q0 profiles because no consumer acknowledgement exists in this pilot. Publication outcome semantics are **not equivalent**: Rovqet `ADMITTED` is a server Q0 admission response, while NATS Core and Mosquitto QoS0 report `published_unconfirmed` (local client completion only). Their `ta_minus_t2_ns` is therefore not a broker ACK comparison.

## Per-profile/backend aggregate (per-run values; no percentile averaging)

| Profile | Backend | Runs/verdicts | Copies delivered (per run) | schedule p99 ms range | send p99 ms range | outcome p99 ms range | delivery p99 ms range | broker RSS max MiB | broker CPU mean % | gen/receiver CPU mean % | headroom gen/recv<=60% |
|---|---|---|---|---|---|---|---|---:|---:|---|---|
| `active` | rovqet | 2 (FAIL, PASS) | 2000, 2000 | 1.513–1.717 | 0.141–0.179 | 0.485–0.538 | 0.779–1.702 | 6.23 | 7.798 | 1.44/1.44/6.35/6.64 | True/True, True/True |
| `active` | nats | 2 (PASS, PASS) | 2000, 2000 | 1.958–2.181 | 0.030–0.031 | 0.000–0.000 | 0.696–0.702 | 19.89 | 3.750 | 1.15/1.15/2.02/2.02 | True/True, True/True |
| `active` | mqtt | 2 (PASS, PASS) | 2000, 2000 | 1.013–1.024 | 0.231–0.239 | 0.000 | 0.649–0.658 | 4.11 | 1.635 | 1.36/1.63/6.28/6.25 | True/True, True/True |
| `sparse` | rovqet | 2 (PASS, PASS) | 1000, 1000 | 1.434–1.873 | 0.133–0.175 | 0.463–0.530 | 0.763–0.892 | 16.05 | 1.630 | 0.26/0.44/1.41/1.41 | True/True, True/True |
| `sparse` | nats | 2 (PASS, PASS) | 1000, 1000 | 1.804–2.168 | 0.033–0.045 | 0.000–0.000 | 0.811–1.729 | 85.62 | 3.941 | 0.44/0.27/0.80/0.88 | True/True, True/True |
| `sparse` | mqtt | 2 (PASS, PASS) | 1000, 1000 | 0.996–1.030 | 0.243–0.259 | 0.000 | 0.698–0.717 | 4.86 | 0.173 | 0.43/0.43/1.99/1.38 | True/False, True/True |
| `density-1000` | rovqet | 2 (PASS, PASS) | 250, 250 | 1.615–1.787 | 0.144–0.240 | 0.418–0.715 | 0.609–0.935 | 16.00 | 0.758 | 0.09/0.18/0.62/0.80 | True/True, True/True |
| `density-1000` | nats | 2 (PASS, PASS) | 250, 250 | 1.308–1.786 | 0.031–0.033 | 0.000–0.000 | 0.479–0.776 | 87.88 | 3.770 | 0.09/0.18/0.62/0.62 | True/True, True/True |
| `density-1000` | mqtt | 2 (PASS, PASS) | 250, 250 | 1.029–1.050 | 0.212–0.242 | 0.000 | 0.434–0.463 | 4.86 | 0.087 | 0.26/0.26/0.79/0.95 | True/True, True/True |
| `density-4096` | rovqet | 2 (PASS, PASS) | 250, 250 | 2.133–2.203 | 0.133–0.141 | 0.444–0.659 | 0.617–0.860 | 46.95 | 1.949 | 0.09/0.09/1.76/1.25 | True/True, True/True |
| `density-4096` | nats | 2 (PASS, PASS) | 250, 250 | 1.395–2.138 | 0.028–0.030 | 0.000–0.000 | 0.513–0.537 | 247.79 | 7.203 | 0.09/0.18/1.24/0.89 | True/True, True/True |
| `density-4096` | mqtt | 2 (PASS, PASS) | 250, 250 | 1.014–1.016 | 0.220–0.263 | 0.000 | 0.576–0.674 | 7.77 | 0.087 | 0.26/0.26/1.84/1.92 | True/True, True/True |
| `fan-out` | rovqet | 2 (PASS, PASS) | 2000, 2000 | 1.212–1.523 | 0.116–0.144 | 0.628–1.434 | 3.417–3.785 | 7.46 | 5.309 | 0.00/0.00/4.54/4.56 | True/True, True/True |
| `fan-out` | nats | 2 (PASS, PASS) | 2000, 2000 | 1.148–1.161 | 0.016–0.019 | 0.000–0.000 | 1.677–1.776 | 24.63 | 3.104 | 0.00/0.00/1.77/1.48 | True/True, True/True |
| `fan-out` | mqtt | 2 (PASS, PASS) | 2000, 2000 | 0.950–1.026 | 0.205–0.233 | 0.000 | 4.205–4.548 | 4.27 | 1.390 | 0.00/0.28/5.57/5.27 | True/True, True/True |
| `scaling` | rovqet | 2 (PASS, PASS) | 5000, 5000 | 1.407–1.509 | 0.120–0.147 | 0.607–0.696 | 1.919–2.037 | 7.41 | 7.276 | 0.46/0.62/6.65/6.51 | True/True, True/True |
| `scaling` | nats | 2 (PASS, PASS) | 5000, 5000 | 1.511–1.831 | 0.030–0.048 | 0.000–0.000 | 1.758–1.944 | 24.57 | 3.691 | 0.47/0.63/2.36/2.35 | True/True, True/True |
| `scaling` | mqtt | 2 (PASS, PASS) | 5000, 5000 | 1.023–1.038 | 0.242–0.454 | 0.000 | 2.157–2.353 | 4.23 | 1.736 | 0.75/0.76/7.49/7.45 | True/True, True/True |

## Semantic delta and outcome accounting (TEST-016 rubric)

| Axis | Classification | Rovqet Q0 | NATS Core 2.11.10 | Mosquitto 2.0.22 QoS0 | Effect on comparison |
|---|---|---|---|---|---|
| consumer_ack_replay_retention | **UNSUPPORTED** | Q0 pilot has no consumer ACK, replay, retention or competing-group operation. | Core NATS has no consumer ACK/replay/retention in this pilot. | QoS0 clean-session pilot has no consumer ACK/replay/retention. | tc consumer-ACK metrics are N/A for every profile; Q1/Q2 semantics remain outside M0.1c. |
| load | **EQUIVALENT** | Same deterministic M0.1b plan: seed, IDs, publishers, recipients, 256 B payloads, t0 schedule, offered rate and duration; real sessions match total count. | Same deterministic plan and real session counts. | Same deterministic plan and real session counts. | Equal offered work and recipient maps; measured deliveries are checked independently; session counts include idle connections on all sides. |
| outcome_accounting | **LIMITED** | ADMITTED/Rejected/Unknown publication outcomes; BROKER_METRICS final snapshot exposes offered/admitted/rejected/dropped counters; independent raw receipts authoritative. | PublishedUnconfirmed/Unknown only; loopback /varz and /connz expose in/out counters, slow_consumers and authenticated connection identities; independent raw receipts authoritative. | PublishedUnconfirmed/Unknown only; no native per-message counters in this config (UNKNOWN); independent raw receipts authoritative. | Delivered/missing/duplicate/corrupt pair counts are computed independently for all three; publication outcome labels and native drop counters are not collapsed or treated as equivalent. |
| recipient_fanout | **EQUIVALENT** | Real exact-topic subscription per recipient; broadcast to all matching sessions; bounded per-subscription delivery credit (64 msgs / 256 KiB) auto-replenished by SDK. | Real exact-subject subscription per recipient; Core broadcast to all matching subscriptions; bounded client subscription buffer (64 messages). | Real exact-topic subscription per recipient; QoS0 broadcast to clean sessions; no retained messages. | Exact recipient set and actual broker fan-out are identical per profile; every expected (ID, recipient) pair is checked from raw receipts with digest and identity. |
| resources_security | **LIMITED** | Plaintext loopback development AUTH method 0 static dev identity; single native process; explicit max_connections and user-space connection budget. | Plaintext loopback static user/password authorization; single native process; max_connections configured. | Plaintext loopback password_file authentication (allow_anonymous false); single pinned Docker container with host loopback networking and bounded nofile; no TLS/JWT/ACL. | TLS/JWT/ACL and multi-host failure domains are untested; buffering/credit/backpressure and container isolation differ; resource slopes are reported per process and namespace attribution is explicitly UNKNOWN. |
| send_receive | **LIMITED** | Q0 publish returns server ADMITTED (volatile admission); no recipient delivery confirmation to publisher; SDK request timeout 5 s, no automatic retry in pilot. | Core publish returns after local client enqueue/write (PublishedUnconfirmed); no server admission or delivery ACK; setup echo barrier only, not per-publication ACK. | QoS0 Publish token completes on local client write (PublishedUnconfirmed); no PUBACK/delivery ACK. | Publication outcome latency ta-t2 is not comparable across brokers; only independent raw recipient receipts and delivery timing are compared, and no VAL-01 PASS is claimed. |
| storage_durability | **EQUIVALENT** | Q0 volatile in-memory only; no WAL/Q1/Q2 in this pilot. | Core NATS with no JetStream/stream persistence. | QoS0 clean session, non-retained, persistence false. | All three are volatile best-effort Q0 pilots; no durability, fsync, replication or failure-recovery claim. |

Outcome accounting comes from the independent raw journals: planned/attempted/sent/outcome counts, actual unique deliveries and payload bytes, missing/duplicate/corrupt/unexpected pairs, broker rejection/drop counters where exposed, and explicit UNKNOWN where not exposed. Missing counts are never replaced by zero. Rovqet broker `BROKER_METRICS`, NATS `/varz` and `/connz`, and the absence of native Mosquitto per-message counters are recorded per run in `result.json` and raw logs.

## Resource slopes and headroom

Resources are sampled at 100 ms (process RSS/CPU/FD, loopback namespace counters) and broker-scoped sockets at 1 s. Per-run measurement-window summaries and whole-run fallback are both recorded; percentile values are per run and never averaged. The density pair (`density-1000` → `density-4096`) changes retained sessions while keeping active publishers/subscribers and the 50-offer trace identical, exposing session resource slopes; all other profiles are separate traces.

Generator/receiver CPU headroom is reported against 60% of one logical core per process; NIC headroom/utilization and exclusive attribution remain **UNKNOWN** because the accessible rig is loopback with shared namespaces. No H1/PERF claim is made.

## Graphs

- `graphs/delivery_p99.svg` — Per-run delivery latency (tr−t2) p99 by profile/backend/seed.
- `graphs/publication_outcome_p99.svg` — Per-run publication outcome latency (ta−t2) p99; semantics differ.
- `graphs/broker_rss.svg` — Per-run broker RSS max by profile/backend/seed.
- `graphs/broker_cpu.svg` — Per-run broker CPU mean by profile/backend/seed.
- `graphs/client_headroom.svg` — Per-run generator/receiver CPU mean (% of one core).
- `graphs/density_scaling.svg` — Density resource scaling: broker RSS/FD vs total sessions.

## Limitations and non-claims

- Single-host loopback accessible rig; shared host namespaces and Docker host networking, not a separate-generator H1 lab.
- Two exploratory seeds per profile/backend; not the five-block VAL-01 final rule or H1 PERF qualification.
- Plaintext development/static authentication on isolated loopback only; no TLS/JWT/ACL or multi-host failure-domain claim.
- Physical NIC utilization/headroom and exclusive socket/namespace attribution are UNKNOWN (loopback has no link speed; /proc counters are namespace aggregates).
- Mosquitto 2.0.22 exposes no native per-message admission/drop counters in this config; broker summary counters are UNKNOWN and independent raw receipts are authoritative.
- Rovqet/ NATS/Mosquitto publication outcomes are not equivalent (ADMITTED vs local PublishedUnconfirmed); publication ACK latency is not comparable and no VAL-01 PASS is claimed.
- MQTT QoS0 is clean-session non-persistent; no Q1/Q2 durability pilot is included in M0.1c (historical D-series remains separate).
- No held-out validation point V1..V5 or H1 run was executed; no ADR winner was selected.

## Reproduce and verify

```sh
cargo build --release --locked -p rovqet-server -p rovqet-testkit
go build -C benchmarks/m0c/mqtt -mod=readonly -o ../../../target/m0c-mqtt-client .
go test -C benchmarks/m0c/mqtt -mod=readonly ./...
python3 benchmarks/run_m0c_pilots.py --output <new-evidence-dir>
python3 benchmarks/m0c_oracle.py verify --evidence-dir benchmarks/evidence/m0.1c-matched-pilots
python3 -m unittest benchmarks.test_m0c_pilots -v
python3 scripts/check_docs.py
python3 scripts/check_requirements_matrix.py
cargo fmt --all -- --check
cargo check --workspace --locked
```

The evidence-generation command and all per-run commands are recorded in `manifest.json`, `commands.json`, and each `runs/<run_id>/result.json`; `checksums.sha256` covers every raw and derived file. Re-running the runner requires a new output directory and never overwrites historical evidence.

## Observed verification summary

- Environment: `Linux-7.3.11-zen1-2-zen-x86_64-with-glibc2.44`, kernel `7.3.11-zen1-2-zen`, logical CPUs `8`, CPU `AMD Ryzen 5 PRO 2500U w/ Radeon Vega Mobile Gfx`, governor `schedutil`.
- Source commit: `813f91eb6259b7751abe48c084f7f8644c0bb090` (tracked clean: True).
- Planned runs: 36; complete: 36; checks: {"all_oracle_verdicts_pass": false, "all_runs_complete": true, "every_planned_run_present": true, "held_out_validation_points_run": false, "python_rust_raw_recompute_matches": true, "srv0_historical_numbers_pooled": false}.

