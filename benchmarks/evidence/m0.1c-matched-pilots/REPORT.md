# M0.1c matched Rovqet, NATS Core and Mosquitto pilots

Status: **PASS** (executed 2027-01-01 on the accessible single-host loopback rig; exploratory pilot evidence). This is **not** H1 qualification, PERF-*/VAL-01 acceptance, TEST-016 final audit, a capacity-model validation run or an ADR winner. Frozen capacity model/methodology/held-out points were not modified; held-out points V1–V5 were not run; historical srv0/D-series numbers are not pooled.

## Frozen campaign, pins and reproducibility

- Campaign passport: `campaign_passport.json` SHA-256 `7b2d90e9cb4ee3a4c1ff6e67165ca8f5a23e5d1397c992e5b35051a18b9d7fd6` (source `benchmarks/m0c-passport-v2.json`), committed before comparative measurements.
- Profiles: `benchmarks/m0c-profiles.json` SHA-256 `05325b5dd17e6e379737a5d6ec4096347091fceddb9b4389ad5fdd70f40e7436`.
- Campaign version delta: m0c-adapter-v2-logical-send-boundary — Attempt 1 (preserved at benchmarks/evidence/m0.1c-matched-pilots-attempt1) produced 35 PASS/1 FAIL: active-rovqet-s42 had 4 delivery_before_send timing violations because t2 was recorded after async send completion while the receiver task could observe the payload before the sender task resumed. All 2,000 copies were delivered; the defect was the send-boundary timestamp definition. Correction: t2 is the SDK logical send invocation boundary immediately before request write/enqueue for Rovqet, NATS and MQTT. Profiles, payloads, seeds, run order, pins, broker configs, oracle logic and thresholds are unchanged. Prior attempt is retained and not selected or overwritten. Prior attempt preserved at `benchmarks/evidence/m0.1c-matched-pilots-attempt1`.
- Rovqet source HEAD `1da66dd6690daf00481fed0815a4159bbe1e9551` (tracked clean: True); broker/client binaries: `target/release/rovqet` `3a955b32b22948a59c7e86d83e8d903000d523ab6d9b5e4b4a9db0e2f8bf2f01`, `target/release/m0c-client` `d30a86aa0531c4bfef60c57f32afdaa2dca7cc3c9f4a1388ee844ed553f8de04`, `target/release/m0b-control` `035980059513cb4c203ce3df64449c8da4aa17d04de1470f46a222dd21bac4c6`, `target/m0c-mqtt-client` `a786ec0876a7e75d6d2f26ca73c61decddb1942f779a1a27d302a64dadb6bcf3`.
- NATS Core: `nats-server: v2.11.10`, server binary SHA-256 `60138396dbd173a2f1661132ea6aa3c06aaa937f332eb55a32e6e35107ee26d3`, client `async-nats 0.39.0`; release archive `e99ddaf76e0de2cce90e22d6cbe78d52f003e5e97d45b934d287af2f867c864e`, source archive `66eea97ada71acff86f52f3e56c53f5e04867e556f863a60e0a7108d9836c3e7`.
- Mosquitto: image `eclipse-mosquitto:2.0.22` digests `['eclipse-mosquitto@sha256:212f89e1eaeb2c322d6441b64396e3346026674db8fa9c27beac293405c32b3c']`, broker binary SHA-256 `931407f3e2a6d23eb82569a80a17ff9e0a58758b77cd00ec02a44c45e407e5d5`; MQTT client `github.com/eclipse/paho.mqtt.golang v1.5.1` (go.mod SHA-256 `f25d5e6f4f4e0bccee4c323702ebbb2aa20a70199d7b3a8c846e9e86c5a25ea5`, main.go SHA-256 `7b3079b948d5966c893caf3dbadbf318f6f68477289cfaec0f94cee7ff44fb39`).
- MQTT eligibility decision: **MOSQUITTO_ELIGIBLE** (Mosquitto satisfies all frozen criteria (a)-(f); preferred Mosquitto selected before comparative runs. Probe: 10,000 authenticated sessions (9,998 idle + 1 subscriber + 1 publisher), 20,000 max_connections, nofile=65536, one message PASS.).

## Profiles and matched traces

All three backends execute the same deterministic M0.1b plan (seed, message IDs, recipients, payload bytes, digests and t0 schedule). Every recipient is a real subscribed network session; every publisher is a real network client; no control receiver expansion or virtual client substitutes for broker fan-out.

| Profile | Family | Publishers | Recipients | Idle | Total sessions | Messages | Rate/s | Copies | Duration s |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `active` | active | 10 | 10 | 0 | 20 | 200 | 100 | 2000 | 2.0 |
| `density-1000` | density | 5 | 5 | 990 | 1000 | 50 | 5 | 250 | 10.0 |
| `density-4096` | density | 5 | 5 | 4086 | 4096 | 50 | 5 | 250 | 10.0 |
| `fan-out` | fan-out | 1 | 100 | 0 | 101 | 20 | 10 | 2000 | 2.0 |
| `scaling` | scaling | 50 | 50 | 0 | 100 | 100 | 20 | 5000 | 5.0 |
| `sparse` | sparse | 90 | 10 | 900 | 1000 | 100 | 10 | 1000 | 10.0 |

## Every run (including failed/invalid attempts)

| Run | Status | Verdict | Sessions actual/expected | Offered | Admitted/Unconfirmed/Rejected/Unknown | Expected pairs | Unique delivered | Missing | Dup | Corrupt | schedule p99 ms | send p99 ms | outcome p99 ms | delivery p99 ms | full p99 ms |
|---|---|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `active-rovqet-s42` | COMPLETE | PASS | 20/20 | 200 | 200/0/0/0 | 2000 | 2000 | 0 | 0 | 0 | 1.408 | 0.041 | 0.489 | 0.783 | 1.991 |
| `active-nats-s42` | COMPLETE | PASS | 20/20 | 200 | 0/200/0/0 | 2000 | 2000 | 0 | 0 | 0 | 2.033 | 0.014 | 0.017 | 0.676 | 2.554 |
| `active-mqtt-s42` | COMPLETE | PASS | 20/20 | 200 | 0/200/0/0 | 2000 | 2000 | 0 | 0 | 0 | 1.015 | 0.062 | 0.183 | 0.764 | 1.652 |
| `active-nats-s43` | COMPLETE | PASS | 20/20 | 200 | 0/200/0/0 | 2000 | 2000 | 0 | 0 | 0 | 2.281 | 0.013 | 0.022 | 0.648 | 2.681 |
| `active-mqtt-s43` | COMPLETE | PASS | 20/20 | 200 | 0/200/0/0 | 2000 | 2000 | 0 | 0 | 0 | 1.056 | 0.067 | 0.170 | 0.891 | 1.767 |
| `active-rovqet-s43` | COMPLETE | PASS | 20/20 | 200 | 200/0/0/0 | 2000 | 2000 | 0 | 0 | 0 | 1.432 | 0.038 | 0.540 | 0.867 | 2.178 |
| `sparse-nats-s42` | COMPLETE | PASS | 1000/1000 | 100 | 0/100/0/0 | 1000 | 1000 | 0 | 0 | 0 | 1.851 | 0.013 | 0.026 | 0.987 | 2.473 |
| `sparse-mqtt-s42` | COMPLETE | PASS | 1000/1000 | 100 | 0/100/0/0 | 1000 | 1000 | 0 | 0 | 0 | 1.026 | 0.089 | 0.167 | 0.829 | 1.631 |
| `sparse-rovqet-s42` | COMPLETE | PASS | 1000/1000 | 100 | 100/0/0/0 | 1000 | 1000 | 0 | 0 | 0 | 2.194 | 0.040 | 0.766 | 0.836 | 2.857 |
| `sparse-mqtt-s43` | COMPLETE | PASS | 1000/1000 | 100 | 0/100/0/0 | 1000 | 1000 | 0 | 0 | 0 | 1.027 | 0.100 | 0.168 | 0.741 | 1.672 |
| `sparse-rovqet-s43` | COMPLETE | PASS | 1000/1000 | 100 | 100/0/0/0 | 1000 | 1000 | 0 | 0 | 0 | 1.751 | 0.037 | 0.731 | 0.991 | 2.448 |
| `sparse-nats-s43` | COMPLETE | PASS | 1000/1000 | 100 | 0/100/0/0 | 1000 | 1000 | 0 | 0 | 0 | 1.896 | 0.012 | 0.028 | 0.860 | 2.530 |
| `density-1000-mqtt-s42` | COMPLETE | PASS | 1000/1000 | 50 | 0/50/0/0 | 250 | 250 | 0 | 0 | 0 | 0.961 | 0.102 | 0.201 | 0.569 | 1.527 |
| `density-1000-rovqet-s42` | COMPLETE | PASS | 1000/1000 | 50 | 50/0/0/0 | 250 | 250 | 0 | 0 | 0 | 2.498 | 0.047 | 0.747 | 0.751 | 2.952 |
| `density-1000-nats-s42` | COMPLETE | PASS | 1000/1000 | 50 | 0/50/0/0 | 250 | 250 | 0 | 0 | 0 | 1.672 | 0.010 | 0.027 | 0.492 | 1.937 |
| `density-1000-rovqet-s43` | COMPLETE | PASS | 1000/1000 | 50 | 50/0/0/0 | 250 | 250 | 0 | 0 | 0 | 1.784 | 0.041 | 0.615 | 0.822 | 2.252 |
| `density-1000-nats-s43` | COMPLETE | PASS | 1000/1000 | 50 | 0/50/0/0 | 250 | 250 | 0 | 0 | 0 | 2.139 | 0.012 | 0.026 | 0.538 | 2.491 |
| `density-1000-mqtt-s43` | COMPLETE | PASS | 1000/1000 | 50 | 0/50/0/0 | 250 | 250 | 0 | 0 | 0 | 4.607 | 0.070 | 0.190 | 0.731 | 4.913 |
| `density-4096-rovqet-s42` | COMPLETE | PASS | 4096/4096 | 50 | 50/0/0/0 | 250 | 250 | 0 | 0 | 0 | 2.661 | 0.036 | 0.541 | 0.654 | 3.161 |
| `density-4096-nats-s42` | COMPLETE | PASS | 4096/4096 | 50 | 0/50/0/0 | 250 | 250 | 0 | 0 | 0 | 1.591 | 0.012 | 0.023 | 0.497 | 2.028 |
| `density-4096-mqtt-s42` | COMPLETE | PASS | 4096/4096 | 50 | 0/50/0/0 | 250 | 250 | 0 | 0 | 0 | 1.052 | 0.086 | 0.178 | 0.674 | 1.600 |
| `density-4096-nats-s43` | COMPLETE | PASS | 4096/4096 | 50 | 0/50/0/0 | 250 | 250 | 0 | 0 | 0 | 1.951 | 0.011 | 0.021 | 0.539 | 2.322 |
| `density-4096-mqtt-s43` | COMPLETE | PASS | 4096/4096 | 50 | 0/50/0/0 | 250 | 250 | 0 | 0 | 0 | 2.976 | 0.083 | 0.207 | 0.669 | 3.258 |
| `density-4096-rovqet-s43` | COMPLETE | PASS | 4096/4096 | 50 | 50/0/0/0 | 250 | 250 | 0 | 0 | 0 | 1.349 | 0.042 | 0.451 | 0.613 | 1.907 |
| `fan-out-nats-s42` | COMPLETE | PASS | 101/101 | 20 | 0/20/0/0 | 2000 | 2000 | 0 | 0 | 0 | 1.572 | 0.012 | 0.009 | 1.613 | 2.974 |
| `fan-out-mqtt-s42` | COMPLETE | PASS | 101/101 | 20 | 0/20/0/0 | 2000 | 2000 | 0 | 0 | 0 | 1.032 | 0.125 | 0.172 | 4.556 | 5.229 |
| `fan-out-rovqet-s42` | COMPLETE | PASS | 101/101 | 20 | 20/0/0/0 | 2000 | 2000 | 0 | 0 | 0 | 2.140 | 0.052 | 0.775 | 3.586 | 5.371 |
| `fan-out-mqtt-s43` | COMPLETE | PASS | 101/101 | 20 | 0/20/0/0 | 2000 | 2000 | 0 | 0 | 0 | 1.018 | 0.084 | 0.145 | 4.127 | 4.893 |
| `fan-out-rovqet-s43` | COMPLETE | PASS | 101/101 | 20 | 20/0/0/0 | 2000 | 2000 | 0 | 0 | 0 | 1.257 | 0.036 | 0.422 | 3.779 | 4.293 |
| `fan-out-nats-s43` | COMPLETE | PASS | 101/101 | 20 | 0/20/0/0 | 2000 | 2000 | 0 | 0 | 0 | 1.857 | 0.009 | 0.008 | 4.112 | 5.242 |
| `scaling-mqtt-s42` | COMPLETE | PASS | 100/100 | 100 | 0/100/0/0 | 5000 | 5000 | 0 | 0 | 0 | 1.003 | 0.097 | 0.200 | 2.278 | 3.085 |
| `scaling-rovqet-s42` | COMPLETE | PASS | 100/100 | 100 | 100/0/0/0 | 5000 | 5000 | 0 | 0 | 0 | 1.445 | 0.052 | 0.752 | 2.111 | 3.127 |
| `scaling-nats-s42` | COMPLETE | PASS | 100/100 | 100 | 0/100/0/0 | 5000 | 5000 | 0 | 0 | 0 | 1.507 | 0.015 | 0.022 | 1.861 | 2.506 |
| `scaling-rovqet-s43` | COMPLETE | PASS | 100/100 | 100 | 100/0/0/0 | 5000 | 5000 | 0 | 0 | 0 | 1.719 | 0.047 | 0.539 | 2.053 | 3.517 |
| `scaling-nats-s43` | COMPLETE | PASS | 100/100 | 100 | 0/100/0/0 | 5000 | 5000 | 0 | 0 | 0 | 1.499 | 0.014 | 0.023 | 1.534 | 2.588 |
| `scaling-mqtt-s43` | COMPLETE | PASS | 100/100 | 100 | 0/100/0/0 | 5000 | 5000 | 0 | 0 | 0 | 1.014 | 0.089 | 0.220 | 2.250 | 2.947 |

Stage semantics: `t1_minus_t0_ns` is generator scheduling/queue lateness (t1 attempt start − t0 plan); `t2_minus_t1_ns` is the SDK logical send invocation boundary (after attempt start, immediately before socket write/enqueue); `ta_minus_t2_ns` is the publication outcome call latency including send/write and server admission where applicable; `tr_minus_t2_ns` is delivery after the send boundary (full payload received before digest processing); `tr_minus_t0_ns` is full plan-to-receipt latency; consumer ACK `tc` is N/A for all Q0 profiles because no consumer acknowledgement exists in this pilot. Publication outcome semantics are **not equivalent**: Rovqet `ADMITTED` is a server Q0 admission response, while NATS Core and Mosquitto QoS0 report `published_unconfirmed` (local client completion only). Their `ta_minus_t2_ns` is therefore not a broker ACK comparison.

## Per-profile/backend aggregate (per-run values; no percentile averaging)

| Profile | Backend | Runs/verdicts | Copies delivered (per run) | schedule p99 ms range | send p99 ms range | outcome p99 ms range | delivery p99 ms range | broker RSS max MiB | broker CPU mean % | gen/receiver CPU mean % | headroom gen/recv<=60% |
|---|---|---|---|---|---|---|---|---:|---:|---|---|
| `active` | rovqet | 2 (PASS, PASS) | 2000, 2000 | 1.408–1.432 | 0.038–0.041 | 0.489–0.540 | 0.783–0.867 | 6.27 | 7.947 | 1.16/1.73/6.65/6.65 | True/True, True/True |
| `active` | nats | 2 (PASS, PASS) | 2000, 2000 | 2.033–2.281 | 0.013–0.014 | 0.017–0.022 | 0.648–0.676 | 19.75 | 4.188 | 0.87/0.87/2.31/2.31 | True/True, True/True |
| `active` | mqtt | 2 (PASS, PASS) | 2000, 2000 | 1.015–1.056 | 0.062–0.067 | 0.170–0.183 | 0.764–0.891 | 4.21 | 1.637 | 1.64/1.36/6.28/6.55 | True/True, True/True |
| `density-1000` | rovqet | 2 (PASS, PASS) | 250, 250 | 1.784–2.498 | 0.041–0.047 | 0.615–0.747 | 0.751–0.822 | 15.92 | 0.756 | 0.09/0.09/0.71/0.71 | True/True, True/True |
| `density-1000` | nats | 2 (PASS, PASS) | 250, 250 | 1.672–2.139 | 0.010–0.012 | 0.026–0.027 | 0.492–0.538 | 87.83 | 3.417 | 0.09/0.18/0.62/0.62 | True/True, True/True |
| `density-1000` | mqtt | 2 (PASS, PASS) | 250, 250 | 0.961–4.607 | 0.070–0.102 | 0.190–0.201 | 0.569–0.731 | 4.98 | 0.044 | 0.26/0.26/0.88/0.87 | True/True, True/True |
| `density-4096` | rovqet | 2 (PASS, PASS) | 250, 250 | 1.349–2.661 | 0.036–0.042 | 0.451–0.541 | 0.613–0.654 | 47.04 | 1.771 | 0.18/0.18/1.59/1.68 | True/True, True/True |
| `density-4096` | nats | 2 (PASS, PASS) | 250, 250 | 1.591–1.951 | 0.011–0.012 | 0.021–0.023 | 0.497–0.539 | 259.99 | 7.531 | 0.09/0.09/0.89/1.60 | True/True, True/True |
| `density-4096` | mqtt | 2 (PASS, PASS) | 250, 250 | 1.052–2.976 | 0.083–0.086 | 0.178–0.207 | 0.669–0.674 | 7.47 | 0.131 | 0.26/0.26/1.93/1.92 | True/True, True/True |
| `fan-out` | rovqet | 2 (PASS, PASS) | 2000, 2000 | 1.257–2.140 | 0.036–0.052 | 0.422–0.775 | 3.586–3.779 | 7.11 | 5.161 | 0.00/0.30/4.86/4.86 | True/True, True/True |
| `fan-out` | nats | 2 (PASS, PASS) | 2000, 2000 | 1.572–1.857 | 0.009–0.012 | 0.008–0.009 | 1.613–4.112 | 26.46 | 3.091 | 0.29/0.00/1.47/1.77 | True/True, True/True |
| `fan-out` | mqtt | 2 (PASS, PASS) | 2000, 2000 | 1.018–1.032 | 0.084–0.125 | 0.145–0.172 | 4.127–4.556 | 4.22 | 1.393 | 0.28/0.28/5.29/5.29 | True/True, True/True |
| `scaling` | rovqet | 2 (PASS, PASS) | 5000, 5000 | 1.445–1.719 | 0.047–0.052 | 0.539–0.752 | 2.053–2.111 | 7.27 | 7.577 | 0.46/0.47/6.93/6.83 | True/True, True/True |
| `scaling` | nats | 2 (PASS, PASS) | 5000, 5000 | 1.499–1.507 | 0.014–0.015 | 0.022–0.023 | 1.534–1.861 | 26.72 | 3.510 | 0.31/0.46/2.51/2.48 | True/True, True/True |
| `scaling` | mqtt | 2 (PASS, PASS) | 5000, 5000 | 1.003–1.014 | 0.089–0.097 | 0.200–0.220 | 2.250–2.278 | 4.19 | 1.575 | 0.60/0.60/7.64/7.81 | True/True, True/True |
| `sparse` | rovqet | 2 (PASS, PASS) | 1000, 1000 | 1.751–2.194 | 0.037–0.040 | 0.731–0.766 | 0.836–0.991 | 16.20 | 1.678 | 0.44/0.27/1.41/1.41 | True/True, True/True |
| `sparse` | nats | 2 (PASS, PASS) | 1000, 1000 | 1.851–1.896 | 0.012–0.013 | 0.026–0.028 | 0.860–0.987 | 91.90 | 4.234 | 0.35/0.35/0.88/0.89 | True/True, True/True |
| `sparse` | mqtt | 2 (PASS, PASS) | 1000, 1000 | 1.026–1.027 | 0.089–0.100 | 0.167–0.168 | 0.741–0.829 | 5.05 | 0.303 | 0.35/0.43/1.99/2.08 | True/True, True/True |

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

| Density pair backend/seed | Broker RSS 1000 MiB | Broker RSS 4096 MiB | Δ RSS B/session | Broker FD 1000 | Broker FD 4096 | Receiver RSS 1000 MiB | Receiver RSS 4096 MiB |
|---|---:|---:|---:|---:|---:|---:|---:|
| rovqet s42 | 15.59 | 47.04 | 10651.5 | 1010 | 4106 | 33.88 | 35.55 |
| rovqet s43 | 15.92 | 46.87 | 10480.8 | 1010 | 4106 | 33.63 | 35.96 |
| nats s42 | 87.83 | 254.88 | 56578.0 | 1008 | 4104 | 54.28 | 118.89 |
| nats s43 | 85.70 | 259.99 | 59029.5 | 1008 | 4104 | 54.38 | 119.15 |
| mqtt s42 | 4.83 | 7.47 | 895.7 | 1006 | 4102 | 49.77 | 151.00 |
| mqtt s43 | 4.98 | 7.38 | 812.3 | 1006 | 4102 | 49.48 | 154.97 |

Generator/receiver CPU headroom is reported against 60% of one logical core per process; NIC headroom/utilization and exclusive attribution remain **UNKNOWN** because the accessible rig is loopback with shared namespaces. No H1/PERF claim is made.

## Broker-native counters (not the independent oracle)

These are broker-reported counters retained for context; the independent raw journals are authoritative. Mosquitto 2.0.22 reports no native per-message admission/drop counters in this config, recorded explicitly as UNKNOWN.

| Run | Broker status | Retained key counters |
|---|---|---|
| `active-rovqet-s42` | AVAILABLE | offered=200, admitted=200, rejected=0, dropped_overflow=0, dropped_expired=0, dropped_unsubscribed=0, dropped_closed=0, dropped_shutdown_ingress=0, egress_rejected=0, flow_rejected=0, delivered=2000, delivered_bytes=636000, overload_transitions=0 |
| `active-nats-s42` | UNAVAILABLE | NATS monitoring endpoint unavailable; raw /connz samples=4 max_connections=20 max_distinct_client_ids=20 authorized_users=['rovqet'] |
| `active-mqtt-s42` | UNAVAILABLE | Mosquitto 2.0.22 has no native per-message admission/drop counters exposed by this config; independent raw receipts and broker socket samples are used. No broker summary counter is trusted as the oracle. |
| `active-nats-s43` | UNAVAILABLE | NATS monitoring endpoint unavailable; raw /connz samples=4 max_connections=20 max_distinct_client_ids=20 authorized_users=['rovqet'] |
| `active-mqtt-s43` | UNAVAILABLE | Mosquitto 2.0.22 has no native per-message admission/drop counters exposed by this config; independent raw receipts and broker socket samples are used. No broker summary counter is trusted as the oracle. |
| `active-rovqet-s43` | AVAILABLE | offered=200, admitted=200, rejected=0, dropped_overflow=0, dropped_expired=0, dropped_unsubscribed=0, dropped_closed=0, dropped_shutdown_ingress=0, egress_rejected=0, flow_rejected=0, delivered=2000, delivered_bytes=636000, overload_transitions=0 |
| `sparse-nats-s42` | UNAVAILABLE | NATS monitoring endpoint unavailable; raw /connz samples=13 max_connections=1000 max_distinct_client_ids=1000 authorized_users=['rovqet'] |
| `sparse-mqtt-s42` | UNAVAILABLE | Mosquitto 2.0.22 has no native per-message admission/drop counters exposed by this config; independent raw receipts and broker socket samples are used. No broker summary counter is trusted as the oracle. |
| `sparse-rovqet-s42` | AVAILABLE | offered=100, admitted=100, rejected=0, dropped_overflow=0, dropped_expired=0, dropped_unsubscribed=0, dropped_closed=0, dropped_shutdown_ingress=0, egress_rejected=0, flow_rejected=0, delivered=1000, delivered_bytes=318000, overload_transitions=0 |
| `sparse-mqtt-s43` | UNAVAILABLE | Mosquitto 2.0.22 has no native per-message admission/drop counters exposed by this config; independent raw receipts and broker socket samples are used. No broker summary counter is trusted as the oracle. |
| `sparse-rovqet-s43` | AVAILABLE | offered=100, admitted=100, rejected=0, dropped_overflow=0, dropped_expired=0, dropped_unsubscribed=0, dropped_closed=0, dropped_shutdown_ingress=0, egress_rejected=0, flow_rejected=0, delivered=1000, delivered_bytes=318000, overload_transitions=0 |
| `sparse-nats-s43` | UNAVAILABLE | NATS monitoring endpoint unavailable; raw /connz samples=13 max_connections=1000 max_distinct_client_ids=1000 authorized_users=['rovqet'] |
| `density-1000-mqtt-s42` | UNAVAILABLE | Mosquitto 2.0.22 has no native per-message admission/drop counters exposed by this config; independent raw receipts and broker socket samples are used. No broker summary counter is trusted as the oracle. |
| `density-1000-rovqet-s42` | AVAILABLE | offered=50, admitted=50, rejected=0, dropped_overflow=0, dropped_expired=0, dropped_unsubscribed=0, dropped_closed=0, dropped_shutdown_ingress=0, egress_rejected=0, flow_rejected=0, delivered=250, delivered_bytes=79500, overload_transitions=0 |
| `density-1000-nats-s42` | UNAVAILABLE | NATS monitoring endpoint unavailable; raw /connz samples=13 max_connections=1000 max_distinct_client_ids=1000 authorized_users=['rovqet'] |
| `density-1000-rovqet-s43` | AVAILABLE | offered=50, admitted=50, rejected=0, dropped_overflow=0, dropped_expired=0, dropped_unsubscribed=0, dropped_closed=0, dropped_shutdown_ingress=0, egress_rejected=0, flow_rejected=0, delivered=250, delivered_bytes=79500, overload_transitions=0 |
| `density-1000-nats-s43` | UNAVAILABLE | NATS monitoring endpoint unavailable; raw /connz samples=13 max_connections=1000 max_distinct_client_ids=1000 authorized_users=['rovqet'] |
| `density-1000-mqtt-s43` | UNAVAILABLE | Mosquitto 2.0.22 has no native per-message admission/drop counters exposed by this config; independent raw receipts and broker socket samples are used. No broker summary counter is trusted as the oracle. |
| `density-4096-rovqet-s42` | AVAILABLE | offered=50, admitted=50, rejected=0, dropped_overflow=0, dropped_expired=0, dropped_unsubscribed=0, dropped_closed=0, dropped_shutdown_ingress=0, egress_rejected=0, flow_rejected=0, delivered=250, delivered_bytes=79500, overload_transitions=0 |
| `density-4096-nats-s42` | UNAVAILABLE | NATS monitoring endpoint unavailable; raw /connz samples=14 max_connections=4096 max_distinct_client_ids=4096 authorized_users=['rovqet'] |
| `density-4096-mqtt-s42` | UNAVAILABLE | Mosquitto 2.0.22 has no native per-message admission/drop counters exposed by this config; independent raw receipts and broker socket samples are used. No broker summary counter is trusted as the oracle. |
| `density-4096-nats-s43` | UNAVAILABLE | NATS monitoring endpoint unavailable; raw /connz samples=13 max_connections=4096 max_distinct_client_ids=4096 authorized_users=['rovqet'] |
| `density-4096-mqtt-s43` | UNAVAILABLE | Mosquitto 2.0.22 has no native per-message admission/drop counters exposed by this config; independent raw receipts and broker socket samples are used. No broker summary counter is trusted as the oracle. |
| `density-4096-rovqet-s43` | AVAILABLE | offered=50, admitted=50, rejected=0, dropped_overflow=0, dropped_expired=0, dropped_unsubscribed=0, dropped_closed=0, dropped_shutdown_ingress=0, egress_rejected=0, flow_rejected=0, delivered=250, delivered_bytes=79500, overload_transitions=0 |
| `fan-out-nats-s42` | UNAVAILABLE | NATS monitoring endpoint unavailable; raw /connz samples=4 max_connections=101 max_distinct_client_ids=101 authorized_users=['rovqet'] |
| `fan-out-mqtt-s42` | UNAVAILABLE | Mosquitto 2.0.22 has no native per-message admission/drop counters exposed by this config; independent raw receipts and broker socket samples are used. No broker summary counter is trusted as the oracle. |
| `fan-out-rovqet-s42` | AVAILABLE | offered=20, admitted=20, rejected=0, dropped_overflow=0, dropped_expired=0, dropped_unsubscribed=0, dropped_closed=0, dropped_shutdown_ingress=0, egress_rejected=0, flow_rejected=0, delivered=2000, delivered_bytes=636000, overload_transitions=0 |
| `fan-out-mqtt-s43` | UNAVAILABLE | Mosquitto 2.0.22 has no native per-message admission/drop counters exposed by this config; independent raw receipts and broker socket samples are used. No broker summary counter is trusted as the oracle. |
| `fan-out-rovqet-s43` | AVAILABLE | offered=20, admitted=20, rejected=0, dropped_overflow=0, dropped_expired=0, dropped_unsubscribed=0, dropped_closed=0, dropped_shutdown_ingress=0, egress_rejected=0, flow_rejected=0, delivered=2000, delivered_bytes=636000, overload_transitions=0 |
| `fan-out-nats-s43` | UNAVAILABLE | NATS monitoring endpoint unavailable; raw /connz samples=4 max_connections=101 max_distinct_client_ids=101 authorized_users=['rovqet'] |
| `scaling-mqtt-s42` | UNAVAILABLE | Mosquitto 2.0.22 has no native per-message admission/drop counters exposed by this config; independent raw receipts and broker socket samples are used. No broker summary counter is trusted as the oracle. |
| `scaling-rovqet-s42` | AVAILABLE | offered=100, admitted=100, rejected=0, dropped_overflow=0, dropped_expired=0, dropped_unsubscribed=0, dropped_closed=0, dropped_shutdown_ingress=0, egress_rejected=0, flow_rejected=0, delivered=5000, delivered_bytes=1590000, overload_transitions=0 |
| `scaling-nats-s42` | UNAVAILABLE | NATS monitoring endpoint unavailable; raw /connz samples=7 max_connections=100 max_distinct_client_ids=100 authorized_users=['rovqet'] |
| `scaling-rovqet-s43` | AVAILABLE | offered=100, admitted=100, rejected=0, dropped_overflow=0, dropped_expired=0, dropped_unsubscribed=0, dropped_closed=0, dropped_shutdown_ingress=0, egress_rejected=0, flow_rejected=0, delivered=5000, delivered_bytes=1590000, overload_transitions=0 |
| `scaling-nats-s43` | UNAVAILABLE | NATS monitoring endpoint unavailable; raw /connz samples=7 max_connections=100 max_distinct_client_ids=100 authorized_users=['rovqet'] |
| `scaling-mqtt-s43` | UNAVAILABLE | Mosquitto 2.0.22 has no native per-message admission/drop counters exposed by this config; independent raw receipts and broker socket samples are used. No broker summary counter is trusted as the oracle. |

Session validation: every run counts actual authenticated connection events (publishers, real subscribed recipients and idle sessions), verifies NATS server-issued distinct client IDs and Rovqet server principals, and verifies hold-sample retention equals the requested session set; raw `*.sessions.jsonl` files retain every connection identity.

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
- Source commit: `1da66dd6690daf00481fed0815a4159bbe1e9551` (tracked clean: True).
- Planned runs: 36; complete: 36; checks: {"all_oracle_verdicts_pass": true, "all_runs_complete": true, "every_planned_run_present": true, "held_out_validation_points_run": false, "python_rust_raw_recompute_matches": true, "srv0_historical_numbers_pooled": false}.

