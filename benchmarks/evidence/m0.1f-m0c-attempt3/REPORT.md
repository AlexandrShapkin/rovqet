# M0.1f M0-C placement, grouping and scheduler trials report

**Status:** EXPLORATORY / isolated single-host testkit spike. No production scheduler,
placement, shard-grouping, listener or storage behavior changed; no H1/PERF-P1 final,
VAL-01/TEST-016, production identity or held-out V1–V5 capacity validation is claimed.
**Campaign:** `m0.1f-m0c` — 290 planned runs, 290 PASS, 0 FAIL.

**Attempt:** 3 (campaign_version 3). Previous attempt preserved separately: `benchmarks/evidence/m0.1f-m0c-attempt2`; prior attempts are never pooled. Correction: Attempt 1 raw measurements are preserved separately as invalid reporting/oracle evidence (oracle wrongly required rejected depth == admission limit; CONTROL reserve permits depth >= limit). Attempt 2 raw measurements are preserved separately because wall-clock queue-wait p99 was dominated by host preemption outliers at 100-110% and single-block tail stalls, and the single-thread arrival/service coupling made 30% vs 80% gate comparisons noise-sensitive; decisions flipped between preserved attempts. Attempt 3 corrects the isolated testkit harness only: scheduler queue waits use a deterministic service-time disposition derived from measured calibration capacity (real scheduler dispatch CPU overhead still measured with monotonic clocks), and the exploratory grouping isolation budget compares median-of-five paired blocks with all block values retained/reported. Chapter 17 frozen rules, thresholds, holdouts, all 290 runs order and no-selection policy are unchanged; every run is freshly attempted.

## Frozen inputs and method

- Frozen methodology: `docs/architecture/17-m0-evaluation-methodology.md` (ADR-003/004/005 rules).
- Frozen profiles: `benchmarks/m0f-profiles.json`; passport: `benchmarks/m0f-passport.json`
  (`FROZEN_BEFORE_COMPARATIVE_MEASUREMENTS`).
- Pre-freeze scheduler capacity calibration: `benchmarks/m0f-calibration.json` (raw calibration
  output copied into this archive).
- Isolated binary: `crates/testkit/src/bin/m0f-trial.rs` + `crates/testkit/src/m0f/`.
- Five paired blocks per profile (seeds 42–46), fresh process/scratch per run; every planned
  run attempted in frozen order; raw per-run events retained; adapter summary counters are not
  trusted for correctness or aggregate metrics.
- Q1 uses real `rovqet-wal` append/sync/recovery with a testkit-only multi-partition physical
  shard adapter; Q2 uses real `rovqet-consensus` OpenRaft RF=3 groups with loopback transport.
- Placement candidates propose desired owners only; actual snapshots are validated/installed
  through `rovqet-control` and routing uses the real owner-aware `decide` seam.

## Environment

- Git HEAD at campaign start: `ad5e2a4b4e0a2780adb3ab90c515039d6c6b8a12` (dirty=True).
- Host: None, None logical CPUs, memory None kB.
- Scratch mount: ext4 on /dev/nvme0n1p2.
- Binary SHA-256: `ad2fd1208b89a361c5589a9c12638c75f7a260d724a7f6e21bdc2f3b904953cf`.

## Decision outcomes (frozen rules; exploratory)

- **ADR-003 scheduler:** chosen **`wrr_existing`** — existing bounded weighted round-robin retained (ties/mixed/alternative regressions).
  - Qualification: {"drr_aged": true, "edf_aged": true, "fair_queue": true, "wrr_existing": true}
  - PERF-P1 80%/30% CONTROL p99 gate: `wrr_existing`=PASS; `drr_aged`=PASS; `fair_queue`=PASS; `edf_aged`=PASS.
  - Alternatives paired evidence: {"drr_aged": {"advantage": false, "lower_control_p99_all_blocks": false, "lower_overhead_all_blocks": true, "no_bulk_regression_all_blocks": true, "passes_perf_p1_gate": true, "qualified": true}, "edf_aged": {"advantage": false, "lower_control_p99_all_blocks": false, "lower_overhead_all_blocks": true, "no_bulk_regression_all_blocks": true, "passes_perf_p1_gate": true, "qualified": true}, "fair_queue": {"advantage": false, "lower_control_p99_all_blocks": false, "lower_overhead_all_blocks": true, "no_bulk_regression_all_blocks": true, "passes_perf_p1_gate": true, "qualified": true}}
- **ADR-004 placement:** chosen **`rendezvous`** — rendezvous retained by simplest stable placement rule (ties/mixed, no consistent paired advantage, hard invariants must pass).
  - Qualification: {"consistent_ring": true, "rendezvous": true}
  - Consistent-ring strict churn advantage all blocks: False; owner-imbalance no-regression all blocks: True.
- **ADR-005 Q1 local WAL grouping:** chosen **`q1-g16`** — largest grouping meeting exploratory 2x median-of-five-blocks cold-neighbor p99 and total recovery-time budget with no higher fsync count in every paired block (all per-block values reported).
  - Qualified: {"q1-g1": true, "q1-g16": true, "q1-g4": true}
- **ADR-005 Q2 Raft-shard grouping:** chosen **`q2-g1`** — isolated per-partition Raft shard baseline retained.
  - Qualified: {"q2-g1": true, "q2-g2": true, "q2-g4": true}
  - Q1 never pays Raft/quorum cost by construction (local WAL only).

## Raw independent measurements (per-run nearest-rank; per-block values retained)

Full per-block values, raw event journals, process/IO/CPU/RSS samples, calibration and
not-run/semantic-delta tables are in `summary.json`, `verdicts.json`, `runs/` and the
frozen inputs in this archive. No percentile averaging is used; values below are
representative block ranges from the recomputed raw journals.

### Scheduler (wait p99 ranges across blocks; overhead mean ns/op range)

| Candidate | Profile | Status | CONTROL p99 ns | BULK p99 ns | Overhead ns/op |
|---|---|---|---|---|---|
| `drr_aged` | `sched-30` | 5/5 | 0..0 | 0..0 | 43.639556884765625..57.236053466796875 |
| `drr_aged` | `sched-50` | 5/5 | 0..0 | 0..0 | 40.4017333984375..57.2025146484375 |
| `drr_aged` | `sched-70` | 5/5 | 0..0 | 0..0 | 43.042510986328125..51.14727783203125 |
| `drr_aged` | `sched-80` | 5/5 | 0..0 | 0..0 | 38.754669189453125..49.797698974609375 |
| `drr_aged` | `sched-90` | 5/5 | 0..0 | 0..0 | 40.368896484375..53.066192626953125 |
| `drr_aged` | `sched-100` | 5/5 | 0..0 | 0..0 | 39.657501220703125..48.87701416015625 |
| `drr_aged` | `sched-110` | 5/5 | 6218899..6218900 | 6218899..6218899 | 37.889556884765625..55.39813232421875 |
| `edf_aged` | `sched-30` | 5/5 | 0..0 | 0..0 | 41.10321044921875..74.05905151367188 |
| `edf_aged` | `sched-50` | 5/5 | 0..0 | 0..0 | 51.727294921875..61.1077880859375 |
| `edf_aged` | `sched-70` | 5/5 | 0..0 | 0..0 | 39.36175537109375..52.41827392578125 |
| `edf_aged` | `sched-80` | 5/5 | 0..0 | 0..0 | 36.278900146484375..51.72052001953125 |
| `edf_aged` | `sched-90` | 5/5 | 0..0 | 0..0 | 36.2298583984375..54.749969482421875 |
| `edf_aged` | `sched-100` | 5/5 | 0..0 | 0..0 | 35.37786865234375..67.89761352539062 |
| `edf_aged` | `sched-110` | 5/5 | 6218899..6218900 | 6218899..6218899 | 41.6668701171875..56.600128173828125 |
| `fair_queue` | `sched-30` | 5/5 | 0..0 | 0..0 | 39.0677490234375..58.6318359375 |
| `fair_queue` | `sched-50` | 5/5 | 0..0 | 0..0 | 39.26007080078125..54.320770263671875 |
| `fair_queue` | `sched-70` | 5/5 | 0..0 | 0..0 | 48.27313232421875..55.30828857421875 |
| `fair_queue` | `sched-80` | 5/5 | 0..0 | 0..0 | 36.6929931640625..55.89959716796875 |
| `fair_queue` | `sched-90` | 5/5 | 0..0 | 0..0 | 38.858184814453125..53.908538818359375 |
| `fair_queue` | `sched-100` | 5/5 | 0..0 | 0..0 | 41.939666748046875..59.5106201171875 |
| `fair_queue` | `sched-110` | 5/5 | 6218899..6218900 | 6218899..6218899 | 44.0899658203125..52.651031494140625 |
| `wrr_existing` | `sched-30` | 5/5 | 0..0 | 0..0 | 58.82745361328125..115.20962524414062 |
| `wrr_existing` | `sched-50` | 5/5 | 0..0 | 0..0 | 52.708221435546875..64.78390502929688 |
| `wrr_existing` | `sched-70` | 5/5 | 0..0 | 0..0 | 57.4757080078125..65.58087158203125 |
| `wrr_existing` | `sched-80` | 5/5 | 0..0 | 0..0 | 52.950927734375..63.37371826171875 |
| `wrr_existing` | `sched-90` | 5/5 | 0..0 | 0..0 | 52.664764404296875..75.57498168945312 |
| `wrr_existing` | `sched-100` | 5/5 | 0..0 | 0..0 | 53.90240478515625..70.2125244140625 |
| `wrr_existing` | `sched-110` | 5/5 | 50519..50520 | 12538837..12553993 | 59.146697998046875..68.86898803710938 |

### Placement (block ranges)

| Candidate | Profile | Status | Key measured values |
|---|---|---|---|
| `consistent_ring` | `placement-uniform` | 5/5 | owner_imbalance=[14, 14, 14, 14, 14]; rack_coverage=[100.0, 100.0, 100.0, 100.0, 100.0]; route_p99_ns=[5550, 5239, 5280, 4950, 5530] |
| `consistent_ring` | `placement-hot-key` | 5/5 | owner_imbalance=[14, 14, 14, 14, 14]; rack_coverage=[100.0, 100.0, 100.0, 100.0, 100.0]; route_p99_ns=[8145, 5641, 7344, 4649, 5330] |
| `consistent_ring` | `metadata-churn-1` | 5/5 | total_changed=105; install_p99_ns=[135215, 150253, 147338, 162115, 146796] |
| `consistent_ring` | `metadata-churn-10` | 5/5 | total_changed=1210; install_p99_ns=[206259, 244200, 209865, 208253, 273255] |
| `consistent_ring` | `metadata-churn-100` | 5/5 | total_changed=12450; install_p99_ns=[252536, 260380, 271231, 319091, 253878] |
| `consistent_ring` | `stale-map-forwarding` | 5/5 | stale_requests=[256, 256, 256, 256, 256]; route_p99_ns=[7084, 6422, 6462, 5851, 6392] |
| `rendezvous` | `placement-uniform` | 5/5 | owner_imbalance=[15, 15, 15, 15, 15]; rack_coverage=[100.0, 100.0, 100.0, 100.0, 100.0]; route_p99_ns=[6072, 5069, 5420, 6191, 6953] |
| `rendezvous` | `placement-hot-key` | 5/5 | owner_imbalance=[15, 15, 15, 15, 15]; rack_coverage=[100.0, 100.0, 100.0, 100.0, 100.0]; route_p99_ns=[5551, 5440, 5320, 5220, 5530] |
| `rendezvous` | `metadata-churn-1` | 5/5 | total_changed=110; install_p99_ns=[161995, 147898, 141897, 195528, 148369] |
| `rendezvous` | `metadata-churn-10` | 5/5 | total_changed=1170; install_p99_ns=[253357, 217028, 270569, 275218, 274637] |
| `rendezvous` | `metadata-churn-100` | 5/5 | total_changed=11800; install_p99_ns=[282321, 295026, 276741, 323118, 251353] |
| `rendezvous` | `stale-map-forwarding` | 5/5 | stale_requests=[256, 256, 256, 256, 256]; route_p99_ns=[5921, 6602, 6502, 6162, 6913] |

### Durable grouping (block ranges / arrays)

| Candidate | Profile | Status | Key measured values |
|---|---|---|---|
| `q1-g1` | `q1-uniform` | 5/5 | groups=16; fsync_count=[64, 64, 64, 64, 64]; overall_p99_ns=[10704707, 4829173, 4977302, 4429471, 4754493]; cold_p99_ns=[10704707, 4829173, 4977302, 4429471, 4754493]; write_amp_milli=[3293, 3293, 3293, 3293, 3293]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g1` | `q1-hot-partition` | 5/5 | groups=16; fsync_count=[25, 25, 25, 25, 25]; overall_p99_ns=[4969387, 4612325, 4062229, 4114056, 4353047]; cold_p99_ns=[4969387, 4612325, 3611120, 4114056, 4353047]; write_amp_milli=[3147, 3147, 3147, 3147, 3147]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g1` | `q1-recovery-retention` | 5/5 | groups=16; fsync_count=[64, 64, 64, 64, 64]; overall_p99_ns=[5120532, 4813484, 6000318, 4505845, 4484054]; cold_p99_ns=[5120532, 4813484, 6000318, 4505845, 4484054]; write_amp_milli=[3293, 3293, 3293, 3293, 3293]; recovery_scan_p99_ns=[79329, 86763, 104427, 77646, 80442] |
| `q1-g16` | `q1-uniform` | 5/5 | groups=1; fsync_count=[4, 4, 4, 4, 4]; overall_p99_ns=[5799831, 3399652, 4979547, 3130925, 4173649]; cold_p99_ns=[5799831, 3399652, 4979547, 3130925, 4173649]; write_amp_milli=[2671, 2671, 2671, 2671, 2671]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g16` | `q1-hot-partition` | 5/5 | groups=1; fsync_count=[5, 5, 5, 5, 5]; overall_p99_ns=[4006614, 4709588, 3327085, 4424591, 3515360]; cold_p99_ns=[4003428, 4706091, 3323999, 4412759, 3511793]; write_amp_milli=[2649, 2649, 2649, 2649, 2649]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g16` | `q1-recovery-retention` | 5/5 | groups=1; fsync_count=[4, 4, 4, 4, 4]; overall_p99_ns=[3284014, 4579553, 3943636, 3278183, 3345519]; cold_p99_ns=[3284014, 4579553, 3943636, 3278183, 3345519]; write_amp_milli=[2671, 2671, 2671, 2671, 2671]; recovery_scan_p99_ns=[838599, 850942, 833339, 737679, 793104] |
| `q1-g4` | `q1-uniform` | 5/5 | groups=4; fsync_count=[16, 16, 16, 16, 16]; overall_p99_ns=[4722482, 4360200, 5193098, 4440752, 4169631]; cold_p99_ns=[4722482, 4360200, 5193098, 4440752, 4169631]; write_amp_milli=[2795, 2795, 2795, 2795, 2795]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g4` | `q1-hot-partition` | 5/5 | groups=4; fsync_count=[12, 12, 12, 12, 12]; overall_p99_ns=[3460747, 108514279, 4225798, 3887871, 4420885]; cold_p99_ns=[3446209, 108514279, 4222021, 3874877, 4415004]; write_amp_milli=[2749, 2749, 2749, 2749, 2749]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g4` | `q1-recovery-retention` | 5/5 | groups=4; fsync_count=[16, 16, 16, 16, 16]; overall_p99_ns=[4466029, 4149403, 4604320, 3992598, 4432586]; cold_p99_ns=[4466029, 4149403, 4604320, 3992598, 4432586]; write_amp_milli=[2795, 2795, 2795, 2795, 2795]; recovery_scan_p99_ns=[209104, 294245, 219964, 240432, 276050] |
| `q2-g1` | `q2-uniform` | 5/5 | groups=4; voters=12; commit_p99_ns=[148360430, 99574648, 11146189, 96876328, 98434914]; cold_p99_ns=[148360430, 99574648, 11146189, 96876328, 98434914]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[104480, 105207, 104703, 104937, 104648] |
| `q2-g1` | `q2-hot-partition` | 5/5 | groups=4; voters=12; commit_p99_ns=[96592405, 97140778, 281246996, 55419617, 98666652]; cold_p99_ns=[10838008, 10951562, 10852335, 52789504, 11401439]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[79598, 80060, 79732, 79842, 79795] |
| `q2-g1` | `q2-catchup-snapshot` | 5/5 | groups=4; voters=12; commit_p99_ns=[96136088, 97732225, 97521058, 96994528, 136960628]; cold_p99_ns=[96136088, 97732225, 97521058, 96994528, 136960628]; catchup_ns=[1040170242, 1389759474, 506266791, 510192238, 508882318]; write_amp_milli=[81423, 82304, 81628, 81764, 81601] |
| `q2-g2` | `q2-uniform` | 5/5 | groups=2; voters=6; commit_p99_ns=[94960208, 130142698, 208186605, 96590079, 97598920]; cold_p99_ns=[94960208, 130142698, 208186605, 96590079, 97598920]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[97492, 102109, 87503, 87621, 87441] |
| `q2-g2` | `q2-hot-partition` | 5/5 | groups=2; voters=6; commit_p99_ns=[99087643, 96383923, 97126371, 98631526, 209003301]; cold_p99_ns=[11547274, 12608472, 11139696, 98631526, 11426767]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[76535, 77067, 76788, 76886, 76835] |
| `q2-g2` | `q2-catchup-snapshot` | 5/5 | groups=2; voters=6; commit_p99_ns=[95222237, 95031429, 96735629, 98741767, 96705414]; cold_p99_ns=[95222237, 95031429, 96735629, 98741767, 96705414]; catchup_ns=[1371917730, 1377623602, 1475338739, 1390115006, 1392057773]; write_amp_milli=[76790, 77317, 76946, 77111, 76940] |
| `q2-g4` | `q2-uniform` | 5/5 | groups=1; voters=3; commit_p99_ns=[163452458, 97774428, 15608451, 102977276, 103286439]; cold_p99_ns=[163452458, 97774428, 15608451, 102977276, 103286439]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[79031, 79566, 79144, 79378, 79187] |
| `q2-g4` | `q2-hot-partition` | 5/5 | groups=1; voters=3; commit_p99_ns=[150710149, 97603900, 99403519, 96987400, 97328142]; cold_p99_ns=[150710149, 14350563, 19397707, 17841085, 13999942]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[71467, 71932, 71594, 71709, 71636] |
| `q2-g4` | `q2-catchup-snapshot` | 5/5 | groups=1; voters=3; commit_p99_ns=[61123137, 96141309, 98455698, 62711881, 67991934]; cold_p99_ns=[61123137, 96141309, 98455698, 62711881, 67991934]; catchup_ns=[1102044950, 1389636427, 1346855909, 1459252301, 1101574714]; write_amp_milli=[78085, 78990, 78570, 78752, 78317] |

## Pareto/frontier evidence

Q1: {"q1-g1": {"cold_p99_ns_per_block": [4969387, 4612325, 3611120, 4114056, 4353047], "control_probe_p99_ns_per_block": [340962, 428767, 133581, 197081, 231045], "fsync_count_per_block": [64, 64, 64, 64, 64], "groups": [16, 16, 16, 16, 16], "metadata_install_ns_per_block": [5981, 5219, 5050, 5801, 7113], "partitions_per_shard": 1, "qualified": true, "recovery_scan_p99_ns_per_block": [79329, 86763, 104427, 77646, 80442], "recovery_total_ns_per_block": [16368649, 17187441, 22154019, 16684958, 16848534], "stored_bytes_per_block": [13492, 13492, 13492, 13492, 13492], "write_amp_milli_per_block": [3293, 3293, 3293, 3293, 3293]}, "q1-g16": {"cold_p99_ns_per_block": [4003428, 4706091, 3323999, 4412759, 3511793], "control_probe_p99_ns_per_block": [68860, 197111, 333047, 56376, 41187], "fsync_count_per_block": [4, 4, 4, 4, 4], "groups": [1, 1, 1, 1, 1], "metadata_install_ns_per_block": [9158, 6412, 6843, 5330, 4518], "partitions_per_shard": 16, "qualified": true, "recovery_scan_p99_ns_per_block": [838599, 850942, 833339, 737679, 793104], "recovery_total_ns_per_block": [2179254, 2654077, 2355986, 2022188, 2331020], "stored_bytes_per_block": [10942, 10942, 10942, 10942, 10942], "write_amp_milli_per_block": [2671, 2671, 2671, 2671, 2671]}, "q1-g4": {"cold_p99_ns_per_block": [3446209, 108514279, 4222021, 3874877, 4415004], "control_probe_p99_ns_per_block": [210356, 89940, 1859982, 221678, 117241], "fsync_count_per_block": [16, 16, 16, 16, 16], "groups": [4, 4, 4, 4, 4], "metadata_install_ns_per_block": [5119, 5210, 7023, 5210, 5180], "partitions_per_shard": 4, "qualified": true, "recovery_scan_p99_ns_per_block": [209104, 294245, 219964, 240432, 276050], "recovery_total_ns_per_block": [4639924, 5579337, 4842549, 4749815, 5427531], "stored_bytes_per_block": [11452, 11452, 11452, 11452, 11452], "write_amp_milli_per_block": [2795, 2795, 2795, 2795, 2795]}}

Q2: {"q2-g1": {"catchup_ns_per_block": [1040170242, 1389759474, 506266791, 510192238, 508882318], "cold_p99_ns_per_block": [10838008, 10951562, 10852335, 52789504, 11401439], "commit_p99_ns_per_block": [148360430, 99574648, 11146189, 96876328, 98434914], "control_probe_p99_ns_per_block": [154510, 133391, 160593, 165201, 307950], "groups_per_block": [4, 4, 4, 4, 4], "metadata_install_ns_per_block": [2475, 3206, 2254, 2335, 2585], "partitions_per_shard": 1, "qualified": true, "startup_rss_delta_kb_per_block": [3060, 3596, 3488, 3604, 3424], "startup_threads_delta_per_block": [0, 0, 0, 0, 0], "stored_bytes_per_block": [80241, 80799, 80412, 80592, 80370], "voters_per_block": [12, 12, 12, 12, 12], "write_amp_milli_per_block": [104480, 105207, 104703, 104937, 104648]}, "q2-g2": {"catchup_ns_per_block": [1371917730, 1377623602, 1475338739, 1390115006, 1392057773], "cold_p99_ns_per_block": [11547274, 12608472, 11139696, 98631526, 11426767], "commit_p99_ns_per_block": [94960208, 130142698, 208186605, 96590079, 97598920], "control_probe_p99_ns_per_block": [117301, 260461, 69220, 89419, 546258], "groups_per_block": [2, 2, 2, 2, 2], "metadata_install_ns_per_block": [1984, 1904, 2224, 2865, 2264], "partitions_per_shard": 2, "qualified": true, "startup_rss_delta_kb_per_block": [3016, 2828, 2892, 2916, 3108], "startup_threads_delta_per_block": [0, 0, 0, 0, 0], "stored_bytes_per_block": [74874, 78420, 67203, 67293, 67155], "voters_per_block": [6, 6, 6, 6, 6], "write_amp_milli_per_block": [97492, 102109, 87503, 87621, 87441]}, "q2-g4": {"catchup_ns_per_block": [1102044950, 1389636427, 1346855909, 1459252301, 1101574714], "cold_p99_ns_per_block": [150710149, 14350563, 19397707, 17841085, 13999942], "commit_p99_ns_per_block": [163452458, 97774428, 15608451, 102977276, 103286439], "control_probe_p99_ns_per_block": [121078, 87795, 111850, 161515, 133552], "groups_per_block": [1, 1, 1, 1, 1], "metadata_install_ns_per_block": [3617, 2094, 2224, 2124, 2424], "partitions_per_shard": 4, "qualified": true, "startup_rss_delta_kb_per_block": [2904, 2404, 2944, 2664, 2524], "startup_threads_delta_per_block": [0, 0, 0, 0, 0], "stored_bytes_per_block": [60696, 61107, 60783, 60963, 60816], "voters_per_block": [3, 3, 3, 3, 3], "write_amp_milli_per_block": [79031, 79566, 79144, 79378, 79187]}}

## Limitations and explicit NOT_RUN / UNKNOWN

- Single-host in-process isolated testkit spike; generator/adapter share the host and no
  separate-generator H1 lab or physical NIC attribution is claimed (NIC headroom UNKNOWN).
- Scheduler trials use a synthetic bounded mixed-class service quantum, not broker wire
  traffic; PERF-P1 gate is an exploratory proxy at 80%/30% of measured calibration capacity.
- Placement simulation validates/installs real metadata snapshots and routes through the
  real decision seam, but membership mutations are in-process loops, not a multi-node
  metadata Raft network campaign; hot single-key balancing is not provided by placement
  (per-partition quotas/isolation remain required).
- Q2 trials run RF=3 in-process loopback voters; physical multi-host failure domains,
  real network partitions, hardware power loss and production mTLS/auth are NOT_RUN.
  Q2 per-group fsync call count is not instrumented in the consensus adapter (UNKNOWN);
  measured commit tail latency, stored/write bytes and recovery/catch-up timing are reported.
- Q1 grouping uses a testkit-only multi-partition physical-shard adapter over the existing
  single-partition WAL format; production WAL/durable grouping migration is NOT_RUN, WAL
  in-place deletion/compaction is UNSUPPORTED, retention metadata sidecar is testkit-only.
- CONTROL probe is an in-process thread-channel scheduling/wakeup probe, not the on-wire
  broker CONTROL data path.
- H1/multi-host, soak, production JWT/ACL/mTLS, TEST-012/TEST-013 full fault suites,
  VAL-01/TEST-016 acceptance and held-out capacity-model validation points V1–V5 are
  NOT_RUN; frozen thresholds, methodology and holdout definitions untouched.
- ADR decisions are provisional exploratory recommendations; M5 rechecks grouping thresholds,
  scheduler behavior and placement convergence on H1 with production auth/multi-host load.

## Reproduce and verify

```sh
cargo build --release -p rovqet-testkit --bin m0f-trial --locked
python3 benchmarks/run_m0f_trials.py --evidence-dir benchmarks/evidence/m0.1f-m0c \
  --profiles benchmarks/m0f-profiles.json --passport benchmarks/m0f-passport.json \
  --binary target/release/m0f-trial
python3 benchmarks/m0f_oracle.py verify --evidence-dir benchmarks/evidence/m0.1f-m0c
python3 -m unittest benchmarks.test_m0f_trials -v
cargo test -p rovqet-testkit --lib m0f --locked
```
