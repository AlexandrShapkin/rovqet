# M0.1f M0-C placement, grouping and scheduler trials report

**Status:** EXPLORATORY / isolated single-host testkit spike. No production scheduler,
placement, shard-grouping, listener or storage behavior changed; no H1/PERF-P1 final,
VAL-01/TEST-016, production identity or held-out V1–V5 capacity validation is claimed.
**Campaign:** `m0.1f-m0c` — 290 planned runs, 290 PASS, 0 FAIL.

**Attempt:** 4 (campaign_version 4). Previous attempt preserved separately: `benchmarks/evidence/m0.1f-m0c-attempt3`; prior attempts are never pooled. Correction: Attempts 1-3 raw measurements are preserved separately and never pooled: attempt 1 had an oracle reporting defect (rejected depth == limit instead of >= limit with CONTROL reserve); attempt 2 wall-clock waits were dominated by host-preemption outliers; attempt 3 deterministic constant-gap arrivals produced zero queueing at 30-80% so queue waits were uninformative. Attempt 4 corrects only the isolated testkit scheduler trace model: seeded deterministic arrival gaps plus service time derived from measured calibration capacity, real dispatch CPU overhead still measured with monotonic clocks, and the CONTROL gate/selection compares CONTROL service latency (queue wait + one service quantum) with explicit no-regression checks at 100%/110% overload. Chapter 17 frozen rules/thresholds/holdouts, all 290 run order and no-selection policy are unchanged; every run is freshly attempted.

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
- Binary SHA-256: `65a8f587fa7478c42b8744f227941eac8e74bb6ffce7bf796985ed48cca4211a`.

## Decision outcomes (frozen rules; exploratory)

- **ADR-003 scheduler:** chosen **`wrr_existing`** — existing bounded weighted round-robin retained (ties/mixed/alternative regressions).
  - Qualification: {"drr_aged": true, "edf_aged": true, "fair_queue": true, "wrr_existing": true}
  - PERF-P1 80%/30% CONTROL p99 gate: `wrr_existing`=PASS; `drr_aged`=PASS; `fair_queue`=PASS; `edf_aged`=PASS.
  - Alternatives paired evidence: {"drr_aged": {"advantage": false, "lower_control_p99_all_blocks": false, "lower_overhead_all_blocks": true, "no_bulk_regression_all_blocks": true, "overload_control_no_regression_all_blocks": false, "passes_perf_p1_gate": true, "qualified": true}, "edf_aged": {"advantage": false, "lower_control_p99_all_blocks": false, "lower_overhead_all_blocks": true, "no_bulk_regression_all_blocks": true, "overload_control_no_regression_all_blocks": false, "passes_perf_p1_gate": true, "qualified": true}, "fair_queue": {"advantage": false, "lower_control_p99_all_blocks": false, "lower_overhead_all_blocks": true, "no_bulk_regression_all_blocks": true, "overload_control_no_regression_all_blocks": false, "passes_perf_p1_gate": true, "qualified": true}}
- **ADR-004 placement:** chosen **`rendezvous`** — rendezvous retained by simplest stable placement rule (ties/mixed, no consistent paired advantage, hard invariants must pass).
  - Qualification: {"consistent_ring": true, "rendezvous": true}
  - Consistent-ring strict churn advantage all blocks: False; owner-imbalance no-regression all blocks: True.
- **ADR-005 Q1 local WAL grouping:** chosen **`q1-g16`** — largest grouping meeting exploratory 2x median-of-five-blocks cold-neighbor p99 and total recovery-time budget with no higher fsync count in every paired block (all per-block values reported).
  - Qualified: {"q1-g1": true, "q1-g16": true, "q1-g4": true}
- **ADR-005 Q2 Raft-shard grouping:** chosen **`q2-g4`** — largest Q2 aggregation lowering shard/voter overhead while meeting exploratory 2x median-of-five-blocks cold/catch-up isolation budget and no startup RSS/thread median regression (all per-block values reported).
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
| `drr_aged` | `sched-30` | 5/5 | 0..0 | 0..0 | 39.86480712890625..59.895294189453125 |
| `drr_aged` | `sched-50` | 5/5 | 0..0 | 0..0 | 44.570648193359375..57.00341796875 |
| `drr_aged` | `sched-70` | 5/5 | 13636..35086 | 19533..26347 | 49.017822265625..60.781463623046875 |
| `drr_aged` | `sched-80` | 5/5 | 31410..46514 | 37701..61270 | 37.707763671875..52.155059814453125 |
| `drr_aged` | `sched-90` | 5/5 | 44806..50348 | 127791..169524 | 42.38916015625..86.19302368164062 |
| `drr_aged` | `sched-100` | 5/5 | 48382..50408 | 817198..1915063 | 41.564849853515625..58.5789794921875 |
| `drr_aged` | `sched-110` | 5/5 | 5646061..5651350 | 5650154..5650831 | 44.54278564453125..59.25140380859375 |
| `edf_aged` | `sched-30` | 5/5 | 0..0 | 0..0 | 45.2900390625..71.64337158203125 |
| `edf_aged` | `sched-50` | 5/5 | 0..0 | 0..0 | 51.399932861328125..72.43777465820312 |
| `edf_aged` | `sched-70` | 5/5 | 13636..35086 | 19533..26347 | 43.4384765625..69.6165771484375 |
| `edf_aged` | `sched-80` | 5/5 | 31410..46514 | 37701..87015 | 37.03692626953125..64.05853271484375 |
| `edf_aged` | `sched-90` | 5/5 | 44806..50348 | 132078..194634 | 40.86212158203125..61.77520751953125 |
| `edf_aged` | `sched-100` | 5/5 | 48382..50408 | 838776..1935224 | 38.509674072265625..57.9197998046875 |
| `edf_aged` | `sched-110` | 5/5 | 5646061..5651350 | 5650154..5650831 | 37.058380126953125..57.314361572265625 |
| `fair_queue` | `sched-30` | 5/5 | 0..0 | 0..0 | 37.009063720703125..55.7679443359375 |
| `fair_queue` | `sched-50` | 5/5 | 0..0 | 0..0 | 53.62359619140625..62.84112548828125 |
| `fair_queue` | `sched-70` | 5/5 | 13636..35086 | 19533..26347 | 44.83282470703125..65.45712280273438 |
| `fair_queue` | `sched-80` | 5/5 | 31410..46514 | 37701..87015 | 44.724151611328125..54.570526123046875 |
| `fair_queue` | `sched-90` | 5/5 | 44806..50348 | 132078..194634 | 40.585784912109375..62.82647705078125 |
| `fair_queue` | `sched-100` | 5/5 | 48382..50408 | 838776..1935224 | 37.687835693359375..61.46087646484375 |
| `fair_queue` | `sched-110` | 5/5 | 5646061..5651350 | 5650154..5650831 | 40.2066650390625..76.52285766601562 |
| `wrr_existing` | `sched-30` | 5/5 | 0..0 | 0..0 | 58.164031982421875..75.50131225585938 |
| `wrr_existing` | `sched-50` | 5/5 | 0..0 | 0..0 | 61.640411376953125..67.847412109375 |
| `wrr_existing` | `sched-70` | 5/5 | 13636..35086 | 19533..26347 | 63.30194091796875..95.78433227539062 |
| `wrr_existing` | `sched-80` | 5/5 | 31410..46514 | 37701..87015 | 51.57489013671875..82.16864013671875 |
| `wrr_existing` | `sched-90` | 5/5 | 44806..50348 | 132078..194634 | 56.310302734375..86.90078735351562 |
| `wrr_existing` | `sched-100` | 5/5 | 48382..50408 | 838776..1935224 | 55.796661376953125..67.35299682617188 |
| `wrr_existing` | `sched-110` | 5/5 | 48128..50098 | 11330276..11990483 | 58.648040771484375..65.62435913085938 |

### Placement (block ranges)

| Candidate | Profile | Status | Key measured values |
|---|---|---|---|
| `consistent_ring` | `placement-uniform` | 5/5 | owner_imbalance=[14, 14, 14, 14, 14]; rack_coverage=[100.0, 100.0, 100.0, 100.0, 100.0]; route_p99_ns=[6201, 6121, 6122, 8206, 7594] |
| `consistent_ring` | `placement-hot-key` | 5/5 | owner_imbalance=[14, 14, 14, 14, 14]; rack_coverage=[100.0, 100.0, 100.0, 100.0, 100.0]; route_p99_ns=[5520, 6692, 5260, 5540, 5771] |
| `consistent_ring` | `metadata-churn-1` | 5/5 | total_changed=105; install_p99_ns=[163368, 120486, 119365, 193505, 146216] |
| `consistent_ring` | `metadata-churn-10` | 5/5 | total_changed=1210; install_p99_ns=[198413, 190650, 228691, 230765, 233089] |
| `consistent_ring` | `metadata-churn-100` | 5/5 | total_changed=12450; install_p99_ns=[275118, 256654, 302240, 272954, 280939] |
| `consistent_ring` | `stale-map-forwarding` | 5/5 | stale_requests=[256, 256, 256, 256, 256]; route_p99_ns=[6913, 6613, 6993, 6121, 6362] |
| `rendezvous` | `placement-uniform` | 5/5 | owner_imbalance=[15, 15, 15, 15, 15]; rack_coverage=[100.0, 100.0, 100.0, 100.0, 100.0]; route_p99_ns=[5891, 5540, 6332, 5781, 6062] |
| `rendezvous` | `placement-hot-key` | 5/5 | owner_imbalance=[15, 15, 15, 15, 15]; rack_coverage=[100.0, 100.0, 100.0, 100.0, 100.0]; route_p99_ns=[5931, 5441, 5771, 6302, 6211] |
| `rendezvous` | `metadata-churn-1` | 5/5 | total_changed=110; install_p99_ns=[154581, 187944, 158058, 120217, 135956] |
| `rendezvous` | `metadata-churn-10` | 5/5 | total_changed=1170; install_p99_ns=[234182, 310365, 326245, 212490, 260510] |
| `rendezvous` | `metadata-churn-100` | 5/5 | total_changed=11800; install_p99_ns=[285828, 311457, 235664, 318880, 278104] |
| `rendezvous` | `stale-map-forwarding` | 5/5 | stale_requests=[256, 256, 256, 256, 256]; route_p99_ns=[6712, 5540, 6052, 5831, 5992] |

### Durable grouping (block ranges / arrays)

| Candidate | Profile | Status | Key measured values |
|---|---|---|---|
| `q1-g1` | `q1-uniform` | 5/5 | groups=16; fsync_count=[64, 64, 64, 64, 64]; overall_p99_ns=[4374720, 11281669, 4540201, 4626023, 4719499]; cold_p99_ns=[4374720, 11281669, 4540201, 4626023, 4719499]; write_amp_milli=[3293, 3293, 3293, 3293, 3293]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g1` | `q1-hot-partition` | 5/5 | groups=16; fsync_count=[25, 25, 25, 25, 25]; overall_p99_ns=[4382004, 4916560, 3874187, 6597046, 4324265]; cold_p99_ns=[4382004, 4916560, 3874187, 6597046, 4324265]; write_amp_milli=[3147, 3147, 3147, 3147, 3147]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g1` | `q1-recovery-retention` | 5/5 | groups=16; fsync_count=[64, 64, 64, 64, 64]; overall_p99_ns=[3991699, 4836550, 4463046, 4578754, 4223896]; cold_p99_ns=[3991699, 4836550, 4463046, 4578754, 4223896]; write_amp_milli=[3293, 3293, 3293, 3293, 3293]; recovery_scan_p99_ns=[140756, 94869, 91242, 112011, 81474] |
| `q1-g16` | `q1-uniform` | 5/5 | groups=1; fsync_count=[4, 4, 4, 4, 4]; overall_p99_ns=[3958396, 3370489, 3830986, 4188229, 3193866]; cold_p99_ns=[3958396, 3370489, 3830986, 4188229, 3193866]; write_amp_milli=[2671, 2671, 2671, 2671, 2671]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g16` | `q1-hot-partition` | 5/5 | groups=1; fsync_count=[5, 5, 5, 5, 5]; overall_p99_ns=[3158429, 4502089, 3637812, 3796490, 4180755]; cold_p99_ns=[3155474, 4497922, 3633353, 3792252, 4176697]; write_amp_milli=[2649, 2649, 2649, 2649, 2649]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g16` | `q1-recovery-retention` | 5/5 | groups=1; fsync_count=[4, 4, 4, 4, 4]; overall_p99_ns=[3269317, 4339974, 3344379, 3185831, 4253802]; cold_p99_ns=[3269317, 4339974, 3344379, 3185831, 4253802]; write_amp_milli=[2671, 2671, 2671, 2671, 2671]; recovery_scan_p99_ns=[959437, 1003961, 836416, 969476, 929260] |
| `q1-g4` | `q1-uniform` | 5/5 | groups=4; fsync_count=[16, 16, 16, 16, 16]; overall_p99_ns=[5208451, 4929595, 4032466, 4245466, 4969340]; cold_p99_ns=[5208451, 4929595, 4032466, 4245466, 4969340]; write_amp_milli=[2795, 2795, 2795, 2795, 2795]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g4` | `q1-hot-partition` | 5/5 | groups=4; fsync_count=[12, 12, 12, 12, 12]; overall_p99_ns=[4701225, 4186615, 4334654, 4421127, 3997139]; cold_p99_ns=[4697247, 4186615, 4330817, 4421127, 3665765]; write_amp_milli=[2749, 2749, 2749, 2749, 2749]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g4` | `q1-recovery-retention` | 5/5 | groups=4; fsync_count=[16, 16, 16, 16, 16]; overall_p99_ns=[4329004, 4712727, 4109591, 4116253, 4295190]; cold_p99_ns=[4329004, 4712727, 4109591, 4116253, 4295190]; write_amp_milli=[2795, 2795, 2795, 2795, 2795]; recovery_scan_p99_ns=[232007, 244200, 268636, 279917, 288703] |
| `q2-g1` | `q2-uniform` | 5/5 | groups=4; voters=12; commit_p99_ns=[98298708, 163663214, 148963918, 99351122, 98369132]; cold_p99_ns=[98298708, 163663214, 148963918, 99351122, 98369132]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[104421, 105207, 104757, 104859, 104734] |
| `q2-g1` | `q2-hot-partition` | 5/5 | groups=4; voters=12; commit_p99_ns=[96176201, 97030901, 97466603, 139523870, 95204592]; cold_p99_ns=[12206512, 10649779, 11204674, 139523870, 95204592]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[79575, 80008, 79757, 79851, 79795] |
| `q2-g1` | `q2-catchup-snapshot` | 5/5 | groups=4; voters=12; commit_p99_ns=[64125914, 147692908, 97444682, 141332247, 139593513]; cold_p99_ns=[64125914, 147692908, 97444682, 141332247, 139593513]; catchup_ns=[1288573682, 508615175, 1035037011, 1104893693, 1393437169]; write_amp_milli=[81772, 81973, 81628, 81781, 81933] |
| `q2-g2` | `q2-uniform` | 5/5 | groups=2; voters=6; commit_p99_ns=[99965197, 93554222, 459663110, 184023816, 96230494]; cold_p99_ns=[99965197, 93554222, 459663110, 184023816, 96230494]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[87355, 101342, 101703, 87621, 87453] |
| `q2-g2` | `q2-hot-partition` | 5/5 | groups=2; voters=6; commit_p99_ns=[97523329, 95941329, 98263785, 96746827, 140583586]; cold_p99_ns=[11505973, 95941329, 51875380, 11416894, 11809163]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[76579, 77064, 76797, 76867, 76788] |
| `q2-g2` | `q2-catchup-snapshot` | 5/5 | groups=2; voters=6; commit_p99_ns=[62229372, 97048987, 139926058, 142264133, 140995263]; cold_p99_ns=[62229372, 97048987, 139926058, 142264133, 140995263]; catchup_ns=[1096703577, 1375631394, 1400858378, 1100055500, 1398775421]; write_amp_milli=[76380, 77320, 76937, 76735, 76955] |
| `q2-g4` | `q2-uniform` | 5/5 | groups=1; voters=3; commit_p99_ns=[20226808, 333095394, 503778053, 96665864, 58662423]; cold_p99_ns=[20226808, 333095394, 503778053, 96665864, 58662423]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[79019, 79566, 79191, 79386, 79187] |
| `q2-g4` | `q2-hot-partition` | 5/5 | groups=1; voters=3; commit_p99_ns=[98098603, 139197064, 98890665, 142050148, 141519369]; cold_p99_ns=[19504157, 17020780, 16666522, 17930743, 16549541]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[71439, 71925, 71603, 71739, 71639] |
| `q2-g4` | `q2-catchup-snapshot` | 5/5 | groups=1; voters=3; commit_p99_ns=[103153295, 141027533, 141906809, 94695986, 106041235]; cold_p99_ns=[103153295, 141027533, 141906809, 94695986, 106041235]; catchup_ns=[1394414091, 1393003676, 1410722574, 1474581114, 1463602198]; write_amp_milli=[78427, 78977, 78570, 78748, 78678] |

## Pareto/frontier evidence

Q1: {"q1-g1": {"cold_p99_ns_per_block": [4382004, 4916560, 3874187, 6597046, 4324265], "control_probe_p99_ns_per_block": [92063, 77426, 377000, 194296, 201790], "fsync_count_per_block": [64, 64, 64, 64, 64], "groups": [16, 16, 16, 16, 16], "metadata_install_ns_per_block": [6442, 5310, 4619, 5490, 5771], "partitions_per_shard": 1, "qualified": true, "recovery_scan_p99_ns_per_block": [140756, 94869, 91242, 112011, 81474], "recovery_total_ns_per_block": [17029763, 17453185, 19870114, 16237273, 16605154], "stored_bytes_per_block": [13492, 13492, 13492, 13492, 13492], "write_amp_milli_per_block": [3293, 3293, 3293, 3293, 3293]}, "q1-g16": {"cold_p99_ns_per_block": [3155474, 4497922, 3633353, 3792252, 4176697], "control_probe_p99_ns_per_block": [35177, 35637, 87044, 39755, 44664], "fsync_count_per_block": [4, 4, 4, 4, 4], "groups": [1, 1, 1, 1, 1], "metadata_install_ns_per_block": [7354, 5330, 5431, 6452, 6252], "partitions_per_shard": 16, "qualified": true, "recovery_scan_p99_ns_per_block": [959437, 1003961, 836416, 969476, 929260], "recovery_total_ns_per_block": [2423274, 2757825, 2213209, 2385293, 2627258], "stored_bytes_per_block": [10942, 10942, 10942, 10942, 10942], "write_amp_milli_per_block": [2671, 2671, 2671, 2671, 2671]}, "q1-g4": {"cold_p99_ns_per_block": [4697247, 4186615, 4330817, 4421127, 3665765], "control_probe_p99_ns_per_block": [113404, 51717, 215215, 229903, 1467835], "fsync_count_per_block": [16, 16, 16, 16, 16], "groups": [4, 4, 4, 4, 4], "metadata_install_ns_per_block": [6051, 4248, 9588, 5140, 9057], "partitions_per_shard": 4, "qualified": true, "recovery_scan_p99_ns_per_block": [232007, 244200, 268636, 279917, 288703], "recovery_total_ns_per_block": [5900974, 5349154, 5835444, 5231303, 5417544], "stored_bytes_per_block": [11452, 11452, 11452, 11452, 11452], "write_amp_milli_per_block": [2795, 2795, 2795, 2795, 2795]}}

Q2: {"q2-g1": {"catchup_ns_per_block": [1288573682, 508615175, 1035037011, 1104893693, 1393437169], "cold_p99_ns_per_block": [12206512, 10649779, 11204674, 139523870, 95204592], "commit_p99_ns_per_block": [98298708, 163663214, 148963918, 99351122, 98369132], "control_probe_p99_ns_per_block": [215035, 123142, 146516, 115327, 198975], "groups_per_block": [4, 4, 4, 4, 4], "metadata_install_ns_per_block": [2134, 2785, 1563, 2474, 2294], "partitions_per_shard": 1, "qualified": true, "startup_rss_delta_kb_per_block": [3628, 3476, 3732, 3192, 3360], "startup_threads_delta_per_block": [0, 0, 0, 0, 0], "stored_bytes_per_block": [80196, 80799, 80454, 80532, 80436], "voters_per_block": [12, 12, 12, 12, 12], "write_amp_milli_per_block": [104421, 105207, 104757, 104859, 104734]}, "q2-g2": {"catchup_ns_per_block": [1096703577, 1375631394, 1400858378, 1100055500, 1398775421], "cold_p99_ns_per_block": [11505973, 95941329, 51875380, 11416894, 11809163], "commit_p99_ns_per_block": [99965197, 93554222, 459663110, 184023816, 96230494], "control_probe_p99_ns_per_block": [79930, 137629, 145153, 112913, 70553], "groups_per_block": [2, 2, 2, 2, 2], "metadata_install_ns_per_block": [2304, 1953, 2054, 1663, 2004], "partitions_per_shard": 2, "qualified": true, "startup_rss_delta_kb_per_block": [2812, 2936, 2956, 2768, 2888], "startup_threads_delta_per_block": [0, 0, 0, 0, 0], "stored_bytes_per_block": [67089, 77831, 78108, 67293, 67164], "voters_per_block": [6, 6, 6, 6, 6], "write_amp_milli_per_block": [87355, 101342, 101703, 87621, 87453]}, "q2-g4": {"catchup_ns_per_block": [1394414091, 1393003676, 1410722574, 1474581114, 1463602198], "cold_p99_ns_per_block": [19504157, 17020780, 16666522, 17930743, 16549541], "commit_p99_ns_per_block": [20226808, 333095394, 503778053, 96665864, 58662423], "control_probe_p99_ns_per_block": [487018, 115207, 136256, 171052, 176883], "groups_per_block": [1, 1, 1, 1, 1], "metadata_install_ns_per_block": [2515, 1744, 2424, 1964, 2234], "partitions_per_shard": 4, "qualified": true, "startup_rss_delta_kb_per_block": [2840, 2456, 2528, 2780, 2972], "startup_threads_delta_per_block": [0, 0, 0, 0, 0], "stored_bytes_per_block": [60687, 61107, 60819, 60969, 60816], "voters_per_block": [3, 3, 3, 3, 3], "write_amp_milli_per_block": [79019, 79566, 79191, 79386, 79187]}}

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
