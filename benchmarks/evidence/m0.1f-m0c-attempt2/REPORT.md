# M0.1f M0-C placement, grouping and scheduler trials report

**Status:** EXPLORATORY / isolated single-host testkit spike. No production scheduler,
placement, shard-grouping, listener or storage behavior changed; no H1/PERF-P1 final,
VAL-01/TEST-016, production identity or held-out V1–V5 capacity validation is claimed.
**Campaign:** `m0.1f-m0c` — 290 planned runs, 290 PASS, 0 FAIL.

**Attempt:** 2 (campaign_version 2). Previous attempt preserved separately: `benchmarks/evidence/m0.1f-m0c-attempt1`; prior attempts are never pooled. Correction: Attempt 1 raw measurements are preserved separately as invalid reporting/oracle evidence: the oracle wrongly required rejected depth == admission limit, but CONTROL reserve occupancy permits non-CONTROL rejection at depth >= limit. Attempt 2 fixes only that oracle check and reruns the same frozen profiles, binary, calibration and decision rules; no run is selected or replaced.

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
- Binary SHA-256: `9d3edff6372f1361c57e23640890c34518d46e7b7e5f3a43599de61f3171cbe5`.

## Decision outcomes (frozen rules; exploratory)

- **ADR-003 scheduler:** chosen **`drr_aged`** — existing failed gate; lowest worst-block CONTROL p99 among passing qualified candidates.
  - Qualification: {"drr_aged": true, "edf_aged": true, "fair_queue": true, "wrr_existing": true}
  - PERF-P1 80%/30% CONTROL p99 gate: `wrr_existing`=FAIL; `drr_aged`=PASS; `fair_queue`=FAIL; `edf_aged`=FAIL.
  - Alternatives paired evidence: {"drr_aged": {"advantage": false, "lower_control_p99_all_blocks": false, "lower_overhead_all_blocks": false, "no_bulk_regression_all_blocks": false, "passes_perf_p1_gate": true, "qualified": true}, "edf_aged": {"advantage": false, "lower_control_p99_all_blocks": false, "lower_overhead_all_blocks": false, "no_bulk_regression_all_blocks": false, "passes_perf_p1_gate": false, "qualified": true}, "fair_queue": {"advantage": false, "lower_control_p99_all_blocks": false, "lower_overhead_all_blocks": false, "no_bulk_regression_all_blocks": false, "passes_perf_p1_gate": false, "qualified": true}}
- **ADR-004 placement:** chosen **`rendezvous`** — rendezvous retained by simplest stable placement rule (ties/mixed, no consistent paired advantage, hard invariants must pass).
  - Qualification: {"consistent_ring": true, "rendezvous": true}
  - Consistent-ring strict churn advantage all blocks: False; owner-imbalance no-regression all blocks: True.
- **ADR-005 Q1 local WAL grouping:** chosen **`q1-g1`** — isolated per-partition WAL baseline retained.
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
| `drr_aged` | `sched-30` | 5/5 | 601..2144 | 511..1203 | 39.9307861328125..54.672821044921875 |
| `drr_aged` | `sched-50` | 5/5 | 591..1663 | 411..184617 | 42.4534912109375..77.61709594726562 |
| `drr_aged` | `sched-70` | 5/5 | 582..2034 | 350..285747 | 40.27667236328125..62.268310546875 |
| `drr_aged` | `sched-80` | 5/5 | 632..1252 | 340..51627 | 37.05303955078125..54.064788818359375 |
| `drr_aged` | `sched-90` | 5/5 | 491..5256819 | 55334..5279211 | 39.287750244140625..69.1309814453125 |
| `drr_aged` | `sched-100` | 5/5 | 501..5082622 | 1870579..5035944 | 40.281158447265625..72.50457763671875 |
| `drr_aged` | `sched-110` | 5/5 | 6821313..8022343 | 6801486..8011551 | 36.292083740234375..58.084136962890625 |
| `edf_aged` | `sched-30` | 5/5 | 1082..2775 | 501..691 | 36.366455078125..74.24295043945312 |
| `edf_aged` | `sched-50` | 5/5 | 801..15078 | 331..197822 | 36.339752197265625..96.68307495117188 |
| `edf_aged` | `sched-70` | 5/5 | 571..1763 | 331..197281 | 39.286468505859375..54.95904541015625 |
| `edf_aged` | `sched-80` | 5/5 | 661..240172 | 561..4993343 | 36.21258544921875..77.04891967773438 |
| `edf_aged` | `sched-90` | 5/5 | 591..1873 | 110398..3366674 | 36.40374755859375..52.40545654296875 |
| `edf_aged` | `sched-100` | 5/5 | 762..4880833 | 3007568..4819557 | 41.15753173828125..58.14825439453125 |
| `edf_aged` | `sched-110` | 5/5 | 120867..7190027 | 3613028..7208221 | 36.25750732421875..55.260406494140625 |
| `fair_queue` | `sched-30` | 5/5 | 831..2955 | 481..821 | 46.29949951171875..58.95550537109375 |
| `fair_queue` | `sched-50` | 5/5 | 741..2284 | 361..731 | 37.12835693359375..66.33746337890625 |
| `fair_queue` | `sched-70` | 5/5 | 471..911 | 331..1383 | 37.310943603515625..58.811767578125 |
| `fair_queue` | `sched-80` | 5/5 | 551..3587 | 53931..1113424 | 41.69708251953125..76.10406494140625 |
| `fair_queue` | `sched-90` | 5/5 | 481..5903105 | 350..5877398 | 50.44366455078125..79.79611206054688 |
| `fair_queue` | `sched-100` | 5/5 | 541..8602022 | 2781162..8588939 | 50.772369384765625..79.555908203125 |
| `fair_queue` | `sched-110` | 5/5 | 541..7116107 | 480995..7095579 | 40.5419921875..56.057708740234375 |
| `wrr_existing` | `sched-30` | 5/5 | 431..4238 | 401..762 | 60.99908447265625..71.80465698242188 |
| `wrr_existing` | `sched-50` | 5/5 | 361..3076 | 361..26724906 | 52.93096923828125..63.894287109375 |
| `wrr_existing` | `sched-70` | 5/5 | 351..862 | 351..54703 | 52.96746826171875..63.215789794921875 |
| `wrr_existing` | `sched-80` | 5/5 | 581..1022 | 361..123302 | 48.148223876953125..64.06512451171875 |
| `wrr_existing` | `sched-90` | 5/5 | 391..1352 | 237196..10979355 | 53.34259033203125..94.02423095703125 |
| `wrr_existing` | `sched-100` | 5/5 | 521..1613 | 3010704..9603177 | 54.07049560546875..89.37216186523438 |
| `wrr_existing` | `sched-110` | 5/5 | 2224..6202 | 12724158..16736276 | 52.562225341796875..95.72232055664062 |

### Placement (block ranges)

| Candidate | Profile | Status | Key measured values |
|---|---|---|---|
| `consistent_ring` | `placement-uniform` | 5/5 | owner_imbalance=[14, 14, 14, 14, 14]; rack_coverage=[100.0, 100.0, 100.0, 100.0, 100.0]; route_p99_ns=[7204, 6312, 5390, 6091, 5861] |
| `consistent_ring` | `placement-hot-key` | 5/5 | owner_imbalance=[14, 14, 14, 14, 14]; rack_coverage=[100.0, 100.0, 100.0, 100.0, 100.0]; route_p99_ns=[5921, 5721, 5601, 6201, 5029] |
| `consistent_ring` | `metadata-churn-1` | 5/5 | total_changed=105; install_p99_ns=[121188, 187423, 158278, 124274, 148970] |
| `consistent_ring` | `metadata-churn-10` | 5/5 | total_changed=1210; install_p99_ns=[223441, 478089, 235002, 304523, 206519] |
| `consistent_ring` | `metadata-churn-100` | 5/5 | total_changed=12450; install_p99_ns=[258476, 349027, 250501, 243518, 254399] |
| `consistent_ring` | `stale-map-forwarding` | 5/5 | stale_requests=[256, 256, 256, 256, 256]; route_p99_ns=[5911, 6412, 6192, 5841, 6242] |
| `rendezvous` | `placement-uniform` | 5/5 | owner_imbalance=[15, 15, 15, 15, 15]; rack_coverage=[100.0, 100.0, 100.0, 100.0, 100.0]; route_p99_ns=[6272, 6663, 5942, 8867, 5290] |
| `rendezvous` | `placement-hot-key` | 5/5 | owner_imbalance=[15, 15, 15, 15, 15]; rack_coverage=[100.0, 100.0, 100.0, 100.0, 100.0]; route_p99_ns=[5751, 6412, 5220, 5901, 5520] |
| `rendezvous` | `metadata-churn-1` | 5/5 | total_changed=110; install_p99_ns=[120928, 122731, 182263, 121990, 164089] |
| `rendezvous` | `metadata-churn-10` | 5/5 | total_changed=1170; install_p99_ns=[311877, 214373, 226557, 279576, 235643] |
| `rendezvous` | `metadata-churn-100` | 5/5 | total_changed=11800; install_p99_ns=[249419, 349568, 314983, 280768, 276740] |
| `rendezvous` | `stale-map-forwarding` | 5/5 | stale_requests=[256, 256, 256, 256, 256]; route_p99_ns=[5110, 6783, 5941, 5400, 5070] |

### Durable grouping (block ranges / arrays)

| Candidate | Profile | Status | Key measured values |
|---|---|---|---|
| `q1-g1` | `q1-uniform` | 5/5 | groups=16; fsync_count=[64, 64, 64, 64, 64]; overall_p99_ns=[4860505, 4264113, 4777078, 4244666, 41577906]; cold_p99_ns=[4860505, 4264113, 4777078, 4244666, 41577906]; write_amp_milli=[3293, 3293, 3293, 3293, 3293]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g1` | `q1-hot-partition` | 5/5 | groups=16; fsync_count=[25, 25, 25, 25, 25]; overall_p99_ns=[4306222, 4022839, 4201705, 4172450, 4550923]; cold_p99_ns=[4306222, 4022839, 4139809, 4172450, 3846186]; write_amp_milli=[3147, 3147, 3147, 3147, 3147]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g1` | `q1-recovery-retention` | 5/5 | groups=16; fsync_count=[64, 64, 64, 64, 64]; overall_p99_ns=[49012034, 97511647, 4681999, 44225109, 91985513]; cold_p99_ns=[49012034, 97511647, 4681999, 44225109, 91985513]; write_amp_milli=[3293, 3293, 3293, 3293, 3293]; recovery_scan_p99_ns=[96371, 85822, 80542, 99157, 98486] |
| `q1-g16` | `q1-uniform` | 5/5 | groups=1; fsync_count=[4, 4, 4, 4, 4]; overall_p99_ns=[3160647, 4070469, 3329084, 3738463, 3227662]; cold_p99_ns=[3160647, 4070469, 3329084, 3738463, 3227662]; write_amp_milli=[2671, 2671, 2671, 2671, 2671]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g16` | `q1-hot-partition` | 5/5 | groups=1; fsync_count=[5, 5, 5, 5, 5]; overall_p99_ns=[3234266, 4070188, 4555662, 4796554, 22868677]; cold_p99_ns=[3231360, 4065389, 4551975, 4785333, 22865651]; write_amp_milli=[2649, 2649, 2649, 2649, 2649]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g16` | `q1-recovery-retention` | 5/5 | groups=1; fsync_count=[4, 4, 4, 4, 4]; overall_p99_ns=[201756941, 37105874, 3269041, 20567769, 38212518]; cold_p99_ns=[201756941, 37105874, 3269041, 20567769, 38212518]; write_amp_milli=[2671, 2671, 2671, 2671, 2671]; recovery_scan_p99_ns=[787211, 707762, 834430, 823810, 961839] |
| `q1-g4` | `q1-uniform` | 5/5 | groups=4; fsync_count=[16, 16, 16, 16, 16]; overall_p99_ns=[4430225, 4642715, 4044650, 4547817, 4963098]; cold_p99_ns=[4430225, 4642715, 4044650, 4547817, 4963098]; write_amp_milli=[2795, 2795, 2795, 2795, 2795]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g4` | `q1-hot-partition` | 5/5 | groups=4; fsync_count=[12, 12, 12, 12, 12]; overall_p99_ns=[4733175, 3936536, 4075348, 4016758, 11473026]; cold_p99_ns=[4728226, 3936536, 4071250, 4016758, 11473026]; write_amp_milli=[2749, 2749, 2749, 2749, 2749]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g4` | `q1-recovery-retention` | 5/5 | groups=4; fsync_count=[16, 16, 16, 16, 16]; overall_p99_ns=[32032118, 265158090, 4479809, 22726870, 50066471]; cold_p99_ns=[32032118, 265158090, 4479809, 22726870, 50066471]; write_amp_milli=[2795, 2795, 2795, 2795, 2795]; recovery_scan_p99_ns=[234071, 238348, 264287, 313109, 224261] |
| `q2-g1` | `q2-uniform` | 5/5 | groups=4; voters=12; commit_p99_ns=[97811646, 96948152, 96255801, 148039287, 96398702]; cold_p99_ns=[97811646, 96948152, 96255801, 148039287, 96398702]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[104351, 105257, 104605, 104867, 104714] |
| `q2-g1` | `q2-hot-partition` | 5/5 | groups=4; voters=12; commit_p99_ns=[153046433, 145146090, 143399386, 55471167, 97843418]; cold_p99_ns=[9993313, 10597711, 143399386, 55471167, 13109738]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[79556, 80041, 79753, 79867, 79809] |
| `q2-g1` | `q2-catchup-snapshot` | 5/5 | groups=4; voters=12; commit_p99_ns=[96186061, 96610194, 96361948, 159784486, 98075099]; cold_p99_ns=[96186061, 96610194, 96361948, 159784486, 98075099]; catchup_ns=[1452949976, 1100890552, 1330737014, 1370886515, 1454729905]; write_amp_milli=[81747, 81976, 81964, 82088, 81925] |
| `q2-g2` | `q2-uniform` | 5/5 | groups=2; voters=6; commit_p99_ns=[98857283, 94430496, 95511922, 99473926, 98021727]; cold_p99_ns=[98857283, 94430496, 95511922, 99473926, 98021727]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[87359, 87867, 87519, 87582, 87449] |
| `q2-g2` | `q2-hot-partition` | 5/5 | groups=2; voters=6; commit_p99_ns=[54375464, 96716264, 97685388, 96672123, 97443817]; cold_p99_ns=[54375464, 10059679, 13078419, 12754580, 18826666]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[76551, 77074, 76811, 76875, 76835] |
| `q2-g2` | `q2-catchup-snapshot` | 5/5 | groups=2; voters=6; commit_p99_ns=[98545381, 96874428, 61000227, 97009008, 141723964]; cold_p99_ns=[98545381, 96874428, 61000227, 97009008, 141723964]; catchup_ns=[1100442520, 1099313193, 1392434866, 505343090, 1519777790]; write_amp_milli=[76451, 76970, 76938, 76736, 76886] |
| `q2-g4` | `q2-uniform` | 5/5 | groups=1; voters=3; commit_p99_ns=[59037951, 100738803, 61584806, 95886006, 149323534]; cold_p99_ns=[59037951, 100738803, 61584806, 95886006, 149323534]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[79046, 79550, 79148, 79359, 79199] |
| `q2-g4` | `q2-hot-partition` | 5/5 | groups=1; voters=3; commit_p99_ns=[61088454, 17527740, 96278420, 96294973, 94146993]; cold_p99_ns=[61088454, 17527740, 18078327, 96294973, 16516549]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[71444, 71925, 71606, 71721, 71629] |
| `q2-g4` | `q2-catchup-snapshot` | 5/5 | groups=1; voters=3; commit_p99_ns=[97724958, 97728356, 96490148, 96872803, 62518938]; cold_p99_ns=[97724958, 97728356, 96490148, 96872803, 62518938]; catchup_ns=[1466247031, 1096278932, 1099114427, 1454146272, 1451764025]; write_amp_milli=[78427, 78644, 78233, 78760, 78647] |

## Pareto/frontier evidence

Q1: {"q1-g1": {"cold_p99_ns_per_block": [4306222, 4022839, 4139809, 4172450, 3846186], "control_probe_p99_ns_per_block": [207611, 122440, 146476, 98215, 171312], "fsync_count_per_block": [64, 64, 64, 64, 64], "groups": [16, 16, 16, 16, 16], "metadata_install_ns_per_block": [5791, 4328, 5370, 5249, 5551], "partitions_per_shard": 1, "qualified": true, "recovery_scan_p99_ns_per_block": [96371, 85822, 80542, 99157, 98486], "recovery_total_ns_per_block": [118432785, 19471826, 18133800, 101122741, 16692421], "stored_bytes_per_block": [13492, 13492, 13492, 13492, 13492], "write_amp_milli_per_block": [3293, 3293, 3293, 3293, 3293]}, "q1-g16": {"cold_p99_ns_per_block": [3231360, 4065389, 4551975, 4785333, 22865651], "control_probe_p99_ns_per_block": [45216, 50284, 240322, 50124, 32632], "fsync_count_per_block": [4, 4, 4, 4, 4], "groups": [1, 1, 1, 1, 1], "metadata_install_ns_per_block": [5320, 4919, 5270, 4809, 7374], "partitions_per_shard": 16, "qualified": true, "recovery_scan_p99_ns_per_block": [787211, 707762, 834430, 823810, 961839], "recovery_total_ns_per_block": [6654871, 6202280, 2179100, 5230602, 6514757], "stored_bytes_per_block": [10942, 10942, 10942, 10942, 10942], "write_amp_milli_per_block": [2671, 2671, 2671, 2671, 2671]}, "q1-g4": {"cold_p99_ns_per_block": [4728226, 3936536, 4071250, 4016758, 11473026], "control_probe_p99_ns_per_block": [66586, 66976, 78879, 73909, 94949], "fsync_count_per_block": [16, 16, 16, 16, 16], "groups": [4, 4, 4, 4, 4], "metadata_install_ns_per_block": [8356, 6843, 5841, 6402, 7744], "partitions_per_shard": 4, "qualified": true, "recovery_scan_p99_ns_per_block": [234071, 238348, 264287, 313109, 224261], "recovery_total_ns_per_block": [32047848, 38742432, 24808067, 22968696, 36392041], "stored_bytes_per_block": [11452, 11452, 11452, 11452, 11452], "write_amp_milli_per_block": [2795, 2795, 2795, 2795, 2795]}}

Q2: {"q2-g1": {"catchup_ns_per_block": [1452949976, 1100890552, 1330737014, 1370886515, 1454729905], "cold_p99_ns_per_block": [9993313, 10597711, 143399386, 55471167, 13109738], "commit_p99_ns_per_block": [97811646, 96948152, 96255801, 148039287, 96398702], "control_probe_p99_ns_per_block": [140965, 593527, 154260, 138130, 132519], "groups_per_block": [4, 4, 4, 4, 4], "metadata_install_ns_per_block": [2625, 2195, 2355, 2425, 2074], "partitions_per_shard": 1, "qualified": true, "startup_rss_delta_kb_per_block": [3360, 3372, 3292, 3296, 3136], "startup_threads_delta_per_block": [0, 0, 0, 0, 0], "stored_bytes_per_block": [80142, 80838, 80337, 80538, 80421], "voters_per_block": [12, 12, 12, 12, 12], "write_amp_milli_per_block": [104351, 105257, 104605, 104867, 104714]}, "q2-g2": {"catchup_ns_per_block": [1100442520, 1099313193, 1392434866, 505343090, 1519777790], "cold_p99_ns_per_block": [54375464, 10059679, 13078419, 12754580, 18826666], "commit_p99_ns_per_block": [98857283, 94430496, 95511922, 99473926, 98021727], "control_probe_p99_ns_per_block": [124304, 180229, 304703, 629173, 174418], "groups_per_block": [2, 2, 2, 2, 2], "metadata_install_ns_per_block": [2134, 2444, 2285, 2424, 2244], "partitions_per_shard": 2, "qualified": true, "startup_rss_delta_kb_per_block": [2744, 2852, 2944, 2832, 2724], "startup_threads_delta_per_block": [0, 0, 0, 0, 0], "stored_bytes_per_block": [67092, 67482, 67215, 67263, 67161], "voters_per_block": [6, 6, 6, 6, 6], "write_amp_milli_per_block": [87359, 87867, 87519, 87582, 87449]}, "q2-g4": {"catchup_ns_per_block": [1466247031, 1096278932, 1099114427, 1454146272, 1451764025], "cold_p99_ns_per_block": [61088454, 17527740, 18078327, 96294973, 16516549], "commit_p99_ns_per_block": [59037951, 100738803, 61584806, 95886006, 149323534], "control_probe_p99_ns_per_block": [89047, 363433, 104698, 69491, 317778], "groups_per_block": [1, 1, 1, 1, 1], "metadata_install_ns_per_block": [2174, 2815, 2184, 2805, 2565], "partitions_per_shard": 4, "qualified": true, "startup_rss_delta_kb_per_block": [2512, 2552, 2540, 2596, 2528], "startup_threads_delta_per_block": [0, 0, 0, 0, 0], "stored_bytes_per_block": [60708, 61095, 60786, 60948, 60825], "voters_per_block": [3, 3, 3, 3, 3], "write_amp_milli_per_block": [79046, 79550, 79148, 79359, 79199]}}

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
