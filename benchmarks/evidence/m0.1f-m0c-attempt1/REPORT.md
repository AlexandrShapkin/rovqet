# M0.1f M0-C placement, grouping and scheduler trials report

**Status:** EXPLORATORY / isolated single-host testkit spike. No production scheduler,
placement, shard-grouping, listener or storage behavior changed; no H1/PERF-P1 final,
VAL-01/TEST-016, production identity or held-out V1–V5 capacity validation is claimed.
**Campaign:** `m0.1f-m0c` — 290 planned runs, 288 PASS, 2 FAIL.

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

- **ADR-003 scheduler:** chosen **`wrr_existing`** — existing bounded weighted round-robin retained (ties/mixed/alternative regressions).
  - Qualification: {"drr_aged": false, "edf_aged": false, "fair_queue": true, "wrr_existing": true}
  - PERF-P1 80%/30% CONTROL p99 gate: `wrr_existing`=PASS; `drr_aged`=FAIL; `fair_queue`=PASS; `edf_aged`=PASS.
  - Alternatives paired evidence: {"drr_aged": {"advantage": false, "lower_control_p99_all_blocks": false, "lower_overhead_all_blocks": false, "no_bulk_regression_all_blocks": false, "passes_perf_p1_gate": false, "qualified": false}, "edf_aged": {"advantage": false, "lower_control_p99_all_blocks": false, "lower_overhead_all_blocks": true, "no_bulk_regression_all_blocks": false, "passes_perf_p1_gate": true, "qualified": false}, "fair_queue": {"advantage": false, "lower_control_p99_all_blocks": false, "lower_overhead_all_blocks": true, "no_bulk_regression_all_blocks": false, "passes_perf_p1_gate": true, "qualified": true}}
- **ADR-004 placement:** chosen **`rendezvous`** — rendezvous retained by simplest stable placement rule (ties/mixed, no consistent paired advantage, hard invariants must pass).
  - Qualification: {"consistent_ring": true, "rendezvous": true}
  - Consistent-ring strict churn advantage all blocks: False; owner-imbalance no-regression all blocks: True.
- **ADR-005 Q1 local WAL grouping:** chosen **`q1-g16`** — largest grouping meeting exploratory 2x cold-neighbor p99 and total recovery-time budget with no higher fsync count in every paired block.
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
| `drr_aged` | `sched-30` | 5/5 | 842..1983 | 561..113513 | 36.60870361328125..50.249481201171875 |
| `drr_aged` | `sched-50` | 5/5 | 651..1212 | 350..982 | 43.253326416015625..52.949554443359375 |
| `drr_aged` | `sched-70` | 5/5 | 691..1784 | 461..394531 | 36.080047607421875..69.0400390625 |
| `drr_aged` | `sched-80` | 5/5 | 611..2124 | 401..1792078 | 49.706573486328125..74.2891845703125 |
| `drr_aged` | `sched-90` | 5/5 | 581..2104 | 49634..386837 | 37.559295654296875..46.935760498046875 |
| `drr_aged` | `sched-100` | 4/5 | 471..8684150 | 51877..8649856 | 32.87347412109375..77.64004516601562 |
| `drr_aged` | `sched-110` | 5/5 | 4426509..8260493 | 4434935..8169733 | 31.089599609375..60.41961669921875 |
| `edf_aged` | `sched-30` | 5/5 | 702..2385 | 360..741 | 36.949462890625..70.08193969726562 |
| `edf_aged` | `sched-50` | 5/5 | 561..4250677 | 361..15890521 | 38.890777587890625..65.65069580078125 |
| `edf_aged` | `sched-70` | 5/5 | 631..1953 | 291..413677 | 44.011566162109375..60.51153564453125 |
| `edf_aged` | `sched-80` | 5/5 | 651..2365 | 441..377880 | 36.60894775390625..50.77386474609375 |
| `edf_aged` | `sched-90` | 5/5 | 511..661 | 431..391205 | 30.308807373046875..71.3807373046875 |
| `edf_aged` | `sched-100` | 5/5 | 681..69641 | 871849..3811092 | 28.9298095703125..51.695159912109375 |
| `edf_aged` | `sched-110` | 4/5 | 531..12653749 | 1810072..12702552 | 38.126434326171875..44.380615234375 |
| `fair_queue` | `sched-30` | 5/5 | 1784..2966 | 441..313589 | 40.4703369140625..65.40359497070312 |
| `fair_queue` | `sched-50` | 5/5 | 591..1774 | 431..781 | 33.497100830078125..56.064788818359375 |
| `fair_queue` | `sched-70` | 5/5 | 571..2585 | 421..191620 | 42.872314453125..52.117950439453125 |
| `fair_queue` | `sched-80` | 5/5 | 551..1072 | 381..59642 | 39.603271484375..57.61468505859375 |
| `fair_queue` | `sched-90` | 5/5 | 611..73047 | 421..4549469 | 31.712127685546875..57.926116943359375 |
| `fair_queue` | `sched-100` | 5/5 | 571..7906148 | 656243..7837378 | 35.822601318359375..74.00689697265625 |
| `fair_queue` | `sched-110` | 5/5 | 661..7520573 | 2935887..7509122 | 39.102020263671875..62.987091064453125 |
| `wrr_existing` | `sched-30` | 5/5 | 461..1543 | 451..561 | 47.28546142578125..90.78646850585938 |
| `wrr_existing` | `sched-50` | 5/5 | 741..1232 | 311..702 | 53.37847900390625..59.47943115234375 |
| `wrr_existing` | `sched-70` | 5/5 | 451..1623 | 341..210035 | 46.939422607421875..105.77301025390625 |
| `wrr_existing` | `sched-80` | 5/5 | 621..1012 | 361..113012 | 57.255706787109375..61.87640380859375 |
| `wrr_existing` | `sched-90` | 5/5 | 471..1042 | 581..1520467 | 51.93255615234375..91.39785766601562 |
| `wrr_existing` | `sched-100` | 5/5 | 561..6252 | 144562..16328645 | 41.86492919921875..63.419830322265625 |
| `wrr_existing` | `sched-110` | 5/5 | 591..51697 | 6292044..15659438 | 59.68096923828125..84.85638427734375 |

### Placement (block ranges)

| Candidate | Profile | Status | Key measured values |
|---|---|---|---|
| `consistent_ring` | `placement-uniform` | 5/5 | owner_imbalance=[14, 14, 14, 14, 14]; rack_coverage=[100.0, 100.0, 100.0, 100.0, 100.0]; route_p99_ns=[6011, 5560, 5139, 6493, 5480] |
| `consistent_ring` | `placement-hot-key` | 5/5 | owner_imbalance=[14, 14, 14, 14, 14]; rack_coverage=[100.0, 100.0, 100.0, 100.0, 100.0]; route_p99_ns=[5099, 5230, 4499, 4349, 5210] |
| `consistent_ring` | `metadata-churn-1` | 5/5 | total_changed=105; install_p99_ns=[133852, 110979, 142367, 156995, 109125] |
| `consistent_ring` | `metadata-churn-10` | 5/5 | total_changed=1210; install_p99_ns=[191329, 163027, 293080, 284755, 258456] |
| `consistent_ring` | `metadata-churn-100` | 5/5 | total_changed=12450; install_p99_ns=[273204, 318599, 258736, 257303, 301997] |
| `consistent_ring` | `stale-map-forwarding` | 5/5 | stale_requests=[256, 256, 256, 256, 256]; route_p99_ns=[5800, 9228, 5411, 6593, 8947] |
| `rendezvous` | `placement-uniform` | 5/5 | owner_imbalance=[15, 15, 15, 15, 15]; rack_coverage=[100.0, 100.0, 100.0, 100.0, 100.0]; route_p99_ns=[5260, 4478, 5079, 6412, 6012] |
| `rendezvous` | `placement-hot-key` | 5/5 | owner_imbalance=[15, 15, 15, 15, 15]; rack_coverage=[100.0, 100.0, 100.0, 100.0, 100.0]; route_p99_ns=[5661, 5540, 5550, 6272, 5089] |
| `rendezvous` | `metadata-churn-1` | 5/5 | total_changed=110; install_p99_ns=[131698, 178666, 191550, 161394, 163628] |
| `rendezvous` | `metadata-churn-10` | 5/5 | total_changed=1170; install_p99_ns=[359225, 196800, 228340, 186170, 243127] |
| `rendezvous` | `metadata-churn-100` | 5/5 | total_changed=11800; install_p99_ns=[300405, 281439, 247505, 327325, 260239] |
| `rendezvous` | `stale-map-forwarding` | 5/5 | stale_requests=[256, 256, 256, 256, 256]; route_p99_ns=[6132, 9659, 6533, 8897, 5791] |

### Durable grouping (block ranges / arrays)

| Candidate | Profile | Status | Key measured values |
|---|---|---|---|
| `q1-g1` | `q1-uniform` | 5/5 | groups=16; fsync_count=[64, 64, 64, 64, 64]; overall_p99_ns=[4549881, 4578225, 4545514, 4802947, 4481944]; cold_p99_ns=[4549881, 4578225, 4545514, 4802947, 4481944]; write_amp_milli=[3293, 3293, 3293, 3293, 3293]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g1` | `q1-hot-partition` | 5/5 | groups=16; fsync_count=[25, 25, 25, 25, 25]; overall_p99_ns=[4249548, 4562957, 4720532, 3902635, 12022407]; cold_p99_ns=[4249548, 4482214, 4720532, 3902635, 12022407]; write_amp_milli=[3147, 3147, 3147, 3147, 3147]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g1` | `q1-recovery-retention` | 5/5 | groups=16; fsync_count=[64, 64, 64, 64, 64]; overall_p99_ns=[4718038, 4848684, 4516890, 4568106, 4507032]; cold_p99_ns=[4718038, 4848684, 4516890, 4568106, 4507032]; write_amp_milli=[3293, 3293, 3293, 3293, 3293]; recovery_scan_p99_ns=[84979, 93746, 83557, 119144, 113773] |
| `q1-g16` | `q1-uniform` | 5/5 | groups=1; fsync_count=[4, 4, 4, 4, 4]; overall_p99_ns=[3779964, 4742394, 3043390, 3299151, 3114564]; cold_p99_ns=[3779964, 4742394, 3043390, 3299151, 3114564]; write_amp_milli=[2671, 2671, 2671, 2671, 2671]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g16` | `q1-hot-partition` | 5/5 | groups=1; fsync_count=[5, 5, 5, 5, 5]; overall_p99_ns=[3339166, 4781677, 5133999, 3590679, 4567735]; cold_p99_ns=[3334086, 4778261, 5122087, 3587703, 4564740]; write_amp_milli=[2649, 2649, 2649, 2649, 2649]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g16` | `q1-recovery-retention` | 5/5 | groups=1; fsync_count=[4, 4, 4, 4, 4]; overall_p99_ns=[3445606, 3417573, 3370785, 4148718, 4717717]; cold_p99_ns=[3445606, 3417573, 3370785, 4148718, 4717717]; write_amp_milli=[2671, 2671, 2671, 2671, 2671]; recovery_scan_p99_ns=[783392, 1141706, 791898, 861229, 823197] |
| `q1-g4` | `q1-uniform` | 5/5 | groups=4; fsync_count=[16, 16, 16, 16, 16]; overall_p99_ns=[5873289, 4018362, 3952148, 4288931, 4415579]; cold_p99_ns=[5873289, 4018362, 3952148, 4288931, 4415579]; write_amp_milli=[2795, 2795, 2795, 2795, 2795]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g4` | `q1-hot-partition` | 5/5 | groups=4; fsync_count=[12, 12, 12, 12, 12]; overall_p99_ns=[4424816, 4699844, 3821763, 4239137, 4673734]; cold_p99_ns=[4421450, 4699844, 3821763, 4239137, 3300674]; write_amp_milli=[2749, 2749, 2749, 2749, 2749]; recovery_scan_p99_ns=[None, None, None, None, None] |
| `q1-g4` | `q1-recovery-retention` | 5/5 | groups=4; fsync_count=[16, 16, 16, 16, 16]; overall_p99_ns=[4638658, 113352111, 4571182, 4379602, 4319408]; cold_p99_ns=[4638658, 113352111, 4571182, 4379602, 4319408]; write_amp_milli=[2795, 2795, 2795, 2795, 2795]; recovery_scan_p99_ns=[212941, 223790, 274857, 273735, 215095] |
| `q2-g1` | `q2-uniform` | 5/5 | groups=4; voters=12; commit_p99_ns=[141844043, 99469608, 99744697, 97269388, 100804043]; cold_p99_ns=[141844043, 99469608, 99744697, 97269388, 100804043]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[104445, 105195, 104664, 104910, 104605] |
| `q2-g1` | `q2-hot-partition` | 5/5 | groups=4; voters=12; commit_p99_ns=[97614711, 98002632, 107206738, 97853338, 97262079]; cold_p99_ns=[11241551, 10617228, 16744116, 10286908, 10631065]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[79589, 80071, 79757, 79835, 79762] |
| `q2-g1` | `q2-catchup-snapshot` | 5/5 | groups=4; voters=12; commit_p99_ns=[103071021, 96030384, 96181842, 143318785, 99065444]; cold_p99_ns=[103071021, 96030384, 96181842, 143318785, 99065444]; catchup_ns=[1066303362, 528136912, 1331383233, 1338835209, 1098761372]; write_amp_milli=[81442, 81986, 81920, 82079, 81593] |
| `q2-g2` | `q2-uniform` | 5/5 | groups=2; voters=6; commit_p99_ns=[112317951, 98921457, 142227061, 100928073, 54819215]; cold_p99_ns=[112317951, 98921457, 142227061, 100928073, 54819215]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[101608, 87812, 87480, 87648, 87519] |
| `q2-g2` | `q2-hot-partition` | 5/5 | groups=2; voters=6; commit_p99_ns=[97114011, 97045624, 53820652, 98684251, 54059384]; cold_p99_ns=[12055972, 10527419, 51926451, 11188703, 54059384]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[76551, 77074, 76781, 76879, 76797] |
| `q2-g2` | `q2-catchup-snapshot` | 5/5 | groups=2; voters=6; commit_p99_ns=[229784511, 60588953, 100487789, 61740406, 147790979]; cold_p99_ns=[229784511, 60588953, 100487789, 61740406, 147790979]; catchup_ns=[1103236380, 1097912015, 1391154589, 847682273, 856717754]; write_amp_milli=[76414, 76941, 76910, 77089, 76930] |
| `q2-g4` | `q2-uniform` | 5/5 | groups=1; voters=3; commit_p99_ns=[283906300, 97904043, 98280105, 99454574, 97849619]; cold_p99_ns=[283906300, 97904043, 98280105, 99454574, 97849619]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[79003, 79546, 79121, 79332, 79210] |
| `q2-g4` | `q2-hot-partition` | 5/5 | groups=1; voters=3; commit_p99_ns=[96641199, 98074919, 99698964, 99788885, 140848977]; cold_p99_ns=[18810088, 18675175, 16985720, 16616927, 18019905]; catchup_ns=[None, None, None, None, None]; write_amp_milli=[71470, 71929, 71627, 71746, 71646] |
| `q2-g4` | `q2-catchup-snapshot` | 5/5 | groups=1; voters=3; commit_p99_ns=[96431282, 96298726, 103339045, 97564338, 60631633]; cold_p99_ns=[96431282, 96298726, 103339045, 97564338, 60631633]; catchup_ns=[1377404301, 1488730793, 1099439125, 1398518065, 1102355928]; write_amp_milli=[78421, 78993, 78221, 78716, 78315] |

## Pareto/frontier evidence

Q1: {"q1-g1": {"cold_p99_ns_per_block": [4249548, 4482214, 4720532, 3902635, 12022407], "control_probe_p99_ns_per_block": [143981, 991444, 200517, 87845, 161584], "fsync_count_per_block": [64, 64, 64, 64, 64], "groups": [16, 16, 16, 16, 16], "metadata_install_ns_per_block": [5421, 4188, 5159, 4789, 5280], "partitions_per_shard": 1, "qualified": true, "recovery_scan_p99_ns_per_block": [84979, 93746, 83557, 119144, 113773], "recovery_total_ns_per_block": [16106024, 18646054, 17990276, 19822807, 17005101], "stored_bytes_per_block": [13492, 13492, 13492, 13492, 13492], "write_amp_milli_per_block": [3293, 3293, 3293, 3293, 3293]}, "q1-g16": {"cold_p99_ns_per_block": [3334086, 4778261, 5122087, 3587703, 4564740], "control_probe_p99_ns_per_block": [59271, 56005, 33442, 105529, 34696], "fsync_count_per_block": [4, 4, 4, 4, 4], "groups": [1, 1, 1, 1, 1], "metadata_install_ns_per_block": [5300, 5190, 7164, 5701, 4519], "partitions_per_shard": 16, "qualified": true, "recovery_scan_p99_ns_per_block": [783392, 1141706, 791898, 861229, 823197], "recovery_total_ns_per_block": [2137307, 4536967, 2158587, 2279044, 2378450], "stored_bytes_per_block": [10942, 10942, 10942, 10942, 10942], "write_amp_milli_per_block": [2671, 2671, 2671, 2671, 2671]}, "q1-g4": {"cold_p99_ns_per_block": [4421450, 4699844, 3821763, 4239137, 3300674], "control_probe_p99_ns_per_block": [93035, 286579, 63679, 90189, 46338], "fsync_count_per_block": [16, 16, 16, 16, 16], "groups": [4, 4, 4, 4, 4], "metadata_install_ns_per_block": [5140, 5621, 4529, 5731, 5680], "partitions_per_shard": 4, "qualified": true, "recovery_scan_p99_ns_per_block": [212941, 223790, 274857, 273735, 215095], "recovery_total_ns_per_block": [4719321, 6843355, 6730112, 5424396, 5076742], "stored_bytes_per_block": [11452, 11452, 11452, 11452, 11452], "write_amp_milli_per_block": [2795, 2795, 2795, 2795, 2795]}}

Q2: {"q2-g1": {"catchup_ns_per_block": [1066303362, 528136912, 1331383233, 1338835209, 1098761372], "cold_p99_ns_per_block": [11241551, 10617228, 16744116, 10286908, 10631065], "commit_p99_ns_per_block": [141844043, 99469608, 99744697, 97269388, 100804043], "control_probe_p99_ns_per_block": [174949, 110528, 212028, 92224, 98916], "groups_per_block": [4, 4, 4, 4, 4], "metadata_install_ns_per_block": [1984, 2214, 2184, 1894, 2455], "partitions_per_shard": 1, "qualified": true, "startup_rss_delta_kb_per_block": [3248, 3152, 3288, 3292, 3192], "startup_threads_delta_per_block": [0, 0, 0, 0, 0], "stored_bytes_per_block": [80214, 80790, 80382, 80571, 80337], "voters_per_block": [12, 12, 12, 12, 12], "write_amp_milli_per_block": [104445, 105195, 104664, 104910, 104605]}, "q2-g2": {"catchup_ns_per_block": [1103236380, 1097912015, 1391154589, 847682273, 856717754], "cold_p99_ns_per_block": [12055972, 10527419, 51926451, 11188703, 54059384], "commit_p99_ns_per_block": [112317951, 98921457, 142227061, 100928073, 54819215], "control_probe_p99_ns_per_block": [248577, 132168, 161083, 140694, 610478], "groups_per_block": [2, 2, 2, 2, 2], "metadata_install_ns_per_block": [2154, 2024, 2414, 1844, 2985], "partitions_per_shard": 2, "qualified": true, "startup_rss_delta_kb_per_block": [2784, 2716, 2780, 2972, 2756], "startup_threads_delta_per_block": [0, 0, 0, 0, 0], "stored_bytes_per_block": [78035, 67440, 67185, 67314, 67215], "voters_per_block": [6, 6, 6, 6, 6], "write_amp_milli_per_block": [101608, 87812, 87480, 87648, 87519]}, "q2-g4": {"catchup_ns_per_block": [1377404301, 1488730793, 1099439125, 1398518065, 1102355928], "cold_p99_ns_per_block": [18810088, 18675175, 16985720, 16616927, 18019905], "commit_p99_ns_per_block": [283906300, 97904043, 98280105, 99454574, 97849619], "control_probe_p99_ns_per_block": [118703, 386476, 88376, 117401, 244269], "groups_per_block": [1, 1, 1, 1, 1], "metadata_install_ns_per_block": [2525, 2424, 2454, 2114, 2194], "partitions_per_shard": 4, "qualified": true, "startup_rss_delta_kb_per_block": [2396, 2604, 2404, 2620, 2492], "startup_threads_delta_per_block": [0, 0, 0, 0, 0], "stored_bytes_per_block": [60675, 61092, 60765, 60927, 60834], "voters_per_block": [3, 3, 3, 3, 3], "write_amp_milli_per_block": [79003, 79546, 79121, 79332, 79210]}}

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
