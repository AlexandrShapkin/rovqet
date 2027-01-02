# M0.1d isolated TCP/TLS 1.3 and QUIC transport spike
**Status:** exploratory transport spike on an isolated single-host loopback rig. Not H1, PERF/VAL-01, TEST-016 final audit, capacity-model validation, Q1/Q2 durability or production default. All raw journals, commands, checksums and graphs are preserved; no M0.1c/historical evidence was modified.
## Scope, frozen inputs and recommendation
- **Provisional recommendation:** `tcp_tls13`. Frozen ADR-001 rule: measured QUIC advantage was not consistent across all priority profiles/blocks or resources regressed, so retain simpler proven TCP/TLS baseline provisionally; keep QUIC as tested experimental adapter.
- Tested alternative retained: the other adapter remains testkit-only; no production listener was changed.
- Passport state: `FROZEN_BEFORE_COMPARATIVE_MEASUREMENTS` frozen at `2027-01-02T07:25:32Z`; profiles SHA-256 `990eeed0d9b0b5040420dd60c2e47ba23130dc7b9688b54cc8343f89fbc1d19f`; binary SHA-256 `15288fe8da823c836b9e5013dad216a32d800f2fd81738782f0cf555fb7439ec`.
- Frozen priority workload weights: `{"concurrent": 0.25, "fanout": 0.2, "ipv6": 0.1, "loss-3": 0.15, "sparse-90": 0.2, "wan-rtt-bw": 0.1}`.
- Source commit: `19d2c274718389a0ee2d18e064fb8218dc82e63a`; dirty at campaign start: `True`.
- Capacity-model held-out points V1–V5, H1, migration and other roadmap tasks were not executed; frozen architecture 17 methodology and M0.1c campaign/raw/checksums/passports are unchanged.
## Method and event boundaries
- Isolated adapters in `crates/testkit` only. This is a real relay with independent authenticated TCP/TLS 1.3 or QUIC connections, real subscriptions and real server fan-out.
- Each run executes inside its own unprivileged `unshare -Urn` user+network namespace; only that namespace's loopback `netem` qdisc is impaired when preregistered (loss 0/0.1/1/3%, delay/jitter/rate). Shared host/VPN/physical networking is never modified.
- Journals distinguish `scheduled` (t0), `attempted` (t1), `send_invocation` (t2_invoke), `send_completion` (observable logical completion t2_complete with completed/failed/unknown), `outcome` (admitted/rejected or explicit unknown with no ta), and `received` (complete payload only after full frame length and seed-derived digest/identity validation). Historical M0.1c v2 pre-invocation `t2` is clarified separately and not reused.
- E2E latency is signed from observable `t2_complete` to complete payload receipt adjusted by before/after cross-process clock sync. Negative observations are retained with clock-error classification, never clamped; only receipt before send invocation beyond clock error is invalid.
- QUIC unreliable DATAGRAM is a separate series: own length-delimited kind, bounded send buffer, explicit UNKNOWN publication outcome, missing datagrams as unobserved (never reliable loss).
- Quantiles are per-run nearest-rank `ceil(p*n)`; no percentile averaging. Jitter is reported as `p99 - p50` per run. Loopback `/proc/net/dev` bytes include handshake/control/overhead and retransmissions and are not app delivery bytes. Kernel socket memory is aggregate with per-connection attribution explicitly AMBIGUOUS.
## Results by profile and transport
### concurrent
- **tcp_tls13**: valid 5/5 blocks  - block 0 (PASS): sessions 40/40, handshake p99 7588455 ns, E2E n=4000 p50 343625 p99 598055 p99.9 927506 ns negative 0, jitter(p99-p50) 254430 ns, receipts 4000, cpu/1k 10500000000.0 ns, rss/conn 3312230.4 B, lo_tx 1814924
  - block 1 (PASS): sessions 40/40, handshake p99 5193720 ns, E2E n=4000 p50 352194 p99 583470 p99.9 653923 ns negative 2, jitter(p99-p50) 231276 ns, receipts 4000, cpu/1k 8750000000.0 ns, rss/conn 3315814.4 B, lo_tx 1814605
  - block 2 (PASS): sessions 40/40, handshake p99 5056932 ns, E2E n=4000 p50 355155 p99 617750 p99.9 713119 ns negative 0, jitter(p99-p50) 262595 ns, receipts 4000, cpu/1k 9500000000.0 ns, rss/conn 3312640.0 B, lo_tx 1814819
  - block 3 (PASS): sessions 40/40, handshake p99 5530074 ns, E2E n=4000 p50 352435 p99 738322 p99.9 1825291 ns negative 0, jitter(p99-p50) 385887 ns, receipts 4000, cpu/1k 9500000000.0 ns, rss/conn 3313766.4 B, lo_tx 1814872
  - block 4 (PASS): sessions 40/40, handshake p99 4814776 ns, E2E n=4000 p50 333864 p99 586349 p99.9 733738 ns negative 0, jitter(p99-p50) 252485 ns, receipts 4000, cpu/1k 8750000000.0 ns, rss/conn 3315302.4 B, lo_tx 1814875
  - Paired blocks (QUIC - TCP): b0 p99Δ=371092 ns rssΔ=268697.6000000001 B cpuΔ=7500000000.0 ns; b1 p99Δ=430189 ns rssΔ=205004.80000000028 B cpuΔ=10000000000.0 ns; b2 p99Δ=448924 ns rssΔ=205209.6000000001 B cpuΔ=8250000000.0 ns; b3 p99Δ=230064 ns rssΔ=258355.2000000002 B cpuΔ=8250000000.0 ns; b4 p99Δ=417248 ns rssΔ=270848.0 B cpuΔ=9000000000.0 ns

### datagram-0
- **quic_datagram**: valid 5/5 blocks  - block 0 (PASS): sessions 11/11, handshake p99 5411471 ns, E2E n=500 p50 402186 p99 615779 p99.9 672265 ns negative 0, jitter(p99-p50) 213593 ns, receipts 500, cpu/1k 14545454545.454544 ns, rss/conn 12302894.545454545 B, lo_tx 409586, datagram coverage 1.0000
  - block 1 (PASS): sessions 11/11, handshake p99 10036289 ns, E2E n=500 p50 402038 p99 716571 p99.9 819014 ns negative 0, jitter(p99-p50) 314533 ns, receipts 500, cpu/1k 15454545454.545456 ns, rss/conn 12309969.454545455 B, lo_tx 409941, datagram coverage 1.0000
  - block 2 (PASS): sessions 11/11, handshake p99 8206018 ns, E2E n=500 p50 409202 p99 612625 p99.9 744354 ns negative 0, jitter(p99-p50) 203423 ns, receipts 500, cpu/1k 15454545454.545456 ns, rss/conn 12108893.090909092 B, lo_tx 409939, datagram coverage 1.0000
  - block 3 (PASS): sessions 11/11, handshake p99 5985763 ns, E2E n=500 p50 406123 p99 670903 p99.9 803984 ns negative 0, jitter(p99-p50) 264780 ns, receipts 500, cpu/1k 15454545454.545456 ns, rss/conn 12243316.363636363 B, lo_tx 409570, datagram coverage 1.0000
  - block 4 (PASS): sessions 11/11, handshake p99 6783517 ns, E2E n=500 p50 422124 p99 797081 p99.9 990585 ns negative 0, jitter(p99-p50) 374957 ns, receipts 500, cpu/1k 16363636363.636364 ns, rss/conn 12296564.363636363 B, lo_tx 409381, datagram coverage 1.0000

### datagram-loss-1
- **quic_datagram**: valid 5/5 blocks  - block 0 (PASS): sessions 11/11, handshake p99 1002237059 ns, E2E n=498 p50 416083 p99 744953 p99.9 826746 ns negative 0, jitter(p99-p50) 328870 ns, receipts 498, cpu/1k 16363636363.636364 ns, rss/conn 12311458.909090908 B, lo_tx 415435, datagram coverage 0.9960
  - block 1 (PASS): sessions 11/11, handshake p99 5989209 ns, E2E n=497 p50 418716 p99 604946 p99.9 635704 ns negative 0, jitter(p99-p50) 186230 ns, receipts 497, cpu/1k 15454545454.545456 ns, rss/conn 12245922.909090908 B, lo_tx 409827, datagram coverage 0.9940
  - block 2 (PASS): sessions 11/11, handshake p99 7073113 ns, E2E n=479 p50 397498 p99 620619 p99.9 641457 ns negative 0, jitter(p99-p50) 223121 ns, receipts 479, cpu/1k 15454545454.545456 ns, rss/conn 12480139.636363637 B, lo_tx 404751, datagram coverage 0.9580
  - block 3 (PASS): sessions 11/11, handshake p99 6307099 ns, E2E n=496 p50 434756 p99 844308 p99.9 944808 ns negative 0, jitter(p99-p50) 409552 ns, receipts 496, cpu/1k 13636363636.363636 ns, rss/conn 12111872.0 B, lo_tx 409746, datagram coverage 0.9920
  - block 4 (PASS): sessions 11/11, handshake p99 5910772 ns, E2E n=494 p50 413033 p99 678774 p99.9 745580 ns negative 0, jitter(p99-p50) 265741 ns, receipts 494, cpu/1k 15454545454.545456 ns, rss/conn 12300288.0 B, lo_tx 409460, datagram coverage 0.9880

### fanout
- **tcp_tls13**: valid 5/5 blocks  - block 0 (PASS): sessions 51/51, handshake p99 12244761 ns, E2E n=5000 p50 529122 p99 1106932 p99.9 1412558 ns negative 0, jitter(p99-p50) 577810 ns, receipts 5000, cpu/1k 6862745098.039215 ns, rss/conn 2600799.3725490198 B, lo_tx 2194602
  - block 1 (PASS): sessions 51/51, handshake p99 9910852 ns, E2E n=5000 p50 541911 p99 1127434 p99.9 1758343 ns negative 0, jitter(p99-p50) 585523 ns, receipts 5000, cpu/1k 6862745098.039215 ns, rss/conn 2599273.411764706 B, lo_tx 2194761
  - block 2 (PASS): sessions 51/51, handshake p99 9928435 ns, E2E n=5000 p50 554987 p99 1133206 p99.9 1691469 ns negative 0, jitter(p99-p50) 578219 ns, receipts 5000, cpu/1k 7058823529.411765 ns, rss/conn 2602887.529411765 B, lo_tx 2194519
  - block 3 (PASS): sessions 51/51, handshake p99 10134614 ns, E2E n=5000 p50 551696 p99 1043512 p99.9 1127851 ns negative 0, jitter(p99-p50) 491816 ns, receipts 5000, cpu/1k 6666666666.666667 ns, rss/conn 2605537.882352941 B, lo_tx 2194474
  - block 4 (PASS): sessions 51/51, handshake p99 9985753 ns, E2E n=5000 p50 543224 p99 1052224 p99.9 1206515 ns negative 0, jitter(p99-p50) 509000 ns, receipts 5000, cpu/1k 6666666666.666667 ns, rss/conn 2603931.6078431373 B, lo_tx 2194482
  - Paired blocks (QUIC - TCP): b0 p99Δ=386839 ns rssΔ=199338.6666666665 B cpuΔ=7058823529.411766 ns; b1 p99Δ=570878 ns rssΔ=529026.5098039214 B cpuΔ=6666666666.666666 ns; b2 p99Δ=275760 ns rssΔ=278046.1176470588 B cpuΔ=6470588235.294116 ns; b3 p99Δ=398246 ns rssΔ=400604.86274509784 B cpuΔ=6862745098.039214 ns; b4 p99Δ=390932 ns rssΔ=277162.6666666665 B cpuΔ=6666666666.666667 ns

### idle
- **tcp_tls13**: valid 5/5 blocks  - block 0 (PASS): sessions 1000/1000, handshake p99 72084484 ns, E2E n=0 p50 None p99 None p99.9 None ns negative 0, jitter(p99-p50) None ns, receipts N/A, cpu/1k 1710000000.0 ns, rss/conn 120401.92 B, lo_tx 1796107, idle_cpu_ns/session receiver=0.0/server=30000.0
  - block 1 (PASS): sessions 1000/1000, handshake p99 68826552 ns, E2E n=0 p50 None p99 None p99.9 None ns negative 0, jitter(p99-p50) None ns, receipts N/A, cpu/1k 1850000000.0 ns, rss/conn 120262.656 B, lo_tx 1796193, idle_cpu_ns/session receiver=0.0/server=30000.0
  - block 2 (PASS): sessions 1000/1000, handshake p99 74847042 ns, E2E n=0 p50 None p99 None p99.9 None ns negative 0, jitter(p99-p50) None ns, receipts N/A, cpu/1k 1860000000.0 ns, rss/conn 120459.264 B, lo_tx 1796203, idle_cpu_ns/session receiver=0.0/server=20000.0
  - block 3 (PASS): sessions 1000/1000, handshake p99 75000451 ns, E2E n=0 p50 None p99 None p99.9 None ns negative 0, jitter(p99-p50) None ns, receipts N/A, cpu/1k 1870000000.0 ns, rss/conn 120614.912 B, lo_tx 1796159, idle_cpu_ns/session receiver=0.0/server=30000.0
  - block 4 (PASS): sessions 1000/1000, handshake p99 80815242 ns, E2E n=0 p50 None p99 None p99.9 None ns negative 0, jitter(p99-p50) None ns, receipts N/A, cpu/1k 1970000000.0 ns, rss/conn 120422.4 B, lo_tx 1796122, idle_cpu_ns/session receiver=0.0/server=30000.0
  - Paired blocks (QUIC - TCP): b0 p99Δ=None ns rssΔ=160423.93600000005 B cpuΔ=2610000000.0 ns; b1 p99Δ=None ns rssΔ=169041.91999999998 B cpuΔ=2510000000.0 ns; b2 p99Δ=None ns rssΔ=170905.6 B cpuΔ=2610000000.0 ns; b3 p99Δ=None ns rssΔ=170708.99199999997 B cpuΔ=2590000000.0 ns; b4 p99Δ=None ns rssΔ=172843.008 B cpuΔ=2420000000.0 ns

### ipv6
- **tcp_tls13**: valid 5/5 blocks  - block 0 (PASS): sessions 20/20, handshake p99 2819124 ns, E2E n=1000 p50 280341 p99 478466 p99.9 506098 ns negative 0, jitter(p99-p50) 198125 ns, receipts 1000, cpu/1k 8000000000.0 ns, rss/conn 6563635.2 B, lo_tx 554159
  - block 1 (PASS): sessions 20/20, handshake p99 2951013 ns, E2E n=1000 p50 272555 p99 411537 p99.9 464456 ns negative 0, jitter(p99-p50) 138982 ns, receipts 1000, cpu/1k 8000000000.0 ns, rss/conn 6568345.6 B, lo_tx 554163
  - block 2 (PASS): sessions 20/20, handshake p99 3302445 ns, E2E n=1000 p50 274032 p99 501571 p99.9 577464 ns negative 0, jitter(p99-p50) 227539 ns, receipts 1000, cpu/1k 7000000000.0 ns, rss/conn 6572441.6 B, lo_tx 554153
  - block 3 (PASS): sessions 20/20, handshake p99 2667649 ns, E2E n=1000 p50 277854 p99 483962 p99.9 548043 ns negative 0, jitter(p99-p50) 206108 ns, receipts 1000, cpu/1k 7500000000.0 ns, rss/conn 6564044.8 B, lo_tx 554247
  - block 4 (PASS): sessions 20/20, handshake p99 3361456 ns, E2E n=1000 p50 273411 p99 482014 p99.9 587222 ns negative 0, jitter(p99-p50) 208603 ns, receipts 1000, cpu/1k 8500000000.0 ns, rss/conn 6570393.6 B, lo_tx 554004
  - Paired blocks (QUIC - TCP): b0 p99Δ=594322 ns rssΔ=241664.0 B cpuΔ=7000000000.0 ns; b1 p99Δ=404136 ns rssΔ=266854.4000000004 B cpuΔ=6000000000.0 ns; b2 p99Δ=549339 ns rssΔ=428236.80000000075 B cpuΔ=8000000000.0 ns; b3 p99Δ=340753 ns rssΔ=255795.2000000002 B cpuΔ=7000000000.0 ns; b4 p99Δ=383598 ns rssΔ=380108.80000000075 B cpuΔ=6500000000.0 ns

### loss-0
- **tcp_tls13**: valid 5/5 blocks  - block 0 (PASS): sessions 20/20, handshake p99 3039630 ns, E2E n=1000 p50 275694 p99 465932 p99.9 497973 ns negative 0, jitter(p99-p50) 190238 ns, receipts 1000, cpu/1k 8000000000.0 ns, rss/conn 6556876.8 B, lo_tx 502045
  - block 1 (PASS): sessions 20/20, handshake p99 2929943 ns, E2E n=1000 p50 270208 p99 435478 p99.9 484040 ns negative 0, jitter(p99-p50) 165270 ns, receipts 1000, cpu/1k 7000000000.0 ns, rss/conn 6566502.4 B, lo_tx 502036
  - block 2 (PASS): sessions 20/20, handshake p99 3665089 ns, E2E n=1000 p50 278961 p99 443722 p99.9 485330 ns negative 0, jitter(p99-p50) 164761 ns, receipts 1000, cpu/1k 8000000000.0 ns, rss/conn 6567731.2 B, lo_tx 502196
  - block 3 (PASS): sessions 20/20, handshake p99 3482254 ns, E2E n=1000 p50 285360 p99 432848 p99.9 458215 ns negative 0, jitter(p99-p50) 147488 ns, receipts 1000, cpu/1k 8000000000.0 ns, rss/conn 6552166.4 B, lo_tx 502088
  - block 4 (PASS): sessions 20/20, handshake p99 3548870 ns, E2E n=1000 p50 282694 p99 443026 p99.9 484885 ns negative 0, jitter(p99-p50) 160332 ns, receipts 1000, cpu/1k 8000000000.0 ns, rss/conn 6563635.2 B, lo_tx 502195
  - Paired blocks (QUIC - TCP): b0 p99Δ=312631 ns rssΔ=259072.0 B cpuΔ=7000000000.0 ns; b1 p99Δ=361418 ns rssΔ=169369.59999999963 B cpuΔ=8000000000.0 ns; b2 p99Δ=332838 ns rssΔ=160768.0 B cpuΔ=7000000000.0 ns; b3 p99Δ=400554 ns rssΔ=175923.19999999925 B cpuΔ=7000000000.0 ns; b4 p99Δ=333684 ns rssΔ=244326.39999999944 B cpuΔ=7000000000.0 ns

### loss-0.1
- **tcp_tls13**: valid 5/5 blocks  - block 0 (PASS): sessions 20/20, handshake p99 3279723 ns, E2E n=1000 p50 278509 p99 103607987 p99.9 186299110 ns negative 0, jitter(p99-p50) 103329478 ns, receipts 1000, cpu/1k 7500000000.0 ns, rss/conn 6573465.6 B, lo_tx 500126
  - block 1 (PASS): sessions 20/20, handshake p99 3597913 ns, E2E n=1000 p50 285879 p99 3146942 p99.9 182853822 ns negative 0, jitter(p99-p50) 2861063 ns, receipts 1000, cpu/1k 7500000000.0 ns, rss/conn 6560153.6 B, lo_tx 501070
  - block 2 (PASS): sessions 20/20, handshake p99 2537824 ns, E2E n=1000 p50 288399 p99 521057 p99.9 163103616 ns negative 0, jitter(p99-p50) 232658 ns, receipts 1000, cpu/1k 7500000000.0 ns, rss/conn 6567116.8 B, lo_tx 501310
  - block 3 (PASS): sessions 20/20, handshake p99 2770142 ns, E2E n=1000 p50 287158 p99 2235670 p99.9 182326215 ns negative 1, jitter(p99-p50) 1948512 ns, receipts 1000, cpu/1k 8500000000.0 ns, rss/conn 6568345.6 B, lo_tx 501366
  - block 4 (PASS): sessions 20/20, handshake p99 3239518 ns, E2E n=1000 p50 269267 p99 21704504 p99.9 202236754 ns negative 1, jitter(p99-p50) 21435237 ns, receipts 1000, cpu/1k 8000000000.0 ns, rss/conn 6563225.6 B, lo_tx 501804
  - Paired blocks (QUIC - TCP): b0 p99Δ=-102061186 ns rssΔ=262348.80000000075 B cpuΔ=8000000000.0 ns; b1 p99Δ=-2414097 ns rssΔ=253952.0 B cpuΔ=8000000000.0 ns; b2 p99Δ=212213 ns rssΔ=236134.40000000037 B cpuΔ=7500000000.0 ns; b3 p99Δ=-1184323 ns rssΔ=168345.60000000056 B cpuΔ=6500000000.0 ns; b4 p99Δ=-20955843 ns rssΔ=272384.0 B cpuΔ=8000000000.0 ns

### loss-1
- **tcp_tls13**: valid 5/5 blocks  - block 0 (PASS): sessions 20/20, handshake p99 205280553 ns, E2E n=1000 p50 289074 p99 205323854 p99.9 308586027 ns negative 0, jitter(p99-p50) 205034780 ns, receipts 1000, cpu/1k 7500000000.0 ns, rss/conn 6568960.0 B, lo_tx 488077
  - block 1 (PASS): sessions 20/20, handshake p99 203854205 ns, E2E n=1000 p50 293019 p99 189478472 p99.9 229540504 ns negative 0, jitter(p99-p50) 189185453 ns, receipts 1000, cpu/1k 7500000000.0 ns, rss/conn 6565273.6 B, lo_tx 487376
  - block 2 (PASS): sessions 20/20, handshake p99 3434114 ns, E2E n=1000 p50 282057 p99 188299007 p99.9 208368301 ns negative 0, jitter(p99-p50) 188016950 ns, receipts 1000, cpu/1k 7500000000.0 ns, rss/conn 6560972.8 B, lo_tx 486072
  - block 3 (PASS): sessions 20/20, handshake p99 211542101 ns, E2E n=1000 p50 306286 p99 252604087 p99.9 412631243 ns negative 0, jitter(p99-p50) 252297801 ns, receipts 1000, cpu/1k 8000000000.0 ns, rss/conn 6567731.2 B, lo_tx 489281
  - block 4 (PASS): sessions 20/20, handshake p99 206626875 ns, E2E n=1000 p50 291510 p99 211882342 p99.9 391536489 ns negative 0, jitter(p99-p50) 211590832 ns, receipts 1000, cpu/1k 7000000000.0 ns, rss/conn 6560768.0 B, lo_tx 491394
  - Paired blocks (QUIC - TCP): b0 p99Δ=-185341781 ns rssΔ=165478.40000000037 B cpuΔ=8500000000.0 ns; b1 p99Δ=-167889895 ns rssΔ=352460.80000000075 B cpuΔ=8000000000.0 ns; b2 p99Δ=-166931892 ns rssΔ=256204.7999999998 B cpuΔ=8000000000.0 ns; b3 p99Δ=-221124237 ns rssΔ=250470.39999999944 B cpuΔ=7500000000.0 ns; b4 p99Δ=-190822250 ns rssΔ=169369.59999999963 B cpuΔ=7500000000.0 ns

### loss-3
- **tcp_tls13**: valid 5/5 blocks  - block 0 (PASS): sessions 20/20, handshake p99 1011342278 ns, E2E n=1000 p50 309790 p99 407685932 p99.9 550575473 ns negative 0, jitter(p99-p50) 407376142 ns, receipts 1000, cpu/1k 7500000000.0 ns, rss/conn 6573056.0 B, lo_tx 472983
  - block 1 (PASS): sessions 20/20, handshake p99 1062541268 ns, E2E n=1000 p50 314353 p99 356760665 p99.9 416942869 ns negative 0, jitter(p99-p50) 356446312 ns, receipts 1000, cpu/1k 7500000000.0 ns, rss/conn 6568345.6 B, lo_tx 464796
  - block 2 (PASS): sessions 20/20, handshake p99 1049396636 ns, E2E n=1000 p50 319949 p99 356541999 p99.9 407584924 ns negative 0, jitter(p99-p50) 356222050 ns, receipts 1000, cpu/1k 7500000000.0 ns, rss/conn 6566912.0 B, lo_tx 468221
  - block 3 (PASS): sessions 20/20, handshake p99 1016304374 ns, E2E n=1000 p50 315145 p99 392172005 p99.9 419320215 ns negative 0, jitter(p99-p50) 391856860 ns, receipts 1000, cpu/1k 6500000000.0 ns, rss/conn 6562406.4 B, lo_tx 474174
  - block 4 (PASS): sessions 20/20, handshake p99 2957495 ns, E2E n=1000 p50 332915 p99 428248525 p99.9 578728337 ns negative 0, jitter(p99-p50) 427915610 ns, receipts 1000, cpu/1k 7500000000.0 ns, rss/conn 6568755.2 B, lo_tx 475795
  - Paired blocks (QUIC - TCP): b0 p99Δ=-376174735 ns rssΔ=367820.7999999998 B cpuΔ=9000000000.0 ns; b1 p99Δ=-315847332 ns rssΔ=170393.60000000056 B cpuΔ=8000000000.0 ns; b2 p99Δ=-319431821 ns rssΔ=363520.0 B cpuΔ=8500000000.0 ns; b3 p99Δ=-358332419 ns rssΔ=170803.19999999925 B cpuΔ=9500000000.0 ns; b4 p99Δ=-367121035 ns rssΔ=175513.59999999963 B cpuΔ=8500000000.0 ns

### mobility
- **quic_stream**: valid 5/5 blocks  - block 0 (PASS): sessions 11/11, handshake p99 6808165 ns, E2E n=200 p50 569645 p99 851036 p99.9 855515 ns negative 0, jitter(p99-p50) 281391 ns, receipts 200, cpu/1k 9090909090.909092 ns, rss/conn 12296192.0 B, lo_tx 281213
  - block 1 (PASS): sessions 11/11, handshake p99 6718686 ns, E2E n=200 p50 388711 p99 709636 p99.9 808272 ns negative 0, jitter(p99-p50) 320925 ns, receipts 200, cpu/1k 9090909090.909092 ns, rss/conn 12103307.636363637 B, lo_tx 280004
  - block 2 (PASS): sessions 11/11, handshake p99 5718841 ns, E2E n=200 p50 448874 p99 816257 p99.9 871722 ns negative 0, jitter(p99-p50) 367383 ns, receipts 200, cpu/1k 9090909090.909092 ns, rss/conn 12228421.818181818 B, lo_tx 281168
  - block 3 (PASS): sessions 11/11, handshake p99 7141092 ns, E2E n=200 p50 515408 p99 776499 p99.9 778463 ns negative 0, jitter(p99-p50) 261091 ns, receipts 200, cpu/1k 10000000000.0 ns, rss/conn 12100701.090909092 B, lo_tx 281549
  - block 4 (PASS): sessions 11/11, handshake p99 9376576 ns, E2E n=200 p50 423807 p99 684789 p99.9 696642 ns negative 0, jitter(p99-p50) 260982 ns, receipts 200, cpu/1k 9090909090.909092 ns, rss/conn 12294702.545454545 B, lo_tx 281539

### quic-stream-limit
- **quic_stream**: valid 1/1 blocks  - block 0 (PASS): sessions 1/1, handshake p99 1762663 ns, E2E n=0 p50 None p99 None p99.9 None ns negative 0, jitter(p99-p50) None ns, receipts N/A, cpu/1k 20000000000.0 ns, rss/conn 87273472.0 B, lo_tx 16963

### reconnect
- **tcp_tls13**: valid 5/5 blocks  - block 0 (PASS): sessions 150/150, handshake p99 10145055 ns, E2E n=0 p50 None p99 None p99.9 None ns negative 0, jitter(p99-p50) None ns, receipts N/A, cpu/1k 1600000000.0 ns, rss/conn 597661.0133333333 B, lo_tx 323918
  - block 1 (PASS): sessions 150/150, handshake p99 9988640 ns, E2E n=0 p50 None p99 None p99.9 None ns negative 0, jitter(p99-p50) None ns, receipts N/A, cpu/1k 1600000000.0 ns, rss/conn 598671.36 B, lo_tx 324177
  - block 2 (PASS): sessions 150/150, handshake p99 10982975 ns, E2E n=0 p50 None p99 None p99.9 None ns negative 0, jitter(p99-p50) None ns, receipts N/A, cpu/1k 1733333333.3333333 ns, rss/conn 597606.4 B, lo_tx 325265
  - block 3 (PASS): sessions 150/150, handshake p99 8666057 ns, E2E n=0 p50 None p99 None p99.9 None ns negative 0, jitter(p99-p50) None ns, receipts N/A, cpu/1k 1533333333.3333333 ns, rss/conn 598644.0533333333 B, lo_tx 325212
  - block 4 (PASS): sessions 150/150, handshake p99 10838372 ns, E2E n=0 p50 None p99 None p99.9 None ns negative 0, jitter(p99-p50) None ns, receipts N/A, cpu/1k 1733333333.3333333 ns, rss/conn 598152.5333333333 B, lo_tx 324594
  - Paired blocks (QUIC - TCP): b0 p99Δ=None ns rssΔ=316347.7333333334 B cpuΔ=1600000000.0 ns; b1 p99Δ=None ns rssΔ=291307.52 B cpuΔ=2133333333.3333335 ns; b2 p99Δ=None ns rssΔ=234700.79999999993 B cpuΔ=1866666666.6666667 ns; b3 p99Δ=None ns rssΔ=228693.33333333337 B cpuΔ=2000000000.0000002 ns; b4 p99Δ=None ns rssΔ=246469.9733333334 B cpuΔ=1866666666.6666667 ns

### sparse-90
- **tcp_tls13**: valid 5/5 blocks  - block 0 (PASS): sessions 200/200, handshake p99 41551002 ns, E2E n=1000 p50 279497 p99 498340 p99.9 586386 ns negative 0, jitter(p99-p50) 218843 ns, receipts 1000, cpu/1k 1950000000.0 ns, rss/conn 689479.68 B, lo_tx 826112
  - block 1 (PASS): sessions 200/200, handshake p99 39968639 ns, E2E n=1000 p50 278371 p99 665761 p99.9 723760 ns negative 0, jitter(p99-p50) 387390 ns, receipts 1000, cpu/1k 1950000000.0 ns, rss/conn 689766.4 B, lo_tx 825526
  - block 2 (PASS): sessions 200/200, handshake p99 49958001 ns, E2E n=1000 p50 262706 p99 416805 p99.9 457061 ns negative 0, jitter(p99-p50) 154099 ns, receipts 1000, cpu/1k 1950000000.0 ns, rss/conn 689090.56 B, lo_tx 826106
  - block 3 (PASS): sessions 200/200, handshake p99 50249230 ns, E2E n=1000 p50 282623 p99 434259 p99.9 471619 ns negative 0, jitter(p99-p50) 151636 ns, receipts 1000, cpu/1k 2200000000.0 ns, rss/conn 688824.32 B, lo_tx 825775
  - block 4 (PASS): sessions 200/200, handshake p99 39136941 ns, E2E n=1000 p50 276526 p99 501570 p99.9 658897 ns negative 0, jitter(p99-p50) 225044 ns, receipts 1000, cpu/1k 1900000000.0 ns, rss/conn 688578.56 B, lo_tx 826204
  - Paired blocks (QUIC - TCP): b0 p99Δ=651453 ns rssΔ=216821.7599999999 B cpuΔ=2800000000.0 ns; b1 p99Δ=329889 ns rssΔ=195727.36 B cpuΔ=2350000000.0 ns; b2 p99Δ=405961 ns rssΔ=216883.19999999995 B cpuΔ=2600000000.0 ns; b3 p99Δ=392820 ns rssΔ=196730.88 B cpuΔ=2550000000.0 ns; b4 p99Δ=322797 ns rssΔ=245575.67999999993 B cpuΔ=2700000000.0 ns

### wan-rtt-bw
- **tcp_tls13**: valid 5/5 blocks  - block 0 (PASS): sessions 10/10, handshake p99 49267539 ns, E2E n=500 p50 32287429 p99 44338828 p99.9 46249821 ns negative 0, jitter(p99-p50) 12051399 ns, receipts 500, cpu/1k 12000000000.0 ns, rss/conn 13046988.8 B, lo_tx 275707
  - block 1 (PASS): sessions 10/10, handshake p99 48313470 ns, E2E n=500 p50 31569077 p99 44611335 p99.9 46838093 ns negative 0, jitter(p99-p50) 13042258 ns, receipts 500, cpu/1k 11000000000.0 ns, rss/conn 13048627.2 B, lo_tx 275497
  - block 2 (PASS): sessions 10/10, handshake p99 47108209 ns, E2E n=500 p50 31913031 p99 44912287 p99.9 46440378 ns negative 0, jitter(p99-p50) 12999256 ns, receipts 500, cpu/1k 12000000000.0 ns, rss/conn 13072384.0 B, lo_tx 275394
  - block 3 (PASS): sessions 10/10, handshake p99 49576081 ns, E2E n=500 p50 32210872 p99 44865809 p99.9 47498001 ns negative 0, jitter(p99-p50) 12654937 ns, receipts 500, cpu/1k 15000000000.0 ns, rss/conn 13043302.4 B, lo_tx 275030
  - block 4 (PASS): sessions 10/10, handshake p99 50422457 ns, E2E n=500 p50 32084041 p99 44761501 p99.9 46798571 ns negative 0, jitter(p99-p50) 12677460 ns, receipts 500, cpu/1k 14000000000.0 ns, rss/conn 13035110.4 B, lo_tx 275444
  - Paired blocks (QUIC - TCP): b0 p99Δ=-19474499 ns rssΔ=271155.19999999925 B cpuΔ=11000000000.0 ns; b1 p99Δ=-21172783 ns rssΔ=256819.20000000112 B cpuΔ=12000000000.0 ns; b2 p99Δ=-20483548 ns rssΔ=237977.59999999963 B cpuΔ=12000000000.0 ns; b3 p99Δ=-20343059 ns rssΔ=276070.4000000004 B cpuΔ=8000000000.0 ns; b4 p99Δ=-19982364 ns rssΔ=278937.5999999996 B cpuΔ=10000000000.0 ns

## Frozen weighted priority contrast
- Weighted relative p99 deltas by block (QUIC - TCP): `[{"block": 0, "weighted_relative_p99_delta_quic_minus_tcp": 0.4283536216910459}, {"block": 1, "weighted_relative_p99_delta_quic_minus_tcp": 0.30263825987691784}, {"block": 2, "weighted_relative_p99_delta_quic_minus_tcp": 0.35467098337085656}, {"block": 3, "weighted_relative_p99_delta_quic_minus_tcp": 0.22315423505640464}, {"block": 4, "weighted_relative_p99_delta_quic_minus_tcp": 0.2872725968714424}]`
- QUIC better on all priority profile/block pairs: `False`
- Consistent resource regression observed: `True`
- Decision follows frozen ADR-001 rule verbatim: no arbitrary percentage threshold; inconclusive or directionally mixed results retain simpler TCP/TLS.
## Datagram (separate unreliable series)
- **datagram-0**: b0 PASS observed_pairs=500 /500 drops=0; b1 PASS observed_pairs=500 /500 drops=0; b2 PASS observed_pairs=500 /500 drops=0; b3 PASS observed_pairs=500 /500 drops=0; b4 PASS observed_pairs=500 /500 drops=0
- **datagram-loss-1**: b0 PASS observed_pairs=498 /500 drops=0; b1 PASS observed_pairs=497 /500 drops=0; b2 PASS observed_pairs=479 /500 drops=0; b3 PASS observed_pairs=496 /500 drops=0; b4 PASS observed_pairs=494 /500 drops=0
- Datagrams are never counted as reliable delivery and have explicit UNKNOWN publication outcome.
## Mobility and stream-limit boundary
- QUIC endpoint rebind: b0 PASS rebinds=1 server_migrations=1; b1 PASS rebinds=1 server_migrations=1; b2 PASS rebinds=1 server_migrations=1; b3 PASS rebinds=1 server_migrations=1; b4 PASS rebinds=1 server_migrations=1
- TCP/TLS connection migration: UNSUPPORTED (4-tuple); reconnect profile measures re-establishment.
- QUIC bounded stream limit=1: b0 PASS (second bidirectional stream blocked until timeout; explicit boundary event).
## Explicit NOT_RUN / UNSUPPORTED / UNKNOWN
- `nat_device_traversal` — NOT_RUN: Isolated unprivileged netns loopback has no NAT/firewall device; shared host/VPN/live network changes are prohibited.
- `mobile_radio_handover` — NOT_RUN: No cellular/mobile interface in the isolated rig; physical networking untouched.
- `tcp_tls_connection_migration` — UNSUPPORTED: TCP/TLS 4-tuple does not support connection migration; reconnect profile measures re-establishment instead.
- `production_identity_jwt_acl_mtls` — NOT_RUN: Prototype transport spike uses test CA server-auth TLS 1.3 only; production identity/ACL/mTLS deferred.
- `h1_multi_host_separate_generator` — NOT_RUN: Single-host isolated loopback rig; H1 separate-generator conditions and physical NIC utilization are UNKNOWN.
- `capacity_model_heldout_V1_V5` — NOT_RUN: Frozen capacity-model validation points preserved untouched; not executed by M0.1d.
- `quic_0rtt` — NOT_RUN: 0-RTT application writes are prohibited by contract and disabled in rustls configuration.

## Reproduce and verify
```sh
cargo build -p rovqet-testkit --bin m0d-transport --locked
python3 benchmarks/run_m0d_transport.py --evidence-dir benchmarks/evidence/m0.1d-transport --profiles benchmarks/m0d-profiles.json --passport benchmarks/m0d-passport.json --pki-dir /tmp/opencode/m0d-pki --binary target/debug/m0d-transport
python3 benchmarks/m0d_oracle.py verify --evidence-dir benchmarks/evidence/m0.1d-transport
python3 -m unittest benchmarks.test_m0d_transport -v
python3 -m unittest discover -s benchmarks -p 'test_*.py'
```
Raw per-run commands, exit codes, environment, exact tc commands/qdisc stats, journals, resource samples, network counters, verdicts, summary and SVG graphs are under this evidence directory; `checksums.sha256` and `manifest.json` seal the artifacts.
