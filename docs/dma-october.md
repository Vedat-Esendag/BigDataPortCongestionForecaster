# DMA October 2026 on school (bd-gr-05)

All 31 days of October 2026 are loaded into `/lake/landing/dma` and cleaned into
`/lake/standardized/ais_positions/source=dma` (and `/lake/quarantine`) on the school cluster.
10-01 to 10-07 were done on 29 Nov ([school-deploy-2026-11-29.md](school-deploy-2026-11-29.md));
10-08 to 10-31 on 30 Nov, the first run of `make k8s-dma-load` / `k8s-dma-clean` /
`k8s-week-count` / `k8s-dma-cleanup` (`infra/k8s/spark/school/run-dma.sh`, #32) on the cluster.
Times are UTC. Image `spark-jobs:e02b0e0` for all three Jobs.
August, September and November followed the same day: [dma-august-to-november.md](dma-august-to-november.md).

## How it ran (30 Nov)

Four chunks, one Job at a time. Before each Job the node's root disk had to have 2 GiB free.

| Chunk | load-dma | clean-dma | week-count | Result |
|---|---|---|---|---|
| 10-08 to 10-14 | 2 min 3 s | 7 min 19 s | 76 s | PASS, one task OOM that Spark retried (below) |
| 10-15 to 10-21 | 2 min 4 s | 7 min 20 s | 75 s | PASS |
| 10-22 to 10-28 | 2 min 13 s | 7 min 13 s | 70 s | PASS |
| 10-29 to 10-31 | 1 min 12 s | 4 min 10 s | 62 s | PASS |
| Recount 10-01 to 10-31 | | | 2 min 23 s | PASS |

Checks after each chunk, all passed:
- **load-dma**: Job Complete, exit 0. One CSV per day in landing, its WebHDFS size equal to the
  load log, no `.tmp` files.
- **clean-dma**: Job Complete; driver, both executors and the submit pod Succeeded with 0
  restarts. `balanced: true` every day (Esbjerg rows = kept + quarantined). One standardized
  file, one quarantine file and one load log per day; their sizes equal the load log.
- **week-count** against each day's load log in the lake: kept, quarantined, distinct MMSI,
  quarantined rows per reason, and every kept position inside the Esbjerg box. Rows in: the
  loader's newline count equals the cleaning job's Spark read.
- **cleanup**: the driver pod deleted, and with it its executors, Services, ConfigMaps and PVCs.

At the end, `week-count` over all 31 days gave the same numbers as the four chunk counts, and
10-01 to 10-07 are unchanged from 29 Nov.

The root disk had 3.76 GiB free at the start and never less than 3.34 GiB. No evictions.
Spark's spill (1.72 GB over the month) went to the `hostpath-custom` claims. Landing grew by
73,040,812,681 B (24 CSVs) to 97,514,707,082 B for the month.

## October, per day

The cleaning job's load logs; the independent count matches them on every number.

| Day | Rows in | Esbjerg rows | Kept | Quarantined | Distinct MMSI | Standardized | Quarantine |
|---|---|---|---|---|---|---|---|
| 10-01 | 21,175,402 | 378,688 | 268,160 | 110,528 | 87 | 7,357,915 B | 3,122,403 B |
| 10-02 | 21,553,740 | 373,282 | 252,027 | 121,255 | 84 | 6,897,821 B | 3,270,054 B |
| 10-03 | 22,295,074 | 350,608 | 250,825 | 99,783 | 72 | 6,718,393 B | 2,741,518 B |
| 10-04 | 17,398,803 | 342,253 | 255,742 | 86,511 | 78 | 6,813,233 B | 2,568,051 B |
| 10-05 | 17,385,692 | 315,316 | 239,269 | 76,047 | 86 | 6,059,599 B | 2,215,103 B |
| 10-06 | 16,965,957 | 361,378 | 268,915 | 92,463 | 89 | 7,172,476 B | 2,784,751 B |
| 10-07 | 18,169,048 | 359,506 | 268,709 | 90,797 | 93 | 7,188,580 B | 2,705,945 B |
| 10-08 | 17,259,276 | 388,353 | 296,134 | 92,219 | 94 | 7,739,681 B | 2,746,652 B |
| 10-09 | 15,714,117 | 379,496 | 273,151 | 106,345 | 85 | 6,919,926 B | 3,085,780 B |
| 10-10 | 16,349,892 | 351,746 | 251,858 | 99,888 | 82 | 6,364,443 B | 2,901,450 B |
| 10-11 | 15,768,156 | 342,108 | 256,771 | 85,337 | 85 | 6,824,228 B | 2,566,548 B |
| 10-12 | 16,088,401 | 330,218 | 237,190 | 93,028 | 82 | 6,251,103 B | 2,682,837 B |
| 10-13 | 16,575,849 | 364,376 | 261,340 | 103,036 | 76 | 6,624,547 B | 2,904,773 B |
| 10-14 | 16,734,128 | 373,620 | 265,469 | 108,151 | 85 | 6,795,831 B | 3,067,069 B |
| 10-15 | 17,225,628 | 364,935 | 279,768 | 85,167 | 84 | 7,332,545 B | 2,525,256 B |
| 10-16 | 17,272,233 | 394,977 | 288,554 | 106,423 | 89 | 7,579,335 B | 3,135,087 B |
| 10-17 | 16,298,690 | 367,720 | 271,621 | 96,099 | 82 | 6,921,105 B | 2,796,689 B |
| 10-18 | 16,826,371 | 363,128 | 261,534 | 101,594 | 76 | 6,877,773 B | 2,932,830 B |
| 10-19 | 16,677,275 | 339,214 | 252,081 | 87,133 | 80 | 6,768,758 B | 2,524,879 B |
| 10-20 | 16,424,460 | 330,029 | 249,495 | 80,534 | 84 | 6,708,104 B | 2,389,121 B |
| 10-21 | 16,515,558 | 357,342 | 256,620 | 100,722 | 84 | 6,821,963 B | 2,938,380 B |
| 10-22 | 16,511,918 | 333,611 | 234,326 | 99,285 | 79 | 6,246,395 B | 2,914,180 B |
| 10-23 | 16,863,945 | 323,577 | 231,397 | 92,180 | 81 | 6,210,822 B | 2,694,607 B |
| 10-24 | 16,083,834 | 309,429 | 227,365 | 82,064 | 75 | 6,142,272 B | 2,460,656 B |
| 10-25 | 15,591,546 | 309,705 | 214,269 | 95,436 | 72 | 5,347,029 B | 2,684,029 B |
| 10-26 | 15,808,081 | 317,197 | 220,674 | 96,523 | 78 | 5,594,363 B | 2,763,019 B |
| 10-27 | 16,968,814 | 329,531 | 239,904 | 89,627 | 84 | 6,455,091 B | 2,655,459 B |
| 10-28 | 18,939,340 | 355,296 | 266,512 | 88,784 | 77 | 7,578,470 B | 2,648,271 B |
| 10-29 | 18,016,041 | 337,189 | 264,430 | 72,759 | 64 | 7,356,023 B | 2,200,681 B |
| 10-30 | 18,577,128 | 298,943 | 229,443 | 69,500 | 63 | 6,074,061 B | 2,061,477 B |
| 10-31 | 17,761,396 | 339,009 | 246,134 | 92,875 | 68 | 6,362,863 B | 2,624,291 B |
| **October** | **537,795,793** | **10,781,780** | **7,879,687** | **2,902,093** | **252** | **208,104,748 B** | **84,311,846 B** |

Distinct MMSI for the month is counted over all days, not summed. Over the month, 2,617,870
quarantined rows have the reason `duplicate`, 554,291 `mmsi_invalid` and 794
`position_impossible` (a row can have more than one, see the 29 Nov doc). Per day, 6 to 86 kept
rows are identical in all kept columns (`kept_exact_duplicates`).

## The task OOM on 10-14

At 12:16:58, while cleaning 10-14, task 0 of a 200-task `count` stage failed on executor 2 with
`SparkOutOfMemoryError: [UNABLE_TO_ACQUIRE_MEMORY] Unable to acquire 65536 bytes of memory,
got 0`, in the sort that feeds a window (`UnsafeExternalRowSorter`, `WindowEvaluatorFactory`).
Spark ran the task again on the same executor and it finished 5 s later. 10-14 balances and the
independent count matches.

This is not the 10-05 OOM of 29 Nov: that was the kernel killing an executor pod for memory
outside the heap, which the `memoryOverhead=1g` of #32 fixed. This one is the executor's heap
(1g, shared by 2 task slots). The cause is `in_file = Window.partitionBy("day")` in
`spark/common/dma.py`: it puts all of a day's port rows (about 390 thousand) into one task,
which then runs both windows of `standardize`. It happened once in 24 days, with no other lost
tasks. A task gets 4 tries, so a chunk would only fail if it happened 4 times in a row, and a
re-run replaces only the selected days.

PR #36 numbers `line_no` per split instead, with the same results (a test, and a local re-run of
10-14 that is identical to main row for row). It is meant to be merged before September.

## run-dma.sh on the cluster

It worked as intended. Every run after the first replaced the finished Job of the same name
("Replacing the finished Job ..."), refreshed the script ConfigMap (unchanged, as the scripts
didn't change), and `cleanup` deleted only the clean-dma driver and what it owns. One change: the driver's log is the only record of lost tasks and executor OOMs (the
load logs in the lake don't have them) and `cleanup` deleted it with the pod; it now saves the
log to `data/logs/dma/` first and prints the number of lost tasks.

One caveat for whoever follows a run: a Complete `clean-dma` Job means spark-submit exited 0;
check that the driver pod is Succeeded and that each day's load log says `balanced: true`.
