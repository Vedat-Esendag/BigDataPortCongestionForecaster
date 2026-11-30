# DMA August to November 2026 on school (bd-gr-05)

The school lake now holds DMA AIS for 2026-08-01 to 2026-11-27, 119 days in all: raw CSVs in
`/lake/landing/dma`, Esbjerg rows in `/lake/standardized/ais_positions/source=dma`, rejects in
`/lake/quarantine`. October is in [dma-october.md](dma-october.md); this page adds September,
November and August, all run on 30 Nov 2026 with `make k8s-dma-load` / `k8s-dma-clean` /
`k8s-week-count` / `k8s-dma-cleanup` in 7-day chunks, one Job at a time. Times are UTC.

## Four months

| Month | Days | Rows in | Esbjerg rows | Kept | Quarantined | Distinct MMSI | Landing | Standardized | Quarantine |
|---|---|---|---|---|---|---|---|---|---|
| August | 31 | 691,066,837 | 10,925,528 | 8,208,981 | 2,716,547 | 341 | 123.6 GB | 221.5 MB | 80.4 MB |
| September | 30 | 574,182,037 | 10,773,799 | 8,190,781 | 2,583,018 | 280 | 103.3 GB | 218.1 MB | 78.2 MB |
| October | 31 | 537,795,793 | 10,781,780 | 7,879,687 | 2,902,093 | 252 | 97.5 GB | 208.1 MB | 84.3 MB |
| November (to 11-27) | 27 | 453,507,485 | 9,358,878 | 6,808,672 | 2,550,206 | 229 | 82.3 GB | 181.7 MB | 73.6 MB |
| **4 months** | **119** | **2,256,552,152** | **41,839,985** | **31,088,121** | **10,751,864** | | **406.8 GB** | **829.4 MB** | **316.5 MB** |

- Every one of the 119 days balances (Esbjerg rows = kept + quarantined), and the independent
  count (`scripts/week_count.py`) agrees with each day's load log on every number.
- 1.85 % of the rows DMA publishes are Esbjerg rows; 74.3 % of those are kept.
- Distinct MMSI is counted per month over that month's days; ships seen in several months count
  in each, so the months don't add up and there is no 4-month figure here.
- November stops at 11-27: DMA publishes a day about 3 days late, and 11-28 to 11-30 gave 404
  on 30 Nov.
- Sizes: landing 406,778,356,679 B, standardized 829,380,185 B, quarantine 316,478,641 B.

## How it ran

| Month | Image | Chunks | load per 7 days | clean per 7 days | week-count | Recount | Lost tasks | Task OOMs |
|---|---|---|---|---|---|---|---|---|
| September | `e02b0e0` | 5 | 2:06 to 2:23 | 7:32 to 7:49 | 1:10 to 1:13 | 2:34, PASS | 0 | 0 |
| November | `e02b0e0` | 4 | 1:59 to 2:22 | 7:01 to 7:55 | 1:08 to 1:17 | 2:25, PASS | 0 | 0 |
| August | `91da1bd` (#36) | 5 | loaded earlier, see below | 8:11 to 9:57 | 1:13 to 1:19 | 2:33, PASS | 1 | 0 |

After every chunk: load-dma Complete with one CSV per day in landing, its size equal to the load
log and no `.tmp` files; clean-dma Complete with the driver, both executors and the submit pod
Succeeded and 0 restarts; `balanced: true` and one standardized file, one quarantine file and
one load log per day, with sizes equal to the load log; the week-count matching the load logs
(kept, quarantined, distinct MMSI, rows per reject reason, every kept position inside the
Esbjerg box, rows in equal to the loader's newline count); and cleanup removing the driver
with its executors, Services, ConfigMaps and PVCs. Each month's recount over all its days
equals the chunk counts. The checks are the ones in [dma-october.md](dma-october.md).

The root disk never went below 4.3 GiB during these runs (39 GiB free after 14:10), so the
2 GiB gate before each Job never had to wait. Nothing in landing was deleted or reloaded.

### August's landing

The 31 August CSVs were loaded by a `load-dma` Job for 08-01 to 08-31 that ran 15:45 to 15:58,
between November and the merge of #39, and was not started from this run. It is the repo's
loader (the `load-dma-script` ConfigMap equal to `scripts/load_dma.py` on main), exit 0, all 31
days `ok`. Rather than load August a second time, its log was checked against the lake the same
way (one CSV per day, sizes equal, no `.tmp` files) and used for the rows-in check.

## #36 on the cluster (August)

August is the first run of #36 on school (`spark-jobs:91da1bd`; `line_no` numbered per split,
no window over a whole day).

| | `e02b0e0` (September to November, 88 days) | `91da1bd` (August, 31 days) |
|---|---|---|
| Task OOMs | 1 (10-14) | 0 |
| Spill per day | 24 to 115 MB, every day | 0 on 25 days, 35 to 52 MB on 6 |
| Spill per month | 1.6 to 2.1 GB | 271 MB |
| clean-dma per 7 days | 7:01 to 7:55 | 8:11 to 9:57 |

| August chunk | clean-dma | Lost tasks | Spill |
|---|---|---|---|
| 08-01 to 08-07 | 8:38 | 0 | 0 MB |
| 08-08 to 08-14 | 9:35 | 0 | 78 MB |
| 08-15 to 08-21 | 8:11 | 0 | 100 MB |
| 08-22 to 08-28 | 9:57 | 1 | 47 MB |
| 08-29 to 08-31 | 4:14 | 0 | 46 MB |

Spill went almost to zero, as expected with no day-wide sort. The cost is time: a 7-day chunk
takes 1 to 2 minutes longer, the three shuffles of the port rows that #36 describes.

The one lost task (08-22 to 08-28): at 17:56:28 executor 1 had sent no heartbeat for 156 s
(timeout 120 s), so Spark removed it and started a replacement (exec-3). A task reading its
shuffle output then failed with `FetchFailed`, and Spark recomputed it. 08-24 took 123 s instead
of about 65 s; the chunk passed every check. There is no `OutOfMemoryError` and no exit code 137
in the driver log, and the executor pod and its events were gone, so the cause is not known; a
long pause in the JVM or on the shared node is the likely one.

## September, per day

| Day | Rows in | Esbjerg rows | Kept | Quarantined | Distinct MMSI | Standardized | Quarantine |
|---|---|---|---|---|---|---|---|
| 09-01 | 18,658,332 | 351,200 | 269,921 | 81,279 | 78 | 7,251,240 B | 2,512,682 B |
| 09-02 | 17,809,363 | 368,586 | 276,361 | 92,225 | 79 | 7,217,529 B | 2,806,582 B |
| 09-03 | 17,677,807 | 365,939 | 263,355 | 102,584 | 71 | 6,890,474 B | 3,055,290 B |
| 09-04 | 17,413,049 | 369,675 | 264,443 | 105,232 | 77 | 6,768,535 B | 3,110,766 B |
| 09-05 | 16,420,337 | 383,812 | 275,810 | 108,002 | 68 | 6,915,803 B | 3,205,251 B |
| 09-06 | 17,668,178 | 339,608 | 252,906 | 86,702 | 73 | 6,659,109 B | 2,651,688 B |
| 09-07 | 21,998,775 | 317,781 | 249,273 | 68,508 | 73 | 6,939,417 B | 2,196,793 B |
| 09-08 | 18,540,793 | 339,701 | 257,045 | 82,656 | 87 | 6,960,240 B | 2,550,383 B |
| 09-09 | 17,289,428 | 352,677 | 272,421 | 80,256 | 89 | 7,321,695 B | 2,499,727 B |
| 09-10 | 16,858,112 | 344,329 | 264,967 | 79,362 | 83 | 7,043,015 B | 2,433,510 B |
| 09-11 | 19,065,231 | 349,328 | 262,717 | 86,611 | 76 | 7,028,047 B | 2,642,968 B |
| 09-12 | 20,135,557 | 381,309 | 288,539 | 92,770 | 97 | 7,887,743 B | 2,835,766 B |
| 09-13 | 18,469,096 | 404,130 | 305,430 | 98,700 | 98 | 8,208,377 B | 2,999,512 B |
| 09-14 | 18,231,097 | 368,688 | 278,185 | 90,503 | 88 | 7,549,652 B | 2,781,603 B |
| 09-15 | 18,479,837 | 318,934 | 249,450 | 69,484 | 74 | 6,769,257 B | 2,144,372 B |
| 09-16 | 17,806,145 | 366,518 | 279,582 | 86,936 | 78 | 7,464,307 B | 2,676,901 B |
| 09-17 | 17,547,320 | 351,505 | 272,909 | 78,596 | 80 | 7,287,721 B | 2,433,268 B |
| 09-18 | 17,847,434 | 383,267 | 295,104 | 88,163 | 91 | 7,694,649 B | 2,663,910 B |
| 09-19 | 17,326,091 | 391,102 | 297,288 | 93,814 | 81 | 7,729,015 B | 2,842,071 B |
| 09-20 | 16,680,496 | 352,337 | 270,053 | 82,284 | 76 | 6,923,527 B | 2,500,638 B |
| 09-21 | 18,104,964 | 352,906 | 279,930 | 72,976 | 83 | 7,182,577 B | 2,201,682 B |
| 09-22 | 25,903,159 | 325,221 | 266,412 | 58,809 | 86 | 7,321,640 B | 1,845,476 B |
| 09-23 | 19,499,160 | 377,837 | 295,036 | 82,801 | 93 | 8,033,119 B | 2,548,666 B |
| 09-24 | 17,612,827 | 443,000 | 341,657 | 101,343 | 87 | 8,981,129 B | 3,047,556 B |
| 09-25 | 18,273,413 | 349,556 | 276,547 | 73,009 | 84 | 7,505,986 B | 2,295,122 B |
| 09-26 | 19,384,185 | 358,171 | 288,197 | 69,974 | 78 | 7,846,262 B | 2,241,395 B |
| 09-27 | 21,197,275 | 340,697 | 247,627 | 93,070 | 71 | 6,635,684 B | 2,753,683 B |
| 09-28 | 20,279,596 | 331,723 | 255,447 | 76,276 | 80 | 6,822,506 B | 2,298,184 B |
| 09-29 | 27,327,663 | 327,519 | 230,204 | 97,315 | 72 | 6,138,492 B | 2,532,750 B |
| 09-30 | 24,677,317 | 366,743 | 263,965 | 102,778 | 85 | 7,171,405 B | 2,908,497 B |
| **September** | **574,182,037** | **10,773,799** | **8,190,781** | **2,583,018** | **280** | **218,148,152 B** | **78,216,692 B** |

## November, per day

| Day | Rows in | Esbjerg rows | Kept | Quarantined | Distinct MMSI | Standardized | Quarantine |
|---|---|---|---|---|---|---|---|
| 11-01 | 15,981,609 | 335,394 | 254,172 | 81,222 | 70 | 6,576,587 B | 2,404,298 B |
| 11-02 | 15,651,941 | 341,552 | 259,155 | 82,397 | 85 | 6,830,170 B | 2,448,056 B |
| 11-03 | 18,616,857 | 350,385 | 247,447 | 102,938 | 77 | 6,616,540 B | 2,874,669 B |
| 11-04 | 28,236,056 | 399,614 | 262,286 | 137,328 | 84 | 7,041,832 B | 3,663,472 B |
| 11-05 | 24,882,731 | 366,568 | 257,334 | 109,234 | 89 | 6,987,469 B | 3,023,213 B |
| 11-06 | 20,125,244 | 413,397 | 268,053 | 145,344 | 79 | 7,223,023 B | 3,796,627 B |
| 11-07 | 17,547,362 | 406,840 | 274,310 | 132,530 | 70 | 7,211,126 B | 3,488,058 B |
| 11-08 | 15,453,330 | 345,296 | 255,914 | 89,382 | 73 | 6,743,401 B | 2,588,668 B |
| 11-09 | 16,129,685 | 367,941 | 274,608 | 93,333 | 85 | 7,551,992 B | 2,731,157 B |
| 11-10 | 16,116,848 | 360,996 | 268,097 | 92,899 | 82 | 7,424,362 B | 2,740,510 B |
| 11-11 | 17,033,149 | 347,080 | 262,464 | 84,616 | 81 | 7,136,703 B | 2,550,449 B |
| 11-12 | 15,966,338 | 373,348 | 276,153 | 97,195 | 87 | 7,047,807 B | 2,828,930 B |
| 11-13 | 15,105,033 | 353,880 | 262,217 | 91,663 | 90 | 6,669,310 B | 2,651,713 B |
| 11-14 | 15,560,500 | 328,888 | 238,839 | 90,049 | 79 | 6,317,813 B | 2,627,418 B |
| 11-15 | 15,565,393 | 326,098 | 235,391 | 90,707 | 73 | 6,254,526 B | 2,631,218 B |
| 11-16 | 15,321,539 | 325,119 | 236,658 | 88,461 | 80 | 6,061,542 B | 2,585,499 B |
| 11-17 | 15,302,696 | 359,618 | 266,948 | 92,670 | 84 | 7,238,446 B | 2,741,333 B |
| 11-18 | 15,259,153 | 364,696 | 268,744 | 95,952 | 77 | 7,322,359 B | 2,845,026 B |
| 11-19 | 15,794,165 | 339,048 | 254,911 | 84,137 | 73 | 6,999,352 B | 2,530,717 B |
| 11-20 | 16,117,053 | 302,313 | 226,478 | 75,835 | 68 | 5,983,310 B | 2,227,604 B |
| 11-21 | 15,573,119 | 322,991 | 235,210 | 87,781 | 66 | 6,152,198 B | 2,539,702 B |
| 11-22 | 15,058,275 | 310,418 | 232,104 | 78,314 | 69 | 6,403,669 B | 2,334,978 B |
| 11-23 | 15,055,833 | 292,295 | 223,804 | 68,491 | 71 | 6,013,274 B | 2,081,099 B |
| 11-24 | 15,155,028 | 286,259 | 213,371 | 72,888 | 74 | 5,792,101 B | 2,182,457 B |
| 11-25 | 15,419,046 | 314,080 | 230,137 | 83,943 | 81 | 6,220,973 B | 2,541,361 B |
| 11-26 | 15,457,757 | 361,856 | 264,950 | 96,906 | 85 | 7,089,030 B | 2,859,361 B |
| 11-27 | 16,021,745 | 362,908 | 258,917 | 103,991 | 81 | 6,757,921 B | 3,078,901 B |
| **November** | **453,507,485** | **9,358,878** | **6,808,672** | **2,550,206** | **229** | **181,666,836 B** | **73,596,494 B** |

## August, per day

| Day | Rows in | Esbjerg rows | Kept | Quarantined | Distinct MMSI | Standardized | Quarantine |
|---|---|---|---|---|---|---|---|
| 08-01 | 20,349,209 | 304,408 | 235,383 | 69,025 | 82 | 6,553,364 B | 2,152,876 B |
| 08-02 | 20,797,805 | 323,734 | 257,414 | 66,320 | 92 | 7,079,854 B | 2,081,696 B |
| 08-03 | 26,382,409 | 341,086 | 250,370 | 90,716 | 119 | 6,962,111 B | 2,613,834 B |
| 08-04 | 28,701,898 | 355,637 | 256,325 | 99,312 | 103 | 7,208,515 B | 2,813,848 B |
| 08-05 | 20,123,543 | 350,376 | 267,624 | 82,752 | 105 | 7,324,364 B | 2,527,142 B |
| 08-06 | 18,378,706 | 332,000 | 257,426 | 74,574 | 101 | 6,701,128 B | 2,252,375 B |
| 08-07 | 17,008,273 | 332,753 | 263,161 | 69,592 | 101 | 6,938,029 B | 2,137,589 B |
| 08-08 | 22,184,166 | 301,700 | 238,636 | 63,064 | 91 | 6,594,126 B | 1,955,158 B |
| 08-09 | 29,718,190 | 289,105 | 197,654 | 91,451 | 87 | 5,658,866 B | 2,688,201 B |
| 08-10 | 18,834,231 | 341,770 | 267,176 | 74,594 | 94 | 7,086,724 B | 2,255,037 B |
| 08-11 | 17,697,585 | 354,856 | 273,325 | 81,531 | 82 | 7,065,800 B | 2,412,912 B |
| 08-12 | 25,994,512 | 300,703 | 241,207 | 59,496 | 98 | 6,808,161 B | 1,821,842 B |
| 08-13 | 33,986,773 | 347,283 | 249,020 | 98,263 | 100 | 7,143,668 B | 2,809,778 B |
| 08-14 | 36,752,804 | 476,751 | 245,132 | 231,619 | 96 | 6,904,086 B | 5,632,250 B |
| 08-15 | 23,305,039 | 346,538 | 259,959 | 86,579 | 82 | 6,924,775 B | 2,301,000 B |
| 08-16 | 17,675,233 | 334,688 | 263,312 | 71,376 | 86 | 7,008,185 B | 2,189,599 B |
| 08-17 | 17,404,275 | 380,780 | 301,415 | 79,365 | 83 | 7,937,318 B | 2,462,364 B |
| 08-18 | 18,339,061 | 381,343 | 301,619 | 79,724 | 83 | 8,045,252 B | 2,437,845 B |
| 08-19 | 17,568,067 | 392,633 | 305,889 | 86,744 | 94 | 8,245,845 B | 2,692,910 B |
| 08-20 | 18,664,433 | 350,413 | 273,060 | 77,353 | 80 | 7,502,051 B | 2,420,220 B |
| 08-21 | 18,810,440 | 390,263 | 297,599 | 92,664 | 92 | 7,979,393 B | 2,834,551 B |
| 08-22 | 17,456,099 | 380,225 | 280,200 | 100,025 | 80 | 7,183,052 B | 2,947,389 B |
| 08-23 | 19,197,813 | 349,961 | 259,433 | 90,528 | 72 | 6,552,037 B | 2,693,139 B |
| 08-24 | 28,287,139 | 336,071 | 262,051 | 74,020 | 89 | 7,213,398 B | 2,351,539 B |
| 08-25 | 32,661,798 | 365,332 | 270,474 | 94,858 | 86 | 7,430,669 B | 2,858,995 B |
| 08-26 | 27,421,309 | 337,977 | 255,512 | 82,465 | 89 | 6,779,910 B | 2,401,942 B |
| 08-27 | 21,411,087 | 375,778 | 297,267 | 78,511 | 84 | 7,853,220 B | 2,402,657 B |
| 08-28 | 20,011,620 | 399,347 | 299,544 | 99,803 | 89 | 7,961,546 B | 3,035,119 B |
| 08-29 | 19,036,303 | 361,858 | 267,763 | 94,095 | 73 | 7,042,385 B | 2,824,211 B |
| 08-30 | 18,103,465 | 359,416 | 266,932 | 92,484 | 71 | 7,223,529 B | 2,791,506 B |
| 08-31 | 18,803,552 | 330,743 | 247,099 | 83,644 | 75 | 6,549,088 B | 2,554,085 B |
| **August** | **691,066,837** | **10,925,528** | **8,208,981** | **2,716,547** | **341** | **221,460,449 B** | **80,353,609 B** |
