# School deploy, 29 Nov 2026 (bd-gr-05)

What went onto the school cluster on 29 Nov 2026, how each step was checked, and what an apply
from main changes now. Times are UTC. Spark background: [spark-milestones.md](spark-milestones.md)
(S3b, D1). How to run the Jobs again: [infra/k8s/spark/README.md](../infra/k8s/spark/README.md).

## What was deployed

| Component | Applied from | Image | Result |
|---|---|---|---|
| Kafka, auto-create topics off (#18) | main, StatefulSet `kafka` | `cp-kafka:8.4.0` | PASS: down 26 s, 0 restarts, broker logs `auto.create.topics.enable = false` |
| Topic Job `kafka-create-topics` | main | `cp-kafka:8.4.0` | PASS: created the 7 missing topics, left the 5 existing ones alone |
| Recorders, scratch on `/data` (#22) | main, `infra/k8s/spark/school` | `spark-jobs:dede587` | PASS: restart test below |
| `spark-jobs:e02b0e0` | built from origin/main e02b0e0 | public, linux/amd64 | PASS: index `sha256:27507ed9...`; layers 0 to 14 equal to dede587, so the node pulled 0.18 MiB |
| `load-dma`, 2026-10-01 to 10-07 | copy of main's Job, days and image edited by hand | `spark-jobs:dede587` | PASS: 7 CSVs, rows counted two ways |
| `clean-dma`, 2026-10-01 to 10-07 | copy of main's Job, days and image edited by hand | `spark-jobs:e02b0e0` | PASS with one executor OOM that Spark recovered |
| `week-count` (independent count) | not in git that day | `spark-jobs:e02b0e0` | PASS: matches the job on every number |
| AIS producer | by hand from Gerardas' branch, not from main | `pf/ais-producer:issue14-fixes-8aef8a9` | untouched; kept producing through the Kafka restart |

The 7 topics the Job created: `weather.forecast`, `weather.observation`, `ship.prediction`,
`port.outlook`, `alerts`, `analytics.weather_delay`, `eval.metrics`. The cluster now has 12
topics, all of them in the Job; they stay. `ais.position` and `ais.static` kept their settings
(3 partitions, replication 1, delete, 7 days).

Since then on main: the image is `e02b0e0` for everything and the DMA Jobs take their days from
make (#32); the producer's code and manifests are on main (#33).

## Restart test: Kafka

`kafka` was applied at 15:05:57 with one change (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`);
`kafka-0` was Ready at 15:06:23. Snapshot 14:48 to 14:54, checked again 15:08 to 15:09.
Offsets are the recorder's last batch end per partition (0/1/2).

| Check | Before | After | Result |
|---|---|---|---|
| Pod restarts | 0 | 0; only `kafka-0` is new | PASS |
| Recorder `ais.position` | batch 2730, end 6966/6479/8690 | batch 2746, end 7004/6511/8745; batches 2742 to 2746 back to back through the outage | PASS, no gap |
| Recorder `ais.static` | batch 2432, end 1898/2122/2268 | batch 2445, end 1906/2130/2277, back to back | PASS, no gap |
| `/lake/raw` | 90,222,596 B, 12,256 files | 90,650,613 B, 12,329 files | PASS |
| Producer | 323 / 81 produced, 0 reconnects | 342 / 87 produced, 0 reconnects, no `delivery failed` | PASS: the Kafka client buffered the 26 s |
| Schema Registry | Ready | Ready; 4 disconnect trace lines, no ERROR | PASS |
| ksqlDB | Ready | Ready; both persistent queries RUNNING again at 15:06:33, no ERROR | PASS |

Rollback, had it been needed: `kubectl set env sts/kafka KAFKA_AUTO_CREATE_TOPICS_ENABLE-`.

## Restart test: recorders

`infra/k8s/spark/school` was applied at 15:22:20 (the #22 scratch settings: the
`spark-school-conf` ConfigMap and both StatefulSets; image unchanged). Rollouts were done at
15:22:36, executors Running at 15:22:51.

| Check | Before (batch at 15:22:00) | After | Result |
|---|---|---|---|
| `ais.position` | batch 2760, end {0: 7034, 1: 6551, 2: 8788} | batch 2761 starts at {0: 7034, 1: 6551, 2: 8788}, then 2762, 2763 back to back | PASS: no gap, no duplicates |
| `ais.static` | batch 2456, end {0: 1914, 1: 2137, 2: 2286} | batch 2457 starts at {0: 1914, 1: 2137, 2: 2286}, then 2458, 2459 | PASS |
| Pod restarts | 0 | 0; only the recorder drivers and executors are new | PASS |
| ERROR or Exception in the new pods | | 0 | PASS |
| `/lake/raw` | 90,650,613 B | 91,218,128 B, 12,389 files | PASS |

The scratch claims are Bound on `hostpath-custom`: the drivers' `*-0-spark-local` (5Gi,
ephemeral) and the executors' `*-exec-1-pvc-0` (20Gi, on demand, owned by the driver). The
driver logs `Created local directory at /spark-local/blockmgr-...`, and the executors have
`SPARK_LOCAL_DIRS`, `TMPDIR` and `java.io.tmpdir` set to `/spark-local`. At the end of the day the
recorders were at batch 2792 (`ais.position`) and 2484 (`ais.static`).

## The DMA week, 2026-10-01 to 10-07

The rest of October (10-08 to 10-31) followed on 30 Nov: [dma-october.md](dma-october.md).

| Run | Took |
|---|---|
| `load-dma` 10-01 | 28 s (3,840,321,158 B at 170 MB/s) |
| `load-dma` 10-02 to 10-07 | 116 s (20,633,573,243 B; 24,473,894,401 B with 10-01) |
| `clean-dma` 10-01 | 2 min 21 s |
| `clean-dma` 10-02 to 10-07 | 7 min 17 s |
| `week-count` 10-01 to 10-07 | 70 s |

All exited 0. The job's load logs and the independent count (`scripts/week_count.py`: plain
`spark.read.parquet`, none of the repo's code) agree on every number:

| Day | Rows in | Esbjerg rows | Kept | Quarantined | Distinct MMSI | Standardized | Quarantine |
|---|---|---|---|---|---|---|---|
| 10-01 | 21,175,402 | 378,688 | 268,160 | 110,528 | 87 | 7,357,915 B | 3,122,403 B |
| 10-02 | 21,553,740 | 373,282 | 252,027 | 121,255 | 84 | 6,897,821 B | 3,270,054 B |
| 10-03 | 22,295,074 | 350,608 | 250,825 | 99,783 | 72 | 6,718,393 B | 2,741,518 B |
| 10-04 | 17,398,803 | 342,253 | 255,742 | 86,511 | 78 | 6,813,233 B | 2,568,051 B |
| 10-05 | 17,385,692 | 315,316 | 239,269 | 76,047 | 86 | 6,059,599 B | 2,215,103 B |
| 10-06 | 16,965,957 | 361,378 | 268,915 | 92,463 | 89 | 7,172,476 B | 2,784,751 B |
| 10-07 | 18,169,048 | 359,506 | 268,709 | 90,797 | 93 | 7,188,580 B | 2,705,945 B |
| Week | 134,943,716 | 2,481,031 | 1,803,647 | 677,384 | 151 | 48,208,017 B | 19,407,825 B |

Cross-checks:
- **Rows in**: the loader's newline count and the cleaning job's Spark read agree every day. For
  10-01, `hdfs dfs -cat ... | wc -l` gives 21,175,403 too (the header plus 21,175,402 rows).
- **Balance**: Esbjerg rows = kept + quarantined every day (`balanced: true` in each load log).
- **Box**: every kept position is inside the Esbjerg box (lat 55.20 to 55.70, lon 8.00 to 8.60).
- **Sizes**: the WebHDFS byte counts match the load logs.
- **Disk**: Spark's spill (93.7 MB on 10-01) went to the `hostpath-custom` claims, not the node's
  root disk.

10-01 on school gives the same numbers as the local rehearsal of 27 Nov (spark-milestones.md, D1).

### The executor OOM on 10-05, and how Spark recovered

At 15:48:15 executor 2 was OOMKilled (exit 137) while writing the quarantine rows of 10-05. The
standardized rows of that day had already been committed. Spark ran the lost stage again on a
replacement executor (exec-3), and the quarantine write committed once, at 15:48:46. The job
then read 10-05 back from the lake: it balances, and the independent count matches.

The executors had a 1g heap and Spark's default overhead of 384 MiB, so a 1408 MiB pod limit. The
job has no Python UDFs, so the memory that ran out was the JVM's outside the heap (the kernel
killed the pod; it was not a Java OutOfMemoryError). Main now gives `clean-dma` executors
`spark.executor.memoryOverhead=1g` with the heap unchanged: 2 GiB per executor pod (#32).

### A quarantined row counts under every reason that applies

A quarantined row gets every reason that applies, joined by `;` in `reject_reason`
(`spark/common/dma.py`). The load log's `quarantined_by_reason` counts each reason, so its numbers
add up to more than the quarantined rows. For 10-01:

| `reject_reason` | Rows |
|---|---|
| `duplicate` | 86,262 |
| `mmsi_invalid;duplicate` | 14,898 |
| `mmsi_invalid` | 9,323 |
| `position_impossible` | 29 |
| `mmsi_invalid;position_impossible` | 13 |
| `position_impossible;duplicate` | 3 |
| **Quarantined rows** | **110,528** |

Per reason that is `duplicate` 101,163, `mmsi_invalid` 24,234 and `position_impossible` 45, so
125,442 in all: 14,914 rows have two reasons. `week_count.py` counts by the exact string, so its
lines add up to the quarantined rows.

### Kept rows that are identical in the kept columns

On every day, 16 to 78 kept rows (0.006 to 0.03 %) have the same values in all 20 kept columns
as another kept row. They are not duplicates by the job's rule, which compares all 26 raw DMA
columns, so they differ in a column the standardized schema drops. A later de-duplication on the
kept columns would merge them. `week_count.py` shows them as `kept_exact_duplicates`.

### Spark's clean-up at shutdown

Every `clean-dma` run ends with 4 ERROR lines: Spark deletes its executor pods, Services,
ConfigMaps and claims by label (`deletecollection`), and the `spark` Role doesn't have that verb.
Our account can't grant it either: a server-side dry run of the Role with `deletecollection` is
refused ("attempting to grant RBAC permissions not currently held"), so only the course admin
could add it. The objects are owned by the driver pod and go with it: `make k8s-dma-cleanup`.

## Cluster notes

- The node's root disk is shared by every group and was falling at the end of the day: 2.826 GiB
  free at 15:54, 1.178 GiB at 15:59:54. The kubelet evicts pods at 1 GiB. Our 12 pods used 86 MiB
  of it; most belonged to other namespaces. During our runs it never went below 2.8 GiB.
- HDFS is on the separate data disk (6.8 TB, about 5.0 TB free), with `dfs.replication 1`.

## Main against the cluster after this

Rendered from main and diffed server-side (`kubectl diff`) against bd-gr-05:

| Object | Difference | Accepted because |
|---|---|---|
| Recorder StatefulSets | image `dede587` on the cluster, `e02b0e0` on main | the recorder code is the same in both; the next apply of `infra/k8s/spark/school` restarts both recorders once, as in the test above |
| `ais-producer` Deployment and Service (once #33 is merged) | main adds the labels `part-of`, `component`, `layer`, `env`, and strategy `Recreate` | two producers must never subscribe at once; the next apply restarts the producer once |
| Jobs `cassandra-init`, `kafka-create-topics` | not on the cluster | they delete themselves after they finish (`ttlSecondsAfterFinished`); an apply runs them again, which changes nothing |

Everything else main renders for the school cluster is identical to what runs there. The
other way round, the only objects on the cluster that main doesn't render are the course's
(`bd-gr-05-sa`, `bd-gr-05-role` and its RoleBinding, `default`, `kube-root-ca.crt`) and the
`spark-exec-*` ConfigMaps of the running recorders, which their driver pods own.
