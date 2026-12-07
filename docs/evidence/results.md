# #24 failure tests on school: recorded results (lead, Phase 2)

> Copied on 5 Dec 2026 from `data/logs/failure-tests/results.md` (gitignored), as the evidence for
> [docs/failure-tests.md](../failure-tests.md). One edit: the names of two personal namespaces are
> replaced with "two personal namespaces". The raw files it names (health outputs, endpoint and
> request logs, Job logs) are not in git.

Main at 5be670b. All times UTC. Raw logs in this folder.

## Before the tests (4 Dec 2026)
- 23:35:51 / 23:36:51 `make k8s-health GAP=60` from main: 38 OK, 0 WARN, 0 FAIL (health-main-0-baseline.txt).
- 23:38:34 killed three orphaned `hdfs dfs` client JVMs in hdfs-namenode-0 with SIGTERM (user's OK):
  4570 `-ls -R -h /lake/raw` (started 30 Nov 12:01:54), 9271 and 9317 `-cat` of the 27 Nov DMA CSV
  (1 Dec 17:14:15 and 17:14:25). NameNode PID 59 untouched. Container memory 699,523,072 B ->
  387,051,520 B of 1,073,741,824 B.
- 23:39 `make k8s-health GAP=60`: 38 OK, 0 WARN, 0 FAIL (health-main-1-after-kill.txt).

## Test 1: delete one API pod (5 Dec 2026)
- Gate 23:58:37: root disk 22.56 GiB free, 88.48 % used (rule: run below 90 %); DiskPressure False;
  no one-off driver, no active Job. Health before (23:58:39, GAP=90): 38 OK, 0 WARN, 0 FAIL.
- 00:00:50 `kubectl delete pod/api-7bdfd9f989-bsmc4`; gone 00:00:51.
- Replacement api-7bdfd9f989-ng2mn: created and scheduled 00:00:50, image "already present on
  machine" (no pull), started 00:00:51, Ready 00:01:02 (12 s). 0 restarts.
- Endpoints of Service `api`: 2 ready IPs until 00:00:49; 1 ready (10.1.7.144) from 00:00:50, the
  new IP 10.1.7.88 not ready 00:00:51 to 00:01:01; 2 ready from 00:01:02.
- `GET /api/ready` through svc/dashboard once a second, 00:00:35 to 00:02:02: 81 requests, 81 x 200,
  0 errors. Downtime 0.
- Health after (00:02:05, GAP=90): 38 OK, 0 WARN, 0 FAIL. Both API pods 0 restarts.
- Result: PASS. Undo not needed.

## Test 2: delete the Schema Registry pod (5 Dec 2026)
- Gate 00:14:17: root disk 22.42 GiB free, 88.55 % used; no one-off driver, no active Job.
  Health before (00:14:19, GAP=90): 38 OK, 0 WARN, 0 FAIL.
- Before (00:16:15): 12 subjects, 14 subject versions, ids 1 to 12, compatibility BACKWARD
  (test2-sr-subjects-before.txt). Producer 46,712 (ais.position) / 13,911 (ais.static) sent,
  1 reconnect, /ready 200. Connectors dmi-wind-dkebj-06080, open-meteo-marine-dkebj,
  open-meteo-wind-dkebj RUNNING, each 1 task RUNNING.
- 00:16:27 `kubectl delete pod schema-registry-79b556b667-txvxj`; gone 00:16:29.
- Replacement schema-registry-79b556b667-8j2ws: scheduled 00:16:27, image "already present on
  machine", init container wait-for-kafka done 00:16:29, REST server started 00:16:52.5, Ready
  00:17:01 (34 s after scheduling). Two readiness probes failed during startup (00:16:41
  connection refused, 00:16:52 timeout); 0 restarts.
- Service `schema-registry` endpoints: first empty sample 00:16:28, the new IP back at 00:17:02:
  about 34 s without a Schema Registry.
- After: the same 14 subject versions, ids and BACKWARD (`diff` empty). 120 s later the producer
  was at 46,735 / 13,914 (+23 / +3), still 1 reconnect, /ready 200, 0 "delivery failed" lines; the
  3 connectors and tasks RUNNING; 0 error lines in ksqlDB and Kafka Connect logs in the last 10 min.
  The new Schema Registry log has one Broken pipe exception at 00:16:53: the readiness probe that
  timed out at 00:16:52 had closed its connection.
- Health after (00:19:12, GAP=90): 38 OK, 0 WARN, 0 FAIL; no pod with a restart.
- Result: PASS. Undo not needed.

## Test 3: scalability, clean-dma for 2026-08-01..07 with 1, 2 and 3 executors (5 Dec 2026)
- Same week, same image (spark-jobs:1d621a9), same day, run one after the other: main's clean-dma
  Job rendered by run-dma.sh and patched locally (name clean-dma-scale-x<N>,
  spark.executor.instances=N, LAKE_ROOT=/scratch/scale-test/x<N>, --landing the real
  /lake/landing/dma, --run-id scale-x<N>). Each executor: 2 cores (request 1 CPU, limit 2),
  1g heap + 1g overhead. Input: 7 DMA CSVs, 26,961,522,129 B, 151,741,843 rows.
- Before: health 38 OK, 0 WARN, 0 FAIL (00:26:23); 1 live datanode, safe mode off, 0
  under-replicated. `/scratch/scale-test` created through WebHDFS, owner spark (00:28:21).
- Root disk before each run: 88.55 % (00:28:22), 88.62 % (00:43:12), 88.64 % (00:51:48).

| Executors | Job start to completion | Driver start to finish | Sum of per-day seconds | Driver exit | Counts = lake, 7 of 7 days |
|---|---|---|---|---|---|
| 1 | 00:28:24 to 00:42:58 = 14:34 (874 s) | 00:28:47 to 00:42:53 = 14:06 (846 s) | 808.6 s | 0 | yes |
| 2 | 00:43:14 to 00:51:36 = 8:22 (502 s) | 00:43:34 to 00:51:31 = 7:57 (477 s) | 445.0 s | 0 | yes |
| 3 | 00:51:49 to 00:58:35 = 6:46 (406 s) | 00:52:05 to 00:58:30 = 6:25 (385 s) | 346.6 s | 0 | yes |

| Day | Rows in | Kept | Quarantined | MMSI | x1 s | x2 s | x3 s |
|---|---|---|---|---|---|---|---|
| 2026-08-01 | 20,349,209 | 235,383 | 69,025 | 82 | 133.9 | 84.4 | 73.5 |
| 2026-08-02 | 20,797,805 | 257,414 | 66,320 | 92 | 117.2 | 65.2 | 49.2 |
| 2026-08-03 | 26,382,409 | 250,370 | 90,716 | 119 | 129.8 | 67.4 | 50.7 |
| 2026-08-04 | 28,701,898 | 256,325 | 99,312 | 103 | 137.5 | 73.4 | 56.1 |
| 2026-08-05 | 20,123,543 | 267,624 | 82,752 | 105 | 105.1 | 56.1 | 44.3 |
| 2026-08-06 | 18,378,706 | 257,426 | 74,574 | 101 | 94.5 | 50.0 | 37.5 |
| 2026-08-07 | 17,008,273 | 263,161 | 69,592 | 101 | 90.6 | 48.5 | 35.3 |

- Every day of every run: rows in, kept, quarantined, distinct MMSI and `balanced: true` equal the
  real lake's load log for that day (written 30 Nov by run 20261130T172028Z). Spill 0 except one
  day with 2 executors (2026-08-04, 42,591,021 B). Output sizes: x1 65,352,817 B, x2 65,352,819 B,
  x3 65,352,812 B, 30 files each.
- Speed-up of the per-day work: 1 to 2 executors 1.82x (808.6 / 445.0), 1 to 3 executors 2.33x
  (808.6 / 346.6), 2 to 3 executors 1.28x. Job wall time 1 to 3 executors: 2.15x (874 / 406).
  Same-day 2 executors (445.0 s, 8:22) against the 30 Nov 2-executor run of the same week
  (461.8 s, 8:38): within 4 %.
- After: the real lake's 21 folders of the week have the same modification times (lake_guard),
  and /lake/standardized (362 files, 893,647,599 B), /lake/quarantine (122 files, 354,940,549 B)
  and /lake/landing/dma (119 files, 406,778,356,679 B) are unchanged. `/scratch` deleted
  00:58:41 (`{"boolean":true}`, then FileNotFoundException). Drivers, executors and their claims
  removed by `make k8s-dma-cleanup`; the three Jobs deleted. Driver logs: data/logs/dma/.
- Image: no sign of a pull. The run-1 driver started 23 s after its Job (runs 2 and 3: 20 s, 16 s),
  and free disk fell 0.14 GiB over run 1 (the image is 835 MB). Its events had expired by the time
  they were read.
- Health after (00:58:41, GAP=90): 38 OK, 0 WARN, 0 FAIL. Root disk 88.60 % (01:00:37).
- Result: PASS.

## Test 4: restart cassandra-0 (5 Dec 2026)
- Gate 01:01:19: root disk 22.29 GiB free, 88.62 % used; no one-off driver, no active Job. Claim
  data-cassandra-0 Bound, hostpath-custom (/data), 10Gi. Health before (01:01:21, GAP=90): 38 OK,
  0 WARN, 0 FAIL. Visits through the dashboard: 2,232 (2026-08 751, 09 537, 10 473, 11 471).
- 01:03:33 `kubectl delete pod cassandra-0`. Event Killing 01:03:33; the preStop `nodetool drain`
  logged DRAINED at 01:03:38.592; the old pod was gone at 01:03:40.
- New cassandra-0 on the same claim: scheduled 01:03:40, image "already present on machine"
  (01:03:41), commit log replay 01:03:49, "Starting listening for CQL clients" and "Startup
  complete" 01:03:58, Ready 01:04:13 (33 s after scheduling). 0 restarts.
- Service `cassandra` endpoints: empty from 01:03:33 to 01:04:13; the new pod IP 10.1.7.108 from
  01:04:14 (41 s).
- API, `GET /api/ready` once a second through svc/dashboard: last 200 at 01:03:33; 28 x 503 from
  01:03:34 to 01:04:03 (the API pods answer, Cassandra doesn't); 27 x 502 from 01:04:04 to 01:04:33
  (both API pods NotReady, Service `api` empty from 01:04:05); 200 again from 01:04:34 (126 x 200
  in all). The API served no data for about 60 s (first non-200 at 01:03:34, 200 again at
  01:04:34), 21 s of it after cassandra-0 was Ready (most likely the driver reconnecting; not
  measured on its own). Same on one API pod directly (`/ready`): 55 x 503 to 01:04:33, then 200.
- Service `api` endpoints: 2 until 01:04:01, 1 at 01:04:02, 0 at 01:04:05, 1 at 01:04:34, 2 at
  01:04:43. Neither API pod restarted (liveness `/health` doesn't touch Cassandra).
- After: 2,232 visits, the same per month (`diff` empty). Health after (01:06:37, GAP=90): 38 OK,
  0 WARN, 0 FAIL; no pod with a restart.
- Result: PASS. Undo not needed.

## Test 5: HDFS namenode restart, not run on purpose
- Decided by the user on 4 Dec 2026: it is the highest-risk test. The namenode holds the index of
  the whole lake (only copy, replication 1, 600,500 edit-log transactions since the 23 Nov
  checkpoint to replay) and every recorder's checkpoint, so a restart hits all 4 recorders at
  once. Recorder recovery from a restart was already shown on school on 29 Nov
  (docs/school-deploy-2026-11-29.md: the recorders resumed from their checkpoints, batches back
  to back, no gap, no duplicates). `make k8s-test-hdfs` exists but was not run on school either.

## Operational risk: the shared node's root disk (read-only findings, 4 to 5 Dec 2026)

Measured with the node's stats summary (`kubectl get --raw /api/v1/nodes/leftover/proxy/stats/summary`),
its kubelet config (`.../proxy/configz`), its events and `kubectl get pv`. Disk: 195.8 GiB root
filesystem, shared by every group on the node (232 pods at 4 Dec 23:58).

| When (UTC) | Root disk free | Used | Source |
|---|---|---|---|
| 29 Nov 15:59:54 | 1.178 GiB | | docs/school-deploy-2026-11-29.md |
| 1 Dec | 37.4 GiB | | #25 |
| 3 Dec 19:46:18 | 30.65 GiB | 84.3 % | failure-test plan (C) |
| 4 Dec 23:37:13 | 22.68 GiB | 88.41 % | stats summary |
| 4 Dec 23:58:52 | 22.56 GiB | 88.48 % | stats summary |
| 5 Dec 00:04:24 | 22.51 GiB | 88.5 % | stats summary |

- Growth: -8.14 GiB in 28.3 h from 3 Dec 19:46 to 5 Dec 00:04, about 6.9 GiB a day. Over the
  332 s from 23:58:52 to 00:04:24 the node lost 50.7 MiB (12.9 GiB a day at that rate).
- Not our pods: bd-gr-05's 20 pods held 235.3 MiB of ephemeral storage (3 Dec: 211.5 MiB), almost
  all container logs, which the kubelet caps at 10 MiB x 5 files per container. All 14 of our
  claims are on `hostpath-custom` (the /data disk), none on the root disk.
- Other namespaces: in those 332 s Prometheus in `observability`
  (prometheus-kube-prom-stack-kube-prome-prometheus-0) grew +57.7 MiB; its pod's ephemeral storage
  was 5.91 GiB at 23:58:52 and 5.97 GiB at 00:04:24 (its emptyDir volume 6,348,902,400 B and
  6,409,420,800 B), running since 29 Nov 16:24, about 1.1 GiB a day on average. +22.1 MiB of the
  loss was outside pod ephemeral storage: consistent with writes to the 161 volumes of storage class
  `microk8s-hostpath`, stored under /var/snap/microk8s/common/default-storage on the root disk,
  which the kubelet does not measure (owned by personal and other group namespaces, for example 18
  each in two personal namespaces; none created after 3 Dec). The other 121 volumes
  use `hostpath-custom` on /data.
- Images: 45.02 GiB of the root disk (imageFs usedBytes); no earlier figure to compare. The node's
  image list shows at most 50 images (`nodeStatusMaxImages: 50`), so it can't prove an image is
  cached; pod events ("already present on machine") can.
- Image cleanup can't help: the kubelet starts deleting unused images at 85 % used
  (`imageGCHighThresholdPercent: 85`, down to 80). Event `FreeDiskSpaceFailed` on node/leftover:
  103 times from 4 Dec 14:25:47 to 23:56:17, each "(89% of 195.8 GiB used) ... freed 0 bytes".
- Eviction outlook (an estimate at 6.9 GiB a day): the kubelet evicts pods at 1 GiB free
  (`evictionHard nodefs.available: 1Gi`). From 22.51 GiB free at 5 Dec 00:04 that is about 3.1 days,
  around 8 Dec 03:00 UTC, before the 9 Dec deadline, unless the other namespaces stop growing or
  clean up. 90 % used (19.58 GiB free, the stop line for these tests) is about 10 h away.
- Our own exposure: every restart in these tests reused a cached image (pod events "already
  present on machine"; no download). A restarted pod's own root-disk use (logs and writable layer)
  was measured by C on 3 Dec at 0.6 MiB per API pod, 13 MiB for Schema Registry and 28 MiB for
  Cassandra; on 4 Dec 23:58 the stats summary gave 2.1 MiB per API pod, 19.2 MiB for Schema
  Registry and 45.1 MiB for cassandra-0 (mostly container logs). Test 3 showed no sign of pulling
  spark-jobs:1d621a9 (835 MB): free disk fell 0.14 GiB over its first run.
