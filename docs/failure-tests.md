# Failure tests on school (bd-gr-05)

What happens on the school cluster when a part of the Port Analysis Tool dies, how much faster
the cleaning job gets with more executors, and why one node with one copy of everything is the
trade-off we made (#24). The tests ran on 4 and 5 Dec 2026 from main at `5be670b`; the Kafka and
recorder restarts of 29 Nov are in [school-deploy-2026-11-29.md](school-deploy-2026-11-29.md)
and summed up here. Times are UTC. How to run the stack: [runbook.md](runbook.md).

**Evidence.** The numbers of the school tests are in [evidence/results.md][ev], the results as
recorded during the tests, and those of the local three-copy demo in
[evidence/hdfs-replicated-demo-2026-12-05.log][ev-demo], its log. Each section below links the
part it comes from. A few numbers come from other raw logs; the section says which, and those
logs stay out of git (`data/logs/failure-tests/`, gitignored).

## What was tested, and how

- **Where:** the school cluster, namespace `bd-gr-05`, on its one node `leftover`. Every group
  shares that node (232 pods at 4 Dec 23:58) and its 195.8 GiB root disk. Our stores keep their
  data on claims of storage class `hostpath-custom`, on the node's separate `/data` disk.
- **What:** main at `5be670b`, the images running on the cluster (`pf/api:87d8276`,
  `cp-schema-registry:8.4.0`, `cassandra:5.0.9`) and `spark-jobs:1d621a9` for the scale runs.
- **How:** one test at a time. Tests 1, 2 and 4 each deleted one pod with `kubectl delete pod`
  and let Kubernetes replace it. Test 3 ran three Spark Jobs that wrote only to a `/scratch`
  folder in HDFS. Nothing else was changed, apart from three orphaned JVMs stopped before the
  tests (below).

| Test | Health before | Fault | Health after |
|---|---|---|---|
| 1. One API pod | 4 Dec 23:58:39 | 5 Dec 00:00:50, pod deleted | 00:02:05 |
| 2. Schema Registry pod | 00:14:19 | 00:16:27, pod deleted | 00:19:12 |
| 3. Scale runs, 1, 2 and 3 executors | 00:26:23 | none; three Jobs from 00:28:24 to 00:58:35 | 00:58:41 |
| 4. `cassandra-0` | 01:01:21 | 01:03:33, pod deleted | 01:06:37 |

Source: [results.md][ev], tests 1 to 4; the node's pods and disk size from its
[root disk section][ev-disk].

How each test was measured:

| What | How | Why |
|---|---|---|
| Gate | node conditions, root disk free and used (the kubelet's stats summary), no one-off Spark driver, no active Job | the 90 % stop rule below |
| Health | `make k8s-health GAP=90` before and after: two read-only rounds 90 s apart, 38 lines, each with a verdict (OK, WARN or FAIL) | 90 s puts at least one `ais.position` batch (one a minute) between the rounds |
| Requests | `GET /api/ready` once a second through a port-forward to `svc/dashboard` | the dashboard's nginx opens a new connection to the `api` Service per request (`services/dashboard/nginx.conf`), so this tests the Service; a port-forward to `svc/api` sticks to one pod |
| Endpoints | `kubectl get endpoints <service>` once a second: the ready pod IPs behind the Service | shows when a Service has no pod to send to |
| Pods | the new pod's conditions (scheduled, Ready) and events (`Killing`, `Unhealthy`, `Pulled`) | start-up times, and that no image was pulled |
| Data | Schema Registry subjects, versions and ids; producer counters; connector states; the visits the API serves; for test 3 the counts of every day against the lake | the data must be the same afterwards |

**The 90 % stop rule.** Every test script read the node's root disk first and stopped (exit 3)
at 90 % used or more; test 3 read it again before each of its three runs. The kubelet starts
deleting unused images at 85 % and evicts pods at 1 GiB free; 90 % is 19.58 GiB free. At every
gate the disk was between 88.48 % and 88.64 % used. The node's image list shows at most 50 images
(`nodeStatusMaxImages: 50`), so it can't prove an image is cached; the gate even reported
`pf/api:87d8276` as not listed. The new pod's events can: every replaced pod logged
`already present on machine`. Source: the gates of [tests 1 to 4][ev] and the
[root disk section][ev-disk] of results.md.

**Before the tests** (4 Dec): one `make k8s-health GAP=60` run, with rounds at 23:35:51 and
23:36:51, gave 38 OK, 0 WARN, 0 FAIL. At 23:38:34 three orphaned `hdfs dfs` client JVMs in the
`hdfs-namenode-0` container were stopped with SIGTERM, to give the namenode its memory back:
process 4570, `-ls -R -h /lake/raw` (started 30 Nov 12:01:54), and processes 9271 and 9317, `-cat`
of the 27 Nov DMA CSV (started 1 Dec 17:14:15 and 17:14:25). The NameNode process (PID 59) was not
touched. The container's memory went from 699,523,072 B to 387,051,520 B of its 1,073,741,824 B
limit. A second health run (rounds at 23:38:59 and 23:39:59) again gave 38 OK, 0 WARN, 0 FAIL.
The health times in the tables below are when `make k8s-health` started; its first round runs a
few seconds later. Source: [results.md, before the tests][ev-before]; the round times of the
second health run are from its own output, not in git.

The commands, shortened from the test scripts (bash, from a checkout of main):

```bash
source infra/k8s/cluster/env.sh            # context bd-gr-05-context, namespace bd-gr-05
kubectl get --raw /api/v1/nodes/leftover/proxy/stats/summary |
  jq '100 * (1 - .node.fs.availableBytes / .node.fs.capacityBytes)'   # stop at 90 or more
make k8s-health GAP=90 > health-before.txt

kubectl port-forward svc/dashboard 18080:8080 &
while :; do echo "$(date -u +%T) $(curl -s -o /dev/null -m 3 -w '%{http_code} %{time_total}' http://localhost:18080/api/ready)"; sleep 1; done > loop.log &
while :; do echo "$(date -u +%T) ready=[$(kubectl get endpoints api -o jsonpath='{.subsets[*].addresses[*].ip}')] notready=[$(kubectl get endpoints api -o jsonpath='{.subsets[*].notReadyAddresses[*].ip}')]"; sleep 1; done > ep.log &
# test 4 also: one API pod directly, not through the Service
kubectl port-forward deploy/api 18000:8000 &
while :; do echo "$(date -u +%T) $(curl -s -o /dev/null -m 3 -w '%{http_code}' http://localhost:18000/ready)"; sleep 1; done > loop-pod.log &

kubectl delete pod/api-7bdfd9f989-bsmc4                # test 1
kubectl delete pod schema-registry-79b556b667-txvxj    # test 2
kubectl delete pod cassandra-0                         # test 4

make k8s-health GAP=90 > health-after.txt
```

## Results

| Test | What was done | Outage (measured) | Data check | Health before / after | Result |
|---|---|---|---|---|---|
| Recorder restart, 29 Nov | an apply of `infra/k8s/spark/school` at 15:22:20 replaced both recorders (`ais.position`, `ais.static`), driver and executor | apply 15:22:20 to executors Running 15:22:51: 31 s (rollouts done 15:22:36) | the first batch after the restart started at the last batch's end offsets, the next ones back to back: no gap, no duplicates | checked by hand (`make k8s-health` did not exist yet): 0 restarts, 0 ERROR or Exception in the new pods | PASS |
| Kafka restart, 29 Nov | an apply of the #18 change to StatefulSet `kafka` at 15:05:57 | `kafka-0` down 26 s (Ready 15:06:23) | the recorders' batches back to back through the outage; the producer kept producing, no `delivery failed` | checked by hand: 0 restarts, only `kafka-0` new | PASS |
| API pod (test 1), 5 Dec | deleted 1 of the 2 API pods | none: 81 of 81 requests answered 200; the replacement was Ready 12 s after scheduling | no state to lose | 38 OK, 0 WARN, 0 FAIL both times | PASS |
| Schema Registry (test 2), 5 Dec | deleted its one pod | about 34 s with no endpoint (first empty at 00:16:28, back at 00:17:02) | the same 14 subject versions, ids 1 to 12 and BACKWARD (`diff` empty); producer +23 / +3 messages, 0 delivery failures; 3 connectors RUNNING | 38 OK, 0 WARN, 0 FAIL both times | PASS |
| `cassandra-0` (test 4), 5 Dec | deleted the pod of the one-replica StatefulSet | Cassandra 41 s with no endpoint; the API served no data for about 60 s (first 503 at 01:03:34, 200 again at 01:04:34) | 2,232 visits before and after, the same count per month (`diff` empty) | 38 OK, 0 WARN, 0 FAIL both times | PASS |
| HDFS namenode | not run on purpose ([below](#hdfs-namenode-not-run-on-purpose)) | | | | not run |
| HDFS restart script, `make k8s-test-hdfs` | not run on school ([below](#make-k8s-test-hdfs-not-run-on-school)) | | | | not run |
| Cold start, 10 Dec | not a test: the node restarted (the cause is outside our namespace) | node Ready 06:18:42, last of our pods running 06:21:01: 2 min 19 s. The recorders failed 3, 3, 1 and 1 times, the producer once | not checked for this start; the producer received no live AIS until 06:20:47 | not run | heals by itself; known behaviour ([below](#cold-start-the-node-restart-of-10-dec-71)) |

Sources: the 29 Nov rows, [school-deploy-2026-11-29.md](school-deploy-2026-11-29.md); tests 1, 2
and 4, results.md ([test 1][ev-t1], [test 2][ev-t2], [test 4][ev-t4]).

Every replaced pod came back with 0 restarts, and no other pod restarted. Test 3 restarted
nothing; its results are under
[Scalability](#scalability-clean-dma-with-1-2-and-3-executors-test-3).

**Not tested on school:** the HDFS namenode (on purpose, below) and datanode, `make k8s-test-hdfs`,
ksqlDB (its restart test passed locally, #19), Kafka Connect, the producer, the dashboard, a fresh
`lake-check` run, a hard crash (every test was a graceful stop: a pod delete with SIGTERM, and
Cassandra's drain, or a rolling apply; no SIGKILL or out-of-memory kill), and a node failure,
which a one-node cluster can't show.

## Recorders and Kafka, 29 Nov

From [school-deploy-2026-11-29.md](school-deploy-2026-11-29.md), where the full tables are.

- **Recorders.** The apply at 15:22:20 replaced both recorder StatefulSets' pods. `ais.position`'s
  last batch before, 2760, ended at offsets {0: 7034, 1: 6551, 2: 8788}; batch 2761 started at
  exactly those, then 2762 and 2763 followed back to back. `ais.static`: batch 2456 ended at
  {0: 1914, 1: 2137, 2: 2286}, and 2457 started there. `/lake/raw` grew from 90,650,613 B to
  91,218,128 B. The recorders resume from their checkpoints in HDFS, so a restart neither loses
  nor repeats a record.
- **Kafka.** The apply at 15:05:57 replaced `kafka-0`, which was Ready at 15:06:23: 26 s down.
  `ais.position`'s batches 2742 to 2746 ran back to back through the outage, and so did
  `ais.static`'s. The producer went from 323 / 81 to 342 / 87 messages with 0 reconnects and no
  `delivery failed`: its Kafka client held the messages for the 26 s. Schema Registry and ksqlDB
  were Ready afterwards with no ERROR in their logs; ksqlDB's two queries were RUNNING again at
  15:06:33.

#24 also describes the recorder test as a pod delete followed by a fresh run of the `lake-check`
Job. That run did not happen on school: the 29 Nov restart came from an apply, and `lake-check`
has only run on school over the 20 position and 6 static test rows. It reads all of
`/lake/raw/ais_position` and `/lake/raw/ais_static` in one pod with 1Gi and a 300 s deadline, so it
may not finish on today's raw zone ([runbook.md](runbook.md#3-failure-tests)). The evidence for no
gap and no duplicate is the batch offsets above.

## Test 1: one API pod (5 Dec)

The API is a Deployment with 2 replicas behind the `api` Service, and it keeps no state. Its
readiness probe `GET /ready` (every 10 s) asks Cassandra; its liveness probe `GET /health` does
not.

| Time | What happened |
|---|---|
| 4 Dec 23:58:37 | Gate: root disk 22.56 GiB free, 88.48 % used; DiskPressure False; no one-off driver, no active Job |
| 23:58:39 | Health before (`GAP=90`): 38 OK, 0 WARN, 0 FAIL |
| 5 Dec 00:00:35 | Request loop starts; Service `api` has 2 ready IPs |
| 00:00:50 | `kubectl delete pod/api-7bdfd9f989-bsmc4`. Replacement `api-7bdfd9f989-ng2mn` created and scheduled. Service `api` down to 1 ready IP (10.1.7.144) |
| 00:00:51 | Old pod gone. New pod started, image `already present on machine` (no pull; the pod's events); its IP 10.1.7.88 listed as not ready |
| 00:01:02 | New pod Ready, 12 s after scheduling; Service `api` back to 2 ready IPs |
| 00:02:02 | Request loop ends: 81 requests, 81 x 200, 0 errors |
| 00:02:05 | Health after: 38 OK, 0 WARN, 0 FAIL. Both API pods 0 restarts |

Result: PASS, no downtime. While one pod was replaced, the other answered every request. Undo not
needed. Source: [results.md, test 1][ev-t1].

## Test 2: the Schema Registry pod (5 Dec)

Schema Registry is a Deployment with one replica and no volume. Its schemas live in the Kafka
topic `_schemas`, which the new pod reads at start. In steady state nothing in the data path
calls it: the recorders decode with the `.avsc` files ([decisions.md](decisions.md), item 1),
and the producer and the 3 weather connectors use the latest schema version
(`use.latest.version`). By the client libraries' code, as read for the test plan, both keep that
version after the first look-up with no expiry (confluent-kafka 2.16.0 in the producer; the Connect
Avro converter's `latest.cache.ttl.sec` default of -1); the test checks the outcome, not the
cache.

| Time | What happened |
|---|---|
| 00:14:17 | Gate: root disk 22.42 GiB free, 88.55 % used; no one-off driver, no active Job |
| 00:14:19 | Health before: 38 OK, 0 WARN, 0 FAIL |
| 00:16:15 | Before: 12 subjects, 14 subject versions, ids 1 to 12, compatibility BACKWARD. Producer 46,712 (`ais.position`) / 13,911 (`ais.static`) sent, 1 reconnect, `/ready` 200. Connectors `dmi-wind-dkebj-06080`, `open-meteo-marine-dkebj`, `open-meteo-wind-dkebj` RUNNING, each with 1 task RUNNING |
| 00:16:27 | `kubectl delete pod schema-registry-79b556b667-txvxj`. Replacement `schema-registry-79b556b667-8j2ws` scheduled |
| 00:16:28 | Service `schema-registry` has no endpoint. Image `already present on machine` (init container) |
| 00:16:29 | Old pod gone; init container `wait-for-kafka` done; image `already present on machine` (main container) |
| 00:16:41, 00:16:52 | Two readiness probes fail during start-up (connection refused, then a timeout); no restart |
| 00:16:52.5 | REST server started |
| 00:17:01 | Ready, 34 s after scheduling |
| 00:17:02 | The Service has its endpoint again, after about 34 s without one |
| 00:19:12 | Health after: 38 OK, 0 WARN, 0 FAIL; no pod with a restart |

After the restart:
- The same 14 subject versions, the same ids and BACKWARD: the `diff` of the before and after
  snapshots is empty.
- The producer's counters, read at 00:16:15 and again about 00:19:07 (two minutes after the
  restart), went from 46,712 / 13,911 to 46,735 / 13,914 (+23 / +3), still 1 reconnect,
  `/ready` 200, and its log had 0 `delivery failed` lines. The counters cover that whole span;
  the 34 s gap was not counted on its own. The 3 connectors and their tasks were RUNNING.
- 0 error lines in the ksqlDB and Kafka Connect logs of the last 10 min. In the new Schema
  Registry's log, 12 lines match `error` or `exception`: one `Broken pipe` stack trace at
  00:16:53 (the readiness probe that timed out at 00:16:52 had closed its connection), and
  configuration and INFO lines such as `error=0`.

Result: PASS. Undo not needed. Source: [results.md, test 2][ev-t2]. Not in it: the time of the
second producer reading (about 00:19:07) and the count of 12 log lines; their raw logs are not
in git.

## Test 4: `cassandra-0` (5 Dec)

Cassandra is a StatefulSet with one replica. Its data is on claim `data-cassandra-0` (10Gi,
`hostpath-custom`), which stays when the pod goes. Before the container stops, a preStop hook runs
`nodetool drain` (grace period 90 s). Both API pods depend on it: without Cassandra `/ready`
fails, so they leave the `api` Service; `/health` doesn't touch Cassandra, so they are not
restarted.

| Time | What happened |
|---|---|
| 01:01:19 | Gate: root disk 22.29 GiB free, 88.62 % used; no one-off driver, no active Job; claim `data-cassandra-0` Bound, `hostpath-custom`, 10Gi |
| 01:01:21 | Health before: 38 OK, 0 WARN, 0 FAIL. The API serves 2,232 visits (2026-08 751, 09 537, 10 473, 11 471) |
| 01:03:33 | `kubectl delete pod cassandra-0`; event `Killing`. Service `cassandra` empty. Last 200 from the API |
| 01:03:34 to 01:04:03 | 28 x 503: the API pods answer, Cassandra doesn't |
| 01:03:38.592 | The preStop drain logs `DRAINED` |
| 01:03:40 | Old pod gone. New `cassandra-0` scheduled on the same claim |
| 01:03:41 | Image `already present on machine` |
| 01:03:49 | Commit log replay |
| 01:03:58 | `Starting listening for CQL clients`, `Startup complete` |
| 01:04:02, 01:04:05 | Service `api` down to 1 pod, then empty |
| 01:04:04 to 01:04:33 | 27 x 502: both API pods NotReady, nginx has no API pod to send to |
| 01:04:13 | `cassandra-0` Ready, 33 s after scheduling |
| 01:04:14 | Service `cassandra` has the new pod IP 10.1.7.108: 41 s without an endpoint |
| 01:04:34 | 200 again; Service `api` has 1 pod, and 2 at 01:04:43 |
| 01:06:37 | Health after: 38 OK, 0 WARN, 0 FAIL; no pod with a restart |

- Through the dashboard the API served no data for about 60 s (first 503 at 01:03:34, 200 again
  at 01:04:34), 21 s of them after `cassandra-0` was Ready. Most likely the Cassandra driver in the API waited before it tried the restarted host
  again; that wait was not measured on its own. On one API pod directly (`/ready` through a
  port-forward to `deploy/api`): 55 x 503 up to 01:04:33, then 200. 126 x 200 through the
  dashboard in all.
- Neither API pod restarted.
- After: 2,232 visits, the same count per month (`diff` empty).

Result: PASS. Undo not needed. It also shows that the 2 API replicas don't help when the one store
behind them is down. Source: [results.md, test 4][ev-t4].

## HDFS namenode: not run on purpose

Decided on 4 Dec 2026, because it is the highest-risk test:
- The namenode holds the index of the whole lake: 4 months of DMA data and the live archive, of
  which HDFS keeps one copy (replication 1). A restart has to replay 600,500 edit-log
  transactions written since the last checkpoint (23 Nov) ([results.md, test 5][ev-t5]).
- Every recorder's checkpoint is in HDFS, so a namenode restart hits all 4 recorders at once.
- What a restart would show for the recorders, that they resume from their checkpoints with no
  gap and no duplicate, was already shown on school on 29 Nov (above).

The procedure for later, as planned on 3 Dec. **Not run.**

1. Gate as for the other tests, and no one-off Spark driver or Job (they read HDFS).
2. Before: `make k8s-health GAP=90`. Through port-forwards to the namenode (9870) and datanode
   (9864) web ports, read with WebHDFS and JMX, so no extra JVM starts in the namenode container:
   live datanodes, safe mode, under-replicated blocks; files and bytes of `/lake/landing/dma`,
   `/lake/standardized`, `/lake/quarantine`, `/lake/curated`, `/lake/raw` and `/checkpoints`; the
   newest offsets and commits batch of each recorder; the sha256 of one load log.
3. Watch the namenode's state every 3 s and the recorder pods' restarts every 5 s.
4. `kubectl -n bd-gr-05 delete pod hdfs-namenode-0`. Wait until it is Ready (its RPC port 8020
   opens only after the replay), then until 1 live datanode and safe mode OFF.
5. Read the start-up phase times (JMX `StartupProgress`), then wait 5 min for the recorders.
6. After: landing, standardized, quarantine and curated unchanged; raw and checkpoints grown; the
   sha256 unchanged; each recorder's batches back to back, and for each topic the newest offsets
   batch equal to the newest commits batch; `make k8s-health GAP=90`.
7. Stop and change nothing more if the namenode restarts or crash-loops, safe mode does not end
   with a live datanode, a block is missing or corrupt, a lake zone changed size, or a recorder
   logs `Permission denied`. Never run `hdfs dfsadmin -safemode leave`, and never touch claim
   `name-dir-hdfs-namenode-0`: the namenode formats a new, empty file system when its name folder
   is missing (`ENSURE_NAMENODE_DIR`, `infra/k8s/base/hdfs/namenode-statefulset.yaml`).

The RPC port opens only after the replay, and the liveness probe (TCP 8020, the first at 60 s,
then every 20 s, 3 failures by default) would restart a namenode that is still replaying, so
watch for `Liveness probe failed` in its events.

### `make k8s-test-hdfs`: not run on school

`infra/k8s/test-hdfs-restart.sh` is on main. It restarts the namenode, then the datanode, then
both: three HDFS outages (its header says HDFS is down for a minute or two). After each step
it runs `hdfs dfsadmin` through `kubectl exec` in the namenode container every 3 s, up to 60
times, so it starts many JVMs in the container where the namenode runs under a 1 GiB limit. It writes
`/tmp/restart-test-<epoch>.txt` into HDFS and checks only that file, nothing about the recorders
or the lake, and with `set -e` a failure leaves HDFS mid-restart and the file behind. It was not
used for the namenode test either.

## Scalability: clean-dma with 1, 2 and 3 executors (test 3)

The same week (2026-08-01 to 08-07), the same image (`spark-jobs:1d621a9`), the same day (5 Dec),
one run after the other. Each run is main's `clean-dma` Job, rendered by `run-dma.sh` and patched
locally: name `clean-dma-scale-x<N>`, `spark.executor.instances=N`,
`LAKE_ROOT=/scratch/scale-test/x<N>` (so the output goes to `/scratch`, never the real lake),
`--landing` the real `/lake/landing/dma`, `--run-id scale-x<N>`. Each executor has 2 cores
(request 1 CPU, limit 2) and a 1g heap plus 1g overhead. Input: 7 DMA CSVs, 26,961,522,129 B,
151,741,843 rows.

Before: health 38 OK, 0 WARN, 0 FAIL (00:26:23); 1 live datanode, safe mode off, 0
under-replicated blocks. `/scratch/scale-test` was created through WebHDFS, owner `spark`
(00:28:21). Root disk before each run: 88.55 % (00:28:22), 88.62 % (00:43:12), 88.64 % (00:51:48).

| Executors | Job start to completion | Driver start to finish | Sum of per-day seconds | Driver exit | Counts = lake, 7 of 7 days |
|---|---|---|---|---|---|
| 1 | 00:28:24 to 00:42:58 = 14:34 (874 s) | 00:28:47 to 00:42:53 = 14:06 (846 s) | 808.6 s | 0 | yes |
| 2 | 00:43:14 to 00:51:36 = 8:22 (502 s) | 00:43:34 to 00:51:31 = 7:57 (477 s) | 445.0 s | 0 | yes |
| 3 | 00:51:49 to 00:58:35 = 6:46 (406 s) | 00:52:05 to 00:58:30 = 6:25 (385 s) | 346.6 s | 0 | yes |

The per-day seconds are the job's own time for a day, from each day's load log; they leave out
the start of the Job, the driver and the executors.

| Day | Rows in | Kept | Quarantined | MMSI | x1 s | x2 s | x3 s |
|---|---|---|---|---|---|---|---|
| 2026-08-01 | 20,349,209 | 235,383 | 69,025 | 82 | 133.9 | 84.4 | 73.5 |
| 2026-08-02 | 20,797,805 | 257,414 | 66,320 | 92 | 117.2 | 65.2 | 49.2 |
| 2026-08-03 | 26,382,409 | 250,370 | 90,716 | 119 | 129.8 | 67.4 | 50.7 |
| 2026-08-04 | 28,701,898 | 256,325 | 99,312 | 103 | 137.5 | 73.4 | 56.1 |
| 2026-08-05 | 20,123,543 | 267,624 | 82,752 | 105 | 105.1 | 56.1 | 44.3 |
| 2026-08-06 | 18,378,706 | 257,426 | 74,574 | 101 | 94.5 | 50.0 | 37.5 |
| 2026-08-07 | 17,008,273 | 263,161 | 69,592 | 101 | 90.6 | 48.5 | 35.3 |

- **Same results every time.** For every day of all three runs, rows in, kept, quarantined,
  distinct MMSI and `balanced: true` equal the real lake's load log for that day (written on
  30 Nov by run `20261130T172028Z`). Each day's log names the run's executor count (1, 2 or 3).
  Spill was 0 except on one day with 2 executors (2026-08-04, 42,591,021 B). Output: x1
  65,352,817 B, x2 65,352,819 B, x3 65,352,812 B, 30 files each. The counts match; the Parquet
  bytes differ by up to 7 B, which was not looked into.
- **The real lake was not touched.** Its 21 folders of that week kept their modification times,
  and `/lake/standardized` (362 files, 893,647,599 B), `/lake/quarantine` (122 files,
  354,940,549 B) and `/lake/landing/dma` (119 files, 406,778,356,679 B) were unchanged.
  `/scratch` was deleted at 00:58:41 (`{"boolean":true}`, then `FileNotFoundException`). The
  drivers, executors and their claims were removed by `make k8s-dma-cleanup`, and the three Jobs
  deleted.
- **No sign of an image pull.** The run-1 driver started 23 s after its Job (runs 2 and 3: 20 s
  and 16 s), and free disk fell 0.14 GiB over run 1, while the image is 835 MB. Its events had
  expired by the time they were read.
- Health after (00:58:41): 38 OK, 0 WARN, 0 FAIL. Root disk 88.60 % (01:00:37). Result: PASS.

Source: [results.md, test 3][ev-t3]. Not in it, and from the raw load logs (not in git): each
day's executor count, the 08-07 file sizes below, and the seven per-day seconds of the 30 Nov
run. The speed-ups and the fixed costs below are worked out from these numbers.

**Speed-up.** Of the per-day work: 1 to 2 executors 1.82x (808.6 / 445.0), 1 to 3 executors
2.33x (808.6 / 346.6), 2 to 3 executors 1.28x. Of the Job's wall time, 1 to 3 executors: 2.15x
(874 / 406).

**Against 30 Nov.** The same-day 2-executor run (445.0 s of per-day work, 8:22 for the Job) is
within 4 % of the 30 Nov 2-executor run of the same week: 461.8 s of per-day work (the sum of
the seven load logs of run `20261130T172028Z` in the real lake, 86.7 + 68.7 + 79.0 + 72.4 + 54.1 +
52.4 + 48.5 s) and 8:38 for the chunk ([dma-august-to-november.md](dma-august-to-november.md)). That run used
`spark-jobs:91da1bd`; `clean_dma.py` and the modules it imports are the same in `91da1bd` and
`1d621a9` (`git diff 91da1bd 1d621a9 -- spark/jobs/clean_dma.py spark/common` only adds
`spark/common/visits.py`, which it doesn't import). So that night was not an unusual one for
this job, and the 1- and 3-executor runs compare with its usual 2-executor time.

**Why 3 executors don't give 3x.** From what was measured or configured:
- **Fixed per-run cost.** The Job's wall time minus its per-day work is 65.4 s, 57.0 s and 59.4 s
  for 1, 2 and 3 executors: about a minute whatever the executor count, for starting the driver
  and the executors, writing each day's load log (after the day's seconds are taken) and ending
  the run. These parts were not timed one by one, except that the driver started 23 s, 20 s and
  16 s after its Job. That is why the wall-time speed-up (2.15x) is below the per-day one (2.33x).
- **Fixed per-day cost.** A day's seconds also cover steps that don't spread over executors
  (`clean_day` in `spark/jobs/clean_dma.py`): checking the CSV header, writing the day's
  standardized and quarantine files (6,938,029 B and 2,137,589 B for 08-07) and reading them back
  to count them. These are likely a few seconds a day that more executors don't shorten; they
  were not timed on their own. The first day gains least: 08-01 went from
  133.9 s to 73.5 s (1.82x), the other six days 2.37x to 2.57x. Likely the first day also carries
  start-up work of the run; not measured.
- **One datanode serves all reads.** Each run reads 25.1 GiB, all from our one datanode, which
  has a limit of 1 CPU and 1 GiB (`infra/k8s/base/hdfs/datanode-statefulset.yaml`), while the
  recorders write through the same datanode. It is likely the limit as executors grow. Its CPU was
  not measured: `kubectl top` gives `Metrics API not available` on school.
- **2 cores per executor.** 1, 2 and 3 executors give 2, 4 and 6 task slots. Each executor is
  guaranteed 1 CPU (its request) and may use 2 (its limit) on a node shared with every group;
  whether they got 2 was not measured. From 1 to 2 executors the slots double and the per-day
  work fell by 1.82x; from 2 to 3 they grow by half and it fell by 1.28x.

## High availability on one node: the trade-off

School gives us one node, and every store keeps one copy:

| Store | Copies | Set in |
|---|---|---|
| HDFS: the lake and the recorders' checkpoints | one datanode, `dfs.replication` 1 | `infra/k8s/base/hdfs/configmap.yaml`; Spark writes with `spark.hadoop.dfs.replication 1` (`infra/k8s/spark/school/spark-defaults.conf`) |
| Kafka | one broker, replication factor 1 on every topic | `infra/k8s/base/create-topic-job.yaml` |
| Cassandra | one node, keyspace replication factor 1 | `cassandra/schema.cql` |

Kafka, Schema Registry, the namenode, the datanode and Cassandra each run one replica; the API
runs 2.

So what the tests show is **fast recovery without data loss when a pod is stopped and replaced,
not redundancy**. Every test was a graceful stop; a hard crash and a node failure were not
tested. Losing the node or its disks loses the data. Three copies on the same node and the
same disk would be lost together, so they would buy nothing against that, and they would take
three times the datanode CPU, memory and disk from the other groups on the node
(`infra/k8s/components/hdfs-replicated/kustomization.yaml`). A node failure can't be shown on a
one-node cluster at all ([spark-milestones.md](spark-milestones.md), S3).

What restarts by itself:
- A deleted or failed pod is replaced by its Deployment or StatefulSet, and a crashed container
  is restarted in its pod.
- A StatefulSet's new pod gets the same claim, so it starts on its own data: Kafka on 29 Nov
  (26 s, no gap; [school-deploy-2026-11-29.md](school-deploy-2026-11-29.md)) and `cassandra-0`
  on 5 Dec (back on `data-cassandra-0` with the same 2,232 visits; [results.md, test 4][ev-t4]).
  The namenode and datanode are StatefulSets with claims too, so they are built the same way, but
  they were not restart-tested on school (a datanode was, locally: the demo below).
- The parts without a volume read their state back: Schema Registry from the topic `_schemas`
  (same subjects and ids), the recorders from their checkpoints in HDFS (next batch at the last
  batch's end offsets).
- Measured: API pod Ready 12 s after scheduling, with no outage thanks to the second replica;
  Schema Registry about 34 s without an endpoint; Cassandra 41 s without an endpoint and the API
  about 60 s without data ([results.md][ev]); Kafka down 26 s
  ([school-deploy-2026-11-29.md](school-deploy-2026-11-29.md)).

What production would need:
- **3 nodes**, so that copies land on different machines.
- **HDFS:** NameNode HA (a standby namenode that takes over), and 3 datanodes with
  `dfs.replication` 3.
- **Kafka:** 3 brokers, replication factor 3 and `min.insync.replicas=2`. The producer already
  sends with `acks=all` (`services/ais-producer/src/ais_producer/kafka_sink.py`), so a message
  would count as written only once 2 copies hold it, and one broker could go without losing it.
- **Cassandra:** 3 nodes and keyspace replication factor 3.
- **API:** more replicas, spread over the nodes.

**Why Cassandra at replication factor 1 is acceptable here.** It holds derived data only. The two
visits tables are a full reload from `/lake/curated/visits`: `make k8s-load-cassandra` truncates
them and writes the 2,232 visits again ([runbook.md](runbook.md#10-cassandra-load)). Losing
Cassandra costs a reload, not data. The lake is different: it can't be rebuilt from anything on
the cluster.

**The only real redundancy is the API's 2 replicas.** Test 1 lost one of them with 0 failed
requests of 81 ([results.md, test 1][ev-t1]). Test 4 shows the limit: both depend on the one
Cassandra.

### Local demo: three copies and a lost datanode (OrbStack, 5 Dec)

What #24 asks for, shown on the laptop and not on school: with three copies, a file stays
readable when one of three datanodes goes. It ran on the local OrbStack cluster
(`--context orbstack`, the rehearsal's namespace `bd-gr-05`), from main at `108fcbf` with the
overlay `infra/k8s/spark/rehearsal/hdfs-replicated`: the rehearsal's HDFS plus
`infra/k8s/components/hdfs-replicated`. Rendered, it differs from the rehearsal's HDFS only in
`replicas: 3` for the datanodes and `dfs.replication` `"3"`. Everything runs on OrbStack's one
node and one disk, so this shows that HDFS keeps serving a file with a datanode gone, not that
the data would outlive the node (above). Times are UTC. The commands below are as run, written
with the two shorthands set here; the outputs are real and cut where marked. All of them are in
[the demo's log][ev-demo], in full: deploy [stage 1][demo-deploy], the file and its copies
[stages 2 and 3][demo-write], A [stages 3 and 4][demo-a], B's second run [stage 6][demo-b2], its
first run [stage 5][demo-b1] with [the read of 04:08:52][demo-read], and the undo
[stage 7][demo-undo].

```bash
K="kubectl --context orbstack -n bd-gr-05"   # bash: zsh does not split $K
NN="$K exec hdfs-namenode-0 -c namenode --"
```

**Deploy.** The rehearsal's HDFS on OrbStack was still the version without volumes, and empty
(`hdfs dfs -count -q /`: 1 folder, 0 files). Kubernetes can't add volume claims to a StatefulSet,
so both StatefulSets were deleted first, as `infra/k8s/base/hdfs/namenode-statefulset.yaml` says:

```bash
$K delete statefulset hdfs-namenode hdfs-datanode
kubectl --context orbstack apply -k infra/k8s/spark/rehearsal/hdfs-replicated
$K rollout status statefulset/hdfs-namenode statefulset/hdfs-datanode --timeout=5m
$K get pods -o wide -l 'app.kubernetes.io/name in (hdfs-namenode,hdfs-datanode)'
$NN hdfs getconf -confKey dfs.replication
```

```text
NAME              READY   STATUS    RESTARTS   AGE   IP               NODE       NOMINATED NODE   READINESS GATES
hdfs-datanode-0   1/1     Running   0          97s   192.168.194.29   orbstack   <none>           <none>
hdfs-datanode-1   1/1     Running   0          57s   192.168.194.32   orbstack   <none>           <none>
hdfs-datanode-2   1/1     Running   0          29s   192.168.194.34   orbstack   <none>           <none>
hdfs-namenode-0   1/1     Running   0          97s   192.168.194.30   orbstack   <none>           <none>
3
```

All three Ready at 04:05:23, 99 s after the apply, each on its own claim
(`data-dir-hdfs-datanode-0` to `-2`, 10Gi, `local-path`). `hdfs dfsadmin -report -live`:
`Live datanodes (3)`. The `hdfs-init` Job created the lake folders.

**Write a file and count its copies.** 32 MiB of random bytes, written from the namenode
container at 04:05:45:

```bash
$NN sh -c 'head -c 33554432 /dev/urandom > /tmp/ha-demo.bin && sha256sum /tmp/ha-demo.bin'
$NN hdfs dfs -mkdir -p /ha-demo
$NN hdfs dfs -put /tmp/ha-demo.bin /ha-demo/ha-demo.bin
$NN hdfs fsck /ha-demo/ha-demo.bin -files -blocks -locations
```

```text
ccc68becba866e83d2629266101fa66b55ec38d93b00fd870b7154ede575cb20  /tmp/ha-demo.bin

/ha-demo/ha-demo.bin 33554432 bytes, replicated: replication=3, 1 block(s):  OK
0. BP-836896831-192.168.194.30-1796443436016:blk_1073741825_1001 len=33554432 Live_repl=3  [DatanodeInfoWithStorage[192.168.194.32:9866,DS-6f1dedea-83c8-4479-8c08-e1c3f3ad06f3,DISK], DatanodeInfoWithStorage[192.168.194.34:9866,DS-5a36a894-9dcd-4068-aa65-c2feb623b6b2,DISK], DatanodeInfoWithStorage[192.168.194.29:9866,DS-518e2421-f618-4bf8-95a0-2f09efc7a87c,DISK]]

Status: HEALTHY
 Number of data-nodes:	3
 Under-replicated blocks:	0 (0.0 %)
 Default replication factor:	3
 Average block replication:	3.0
 Missing replicas:		0 (0.0 %)
(fsck output cut to these lines)
```

One block, three copies, one on each datanode. Each datanode's claim holds the block file:

```bash
for i in 0 1 2; do $K exec hdfs-datanode-$i -c datanode -- sh -c 'find /hadoop/dfs/data -name blk_1073741825 -exec ls -l {} \;'; done
```

```text
-rw-r--r-- 1 hadoop users 33554432 Dec  5 04:05 /hadoop/dfs/data/current/BP-836896831-192.168.194.30-1796443436016/current/finalized/subdir0/subdir0/blk_1073741825
(the same line on all three)
```

**A. Delete one datanode pod.** The test #24 describes:

```bash
$K delete pod hdfs-datanode-1
$K get pods -o wide -l app.kubernetes.io/name=hdfs-datanode
$NN sh -c 'hdfs dfs -cat /ha-demo/ha-demo.bin | sha256sum'
$K rollout status statefulset/hdfs-datanode --timeout=3m
$NN hdfs fsck /ha-demo/ha-demo.bin -files -blocks -locations
```

| Time | What happened |
|---|---|
| 04:06:14 | `$K delete pod hdfs-datanode-1`; it returns when the old pod is gone |
| 04:06:16 | The new `hdfs-datanode-1` is `Init:0/1` with no IP: 2 of 3 datanodes run |
| 04:06:16 to 04:06:20 | Read back: `ccc68becba866e83d2629266101fa66b55ec38d93b00fd870b7154ede575cb20  -`, the sha256 of the file written. No warning from the client |
| 04:06:20 | New pod Running, not yet Ready, at 192.168.194.35. `hdfs dfsadmin -report` still lists the old `192.168.194.32:9866` as live, last contact 04:06:13 |
| 04:06:24 | fsck: `Live_repl=3`, the copy now at `192.168.194.35:9866` with the same storage id `DS-6f1dedea-...`: the new pod re-registered with the copy on its claim |
| 04:06:47 | Rollout complete, 3 datanodes Ready. The block file on `hdfs-datanode-1`'s claim is unchanged (33554432 bytes, 04:05) |
| 04:06:55 | fsck `Live_repl=3`, `Status: HEALTHY`, 0 under-replicated, 0 missing replicas. Read back again: the same sha256 |

```text
0. BP-836896831-192.168.194.30-1796443436016:blk_1073741825_1001 len=33554432 Live_repl=3  [DatanodeInfoWithStorage[192.168.194.35:9866,DS-6f1dedea-83c8-4479-8c08-e1c3f3ad06f3,DISK], DatanodeInfoWithStorage[192.168.194.34:9866,DS-5a36a894-9dcd-4068-aa65-c2feb623b6b2,DISK], DatanodeInfoWithStorage[192.168.194.29:9866,DS-518e2421-f618-4bf8-95a0-2f09efc7a87c,DISK]]

Status: HEALTHY
```

The file was read in full with one datanode gone, and the block is fully replicated again. The
datanode was gone for only about 6 s, though, so the namenode never counted the copy as lost:
it declares a datanode dead only after 10.5 min without a heartbeat (2 x
`dfs.namenode.heartbeat.recheck-interval`, 5 min, plus 10 x `dfs.heartbeat.interval`, 3 s).
Nothing had to be copied either: the copy came back with the claim. Hence a second run, B.

**B. One datanode gone for longer than the dead timeout.** A StatefulSet brings a deleted pod
back at once, so to keep a datanode away the datanodes were scaled to 2 (which stops
`hdfs-datanode-2`) and back to 3 once the namenode had counted its copy as lost. It ran twice;
the second run is the one that shows the lost copy, the first is summed up after it.

```bash
$NN sh -c 'hdfs getconf -confKey dfs.namenode.heartbeat.recheck-interval; hdfs getconf -confKey dfs.heartbeat.interval'
$K scale statefulset hdfs-datanode --replicas=2
$K wait --for=delete pod/hdfs-datanode-2 --timeout=2m
$NN sh -c 'hdfs dfsadmin -report | grep -E "^(Live datanodes|Dead datanodes|Name:|Last contact)"'
$NN hdfs fsck /ha-demo/ha-demo.bin -files -blocks -locations   # every 20 s, until Live_repl=2
$NN sh -c 'hdfs dfs -get /ha-demo/ha-demo.bin /tmp/rb3.bin; echo "rc=$?"; ls -l /tmp/rb3.bin; sha256sum /tmp/rb3.bin'
$K scale statefulset hdfs-datanode --replicas=3
$K rollout status statefulset/hdfs-datanode --timeout=3m
$NN hdfs fsck /ha-demo/ha-demo.bin -files -blocks -locations
```

The two settings are `300000` (ms) and `3` (s): a datanode counts as dead after 2 x 300 s +
10 x 3 s = 630 s, 10.5 min, without a heartbeat.

| Time | What happened (second run) |
|---|---|
| 04:19:12 | `--replicas=2`; `hdfs-datanode-2` (192.168.194.36) is gone at once, last heartbeat 04:19:10 |
| 04:19:22 to 04:29:17 | 23 checks: `Live datanodes (3)`, `Live_repl=3` |
| 04:29:44 | `Live datanodes (2)`, `Dead datanodes (1)`: 192.168.194.36, last contact 04:19:10, 10.5 min before |
| 04:29:44 to 04:31:33 | The report says dead, but fsck still shows `Live_repl=3`, 0 under-replicated |
| 04:32:00 | fsck: `Live_repl=2`, 1 under-replicated block (output below) |
| 04:32:07 to 04:32:10 | Read with `-get`, 3 s: `rc=0`, 33554432 bytes, `ccc68becba866e83d2629266101fa66b55ec38d93b00fd870b7154ede575cb20`, the sha256 of the file written |
| 04:32:11 | `--replicas=3` |
| 04:32:38 | `hdfs-datanode-2` Ready at 192.168.194.37; fsck `Live_repl=3`, `Status: HEALTHY` (output below) |
| 04:32:45 | Read again with `-get`: `rc=0`, the same sha256 |
| 04:33:01 | The block file on `hdfs-datanode-2`'s claim (the same claim since 04:05) is the one written at 04:05:49, 33554432 bytes: the copy came back with the claim |

At 04:32:00, one copy lost:

```text
/ha-demo/ha-demo.bin 33554432 bytes, replicated: replication=3, 1 block(s):  Under replicated BP-836896831-192.168.194.30-1796443436016:blk_1073741825_1001. Target Replicas is 3 but found 2 live replica(s), 0 decommissioned replica(s), 0 decommissioning replica(s).
0. BP-836896831-192.168.194.30-1796443436016:blk_1073741825_1001 len=33554432 Live_repl=2  [DatanodeInfoWithStorage[192.168.194.35:9866,DS-6f1dedea-83c8-4479-8c08-e1c3f3ad06f3,DISK], DatanodeInfoWithStorage[192.168.194.29:9866,DS-518e2421-f618-4bf8-95a0-2f09efc7a87c,DISK]]

Status: HEALTHY
 Number of data-nodes:	2
 Under-replicated blocks:	1 (100.0 %)
 Average block replication:	2.0
 Missing blocks:		0
 Missing replicas:		1 (33.333332 %)
 Blocks queued for replication:	0
(fsck output cut to these lines)
```

At 04:32:38, after `--replicas=3`:

```text
/ha-demo/ha-demo.bin 33554432 bytes, replicated: replication=3, 1 block(s):  OK
0. BP-836896831-192.168.194.30-1796443436016:blk_1073741825_1001 len=33554432 Live_repl=3  [DatanodeInfoWithStorage[192.168.194.35:9866,DS-6f1dedea-83c8-4479-8c08-e1c3f3ad06f3,DISK], DatanodeInfoWithStorage[192.168.194.29:9866,DS-518e2421-f618-4bf8-95a0-2f09efc7a87c,DISK], DatanodeInfoWithStorage[192.168.194.37:9866,DS-5a36a894-9dcd-4068-aa65-c2feb623b6b2,DISK]]

Status: HEALTHY
 Number of data-nodes:	3
 Under-replicated blocks:	0 (0.0 %)
 Average block replication:	3.0
 Missing replicas:		0 (0.0 %)
(fsck output cut to these lines)
```

- The namenode counted the stopped datanode as live for 10.5 min, and the block kept 3 copies in
  fsck for about 2 more minutes after the report showed the datanode dead. That fits the
  namenode dropping a dead datanode's copies only when it checks for expired datanodes, once
  every `dfs.namenode.heartbeat.recheck-interval` (5 min).
- `Blocks queued for replication: 0`: both live datanodes already held the block, so there was no
  third datanode to copy it to. HDFS makes a new copy by itself only with a spare datanode; here
  the third copy came back with the claim.

The first run, 04:07:14 to 04:18:31, stopped `hdfs-datanode-2` at 192.168.194.34 (last heartbeat
04:07:11):
- A read at 04:07:15 with `hdfs dfs -cat ... | sha256sum` took 67 s and gave
  `29903382a77fee737ee87ee74195a72f27a886f319fc7e16e9e96e67f3364b88`, **not** the file's
  sha256.
- The same read into a file at 04:08:52 gave `rc=0` and 33557259 bytes, 2827 more than the file.
  They start with the client's log: `WARN BlockReaderFactory` (`java.net.NoRouteToHostException:
  No route to host`), then `WARN DFSClient: Failed to connect to /192.168.194.34:9866 ... Add to
  deadNodes and continue with other datanodes.`, then `INFO DFSClient: Successfully connected to
  /192.168.194.35:9866`. The last 33554432 bytes have the file's sha256.
- Read with `hdfs dfs -get` at 04:09:29: `rc=0`, 33554432 bytes, the file's sha256, and the same
  three log lines on the console.
- At 04:17:51 the report showed 192.168.194.34 dead, but fsck at 04:17:55 still listed its copy
  (`Live_repl=3`). The datanode was back at 04:18:31 with the same storage id
  (`DS-5a36a894-...`) at 192.168.194.36, `Live_repl=3`, `HEALTHY`, the file's sha256. It came
  back before the namenode dropped the copy, hence the second run.

**The wrong sha256 came from the read command, not from HDFS.** The image sends Hadoop's log to
standard output (`log4j.rootLogger: INFO, stdout` in `/opt/hadoop/etc/hadoop/log4j.properties`),
so when the client skips a datanode, its warnings are mixed into what `hdfs dfs -cat` prints. To
compare a file, read it with `hdfs dfs -get` into a local file, as above. In part A the client had
nothing to log, so `-cat` printed only the file. Why the first read took 67 s was not seen (its
log went into the hash); the reads that skipped the same address later took 9 to 10 s. On school,
with one datanode, a read has no other copy to skip to, so this can't happen there;
`infra/k8s/health.sh` and `infra/k8s/test-hdfs-restart.sh` read with `hdfs dfs -cat` too.

Result: PASS. With three copies, HDFS served the whole file, unchanged, with one of three
datanodes gone: while the namenode still counted it live, after it declared it dead, and after it
had dropped its copy (`Live_repl=2`). Each time the datanode came back on its claim with its copy,
and fsck showed `Live_repl=3` and `HEALTHY` again. What this does not show: making a new copy on a
spare datanode after a lost disk, a hard crash, or anything about losing the node, since all
three datanodes ran on OrbStack's one node and disk.

**Undo**, at 04:33, back to the rehearsal's HDFS as on main (1 datanode, `dfs.replication` 1):

```bash
$NN hdfs dfs -rm -r -skipTrash /ha-demo
kubectl --context orbstack diff -k infra/k8s/spark/rehearsal -l layer=storage   # only replicas 3 to 1 and dfs.replication "3" to "1"
kubectl --context orbstack apply -k infra/k8s/spark/rehearsal -l layer=storage
$K delete pvc data-dir-hdfs-datanode-1 data-dir-hdfs-datanode-2
$K delete pod hdfs-namenode-0 hdfs-datanode-0   # start again with dfs.replication 1
```

At 04:33:53: `Live datanodes (1)`, `dfs.replication` 1, only `/checkpoints`, `/lake` and `/models`
(from `hdfs-init`, empty), claims `data-dir-hdfs-datanode-0` and `name-dir-hdfs-namenode-0`.
The rehearsal's HDFS is now main's version with volumes. OrbStack was stopped again afterwards.
The log: [evidence/hdfs-replicated-demo-2026-12-05.log][ev-demo].

## Operational risk on a shared cluster: the node's root disk

Read-only findings of 4 and 5 Dec 2026, from the node's stats summary
(`kubectl get --raw /api/v1/nodes/leftover/proxy/stats/summary`), its kubelet configuration
(`.../proxy/configz`), its events and `kubectl get pv`. The root filesystem is 195.8 GiB, shared by
every group on the node (232 pods at 4 Dec 23:58). Source of every number in this section:
[results.md, root disk][ev-disk] (the first two rows of the table also from the sources it names).

| When | Root disk free | Used | Source |
|---|---|---|---|
| 29 Nov 15:59:54 | 1.178 GiB | | [school-deploy-2026-11-29.md](school-deploy-2026-11-29.md) |
| 1 Dec | 37.4 GiB | | #25 |
| 3 Dec 19:46:18 | 30.65 GiB | 84.3 % | read-only check for the test plan |
| 4 Dec 23:37:13 | 22.68 GiB | 88.41 % | stats summary |
| 4 Dec 23:58:52 | 22.56 GiB | 88.48 % | stats summary |
| 5 Dec 00:04:24 | 22.51 GiB | 88.5 % | stats summary |

- **Growth.** 8.14 GiB less in 28.3 h, from 3 Dec 19:46 to 5 Dec 00:04: about 6.9 GiB a day. Over
  the 332 s from 23:58:52 to 00:04:24 the node lost 50.7 MiB (12.9 GiB a day at that rate).
- **Not our pods.** `bd-gr-05`'s 20 pods held 235.3 MiB of ephemeral storage (211.5 MiB on 3 Dec),
  almost all container logs, which the kubelet caps at 10 MiB x 5 files per container. All 14 of
  our claims are on `hostpath-custom` (the `/data` disk), none on the root disk.
- **Other namespaces.** In those 332 s Prometheus in the namespace `observability` grew by
  57.7 MiB. Its pod's ephemeral storage, almost all an emptyDir on the root disk, was 5.91 GiB at
  23:58:52 and 5.97 GiB at 00:04:24 (running since 29 Nov 16:24, about 1.1 GiB a day on average). Another 22.1 MiB of the loss was outside any pod's ephemeral storage. That is
  consistent with writes to the 161 volumes of storage class `microk8s-hostpath`, which live under
  `/var/snap/microk8s/common/default-storage` on the root disk and which the kubelet doesn't
  measure. They belong to personal and other groups' namespaces (18 each in two personal
  namespaces, for example), and none was created after 3 Dec. The other 121 volumes on the node use
  `hostpath-custom` on `/data`.
- **Images** take 45.02 GiB of the root disk (imageFs usedBytes); there is no earlier figure to
  compare.
- **Image clean-up can't help.** The kubelet starts deleting unused images at 85 % used
  (`imageGCHighThresholdPercent: 85`, down to 80). The event `FreeDiskSpaceFailed` on
  `node/leftover` came 103 times from 4 Dec 14:25:47 to 23:56:17, each saying `(89% of 195.8 GiB
  used)` and `freed 0 bytes`.
- **Eviction outlook (an estimate at 6.9 GiB a day).** The kubelet evicts pods at 1 GiB free
  (`evictionHard nodefs.available: 1Gi`). From 22.51 GiB free at 5 Dec 00:04 that is about 3.1
  days: around **8 Dec 03:00 UTC, before the 9 Dec deadline**, unless the other namespaces stop
  growing or clean up. 90 % used (19.58 GiB free, the stop line of these tests) was about 10 h
  away at that rate, from 5 Dec 00:04. The node's DiskPressure condition last changed (to False)
  on 30 Nov 09:23:34.

What we did about it:
- **The 90 % stop rule** for every test (above), checked right before each test and each scale
  run.
- **Cached images only.** Every restart in these tests reused an image already on the node (the
  pods' events), so nothing was downloaded. A restarted pod's own root-disk use, mostly container
  logs and its writable layer, is small: 0.6 MiB per API pod, 13 MiB for Schema Registry and
  28 MiB for Cassandra on 3 Dec (read for the test plan); 2.1 MiB per API pod, 19.2 MiB for Schema
  Registry and 45.1 MiB for `cassandra-0` on 4 Dec at 23:58 (stats summary). The scale runs
  showed no sign of a pull.

## Cold start: the node restart of 10 Dec (#71)

Not a test: the node `leftover` restarted on 10 Dec, for a reason that can't be seen from our
namespace, and every pod of ours started again at once. The read-only audit that evening recorded
it; the output is in [evidence/cold-start-2026-12-10.md][ev-cold].

| Time (UTC) | What |
|---|---|
| 06:18:42 | The node is Ready again (`kubectl describe node`) |
| 06:18:48 to 06:20:00 | The API, Kafka (06:19:09), the namenode (06:19:22), Cassandra, the datanode (06:19:49), Schema Registry, Connect, ksqlDB, Redis and the dashboard start once each and stay up |
| 06:20:14 | The producer's first container after the node came back exits with `httpx2.ConnectError: [Errno 111] Connection refused`; the second starts at 06:20:16, connects to aisstream at 06:20:47 and gets 200 from Schema Registry at 06:20:50 |
| 06:20:28 to 06:20:33 | The four recorder drivers' last failed containers exit. The one log kept, `kafka-to-lake-ais-position-0`'s, shows `SafeModeException: Cannot create directory /checkpoints/kafka_to_lake/ais.position. Name node is in safe mode.` |
| 06:20:30 to 06:21:01 | The four recorders start for good |

Every pod counts one restart for the node itself. On top of that, `ais.position`'s and
`ais.static`'s recorders failed 3 times each, the two weather recorders and the producer once
each. The containers that started at 06:20 to 06:21 were still running at 23:45, so nothing
restarted after that.

**What restarts, and why.** Everything starts together, with no order between StatefulSets and
Deployments. A recorder's driver creates its checkpoint folder in HDFS at start; while the
namenode is still in safe mode (it starts at 06:19:22 and leaves safe mode only once the datanode
has reported its blocks), that fails, the driver exits and Kubernetes starts it again with a
growing back-off. The producer looks up its schemas in Schema Registry at start; Schema Registry
starts after Kafka and was still starting, so its port refused the first try, and the producer
exited.

**How long, and what is lost.** 2 min 19 s from the node being Ready to the last recorder running.
The recorders lose nothing: Kafka keeps the messages, and a recorder resumes from its checkpoint
(the 29 Nov restart above shows the offsets). The producer is a live WebSocket client, and
aisstream has no replay, so AIS messages sent while it was down (from the node going down until
06:20:47) never reach Kafka.

**What it leaves behind.** A driver that fails after starting executors can't delete their claims
and ConfigMaps: the `spark` ServiceAccount may not use `deletecollection` (`forbidden` in the same
log). Eight `spark-exec-*` ConfigMaps were created between 06:19 and 06:21, and eight executor
claims (20Gi each) were 15 h old in the 21:49 listing, for four recorders. Cleaning those up is
#67.

**Decided 13 Dec 2026 (#71): known behaviour, not fixed.** It heals by itself in about two
minutes with no recorded data lost. The fix would be an initContainer on each recorder that waits
for `hdfs dfsadmin -safemode get` to say OFF, and a producer that waits for Schema Registry's
`/subjects` to answer 200; both change pods on school (the recorders restart when applied) for a
case that happens only when the node restarts. After a node restart, expect these restarts and
check that they stopped: `kubectl -n bd-gr-05 get pods` shows the four recorders and the producer
Running, and their restart count no longer growing a few minutes later.

## How to repeat a test

Read "Before every step" in [runbook.md](runbook.md#before-every-step) first: bash, `env.sh`,
[the disk rule](runbook.md#the-disk-rule), tell the group. One test at a time, with no one-off Spark
driver and no Job running. Stop at 90 % root disk used.

```bash
bash
source infra/k8s/cluster/env.sh
kubectl get --raw /api/v1/nodes/leftover/proxy/stats/summary |
  jq '100 * (1 - .node.fs.availableBytes / .node.fs.capacityBytes)'
kubectl get pod -l spark-role=driver | grep -v kafka-to-lake   # no one-off driver
kubectl get jobs                                                # none ACTIVE
make k8s-health GAP=90 | tee health-before.txt
```

Then, in other terminals, the request loop and the endpoint loop from
[What was tested](#what-was-tested-and-how), with the test's Service in the endpoint loop (`api`,
`schema-registry`, or `api` and `cassandra` for test 4), and the data snapshot of the test:

```bash
# Schema Registry: every subject, version and id, then the compatibility
kubectl port-forward svc/schema-registry 18081:8081 &
for s in $(curl -s localhost:18081/subjects | jq -r '.[]' | sort); do
  for v in $(curl -s "localhost:18081/subjects/$s/versions" | jq -r '.[]'); do
    curl -s "localhost:18081/subjects/$s/versions/$v" | jq -r '"\(.subject) \(.version) \(.id)"'
  done
done > sr-before.txt
curl -s localhost:18081/config >> sr-before.txt

# Cassandra: the visits the API serves, per month (dashboard port-forward on 18080)
curl -s http://localhost:18080/api/visits | jq -r '.[].arrival[:7]' | sort | uniq -c
```

The fault, then the new pod's times and events:

```bash
kubectl delete pod <pod>
kubectl get pod <new pod> -o jsonpath='{.status.conditions[?(@.type=="PodScheduled")].lastTransitionTime} {.status.conditions[?(@.type=="Ready")].lastTransitionTime}{"\n"}'
kubectl get events --field-selector involvedObject.name=<new pod>
```

Take the same snapshot again and `diff` it with the one before, then
`make k8s-health GAP=90 | tee health-after.txt`. Expect 0 restarts on every pod, the new one
included.

The scale Job for N executors, as it ran. Rendering needs no cluster: rendered again from main
`5be670b` with `KUBECONFIG=/dev/null`, it gives exactly the YAML that ran. The two `test`
operations make the patch fail if main's Job layout changes.

```bash
N=3; a=/spec/template/spec/containers/0/args
infra/k8s/spark/school/run-dma.sh render clean-dma 2026-08-01 2026-08-07 |
  kubectl patch --local -f - --type=json -o yaml -p "[
    {\"op\": \"test\", \"path\": \"$a/1\", \"value\": \"clean-dma\"},
    {\"op\": \"replace\", \"path\": \"$a/1\", \"value\": \"clean-dma-scale-x$N\"},
    {\"op\": \"test\", \"path\": \"$a/13\", \"value\": \"spark.executor.instances=2\"},
    {\"op\": \"replace\", \"path\": \"$a/13\", \"value\": \"spark.executor.instances=$N\"},
    {\"op\": \"add\", \"path\": \"$a/2\", \"value\": \"--conf\"},
    {\"op\": \"add\", \"path\": \"$a/3\", \"value\": \"spark.kubernetes.driverEnv.LAKE_ROOT=/scratch/scale-test/x$N\"},
    {\"op\": \"add\", \"path\": \"$a/-\", \"value\": \"--landing\"},
    {\"op\": \"add\", \"path\": \"$a/-\", \"value\": \"\$(HDFS_URI)/lake/landing/dma\"},
    {\"op\": \"add\", \"path\": \"$a/-\", \"value\": \"--run-id\"},
    {\"op\": \"add\", \"path\": \"$a/-\", \"value\": \"scale-x$N\"},
    {\"op\": \"replace\", \"path\": \"/metadata/name\", \"value\": \"clean-dma-scale-x$N\"}
  ]" > clean-dma-scale-x$N.yaml
kubectl apply --dry-run=server -f clean-dma-scale-x$N.yaml && kubectl apply -f clean-dma-scale-x$N.yaml
# when the Job is Complete:
make k8s-spark-result JOB=clean-dma      # must end: OK: clean-dma driver ... exited 0
make k8s-dma-cleanup
kubectl delete job clean-dma-scale-x$N
```

`/scratch/scale-test` must exist first, owned by `spark` (the job runs as `spark` and `/` is
`hadoop`, mode 755), and be deleted at the end: it holds only this test's output. Through WebHDFS
on a port-forward, so no JVM starts in the namenode container, as the test did:

```bash
kubectl port-forward pod/hdfs-namenode-0 19870:9870 &
W=http://localhost:19870/webhdfs/v1
curl -s -X PUT "$W/scratch/scale-test?op=MKDIRS&user.name=hadoop"                # {"boolean":true}
curl -s -X PUT "$W/scratch/scale-test?op=SETOWNER&owner=spark&user.name=hadoop"
curl -s "$W/scratch/scale-test?op=GETFILESTATUS" | jq -r .FileStatus.owner         # spark

# before and after the runs: the real lake must not change
for z in /lake/standardized /lake/quarantine /lake/landing/dma; do
  curl -s "$W$z?op=GETCONTENTSUMMARY" | jq -c "{zone: \"$z\", files: .ContentSummary.fileCount, bytes: .ContentSummary.length}"
done
for z in standardized/ais_positions/source=dma quarantine/ais_positions/source=dma standardized/_loads/source=dma; do
  curl -s "$W/lake/$z?op=LISTSTATUS" |
    jq -r '.FileStatuses.FileStatus[] | select(.pathSuffix | test("^day=2026-08-0[1-7]$")) | "\(.pathSuffix) \(.modificationTime)"'
done

# at the end
curl -s -X DELETE "$W/scratch?op=DELETE&recursive=true&user.name=hadoop"          # {"boolean":true}
```

[ev]: evidence/results.md
[ev-before]: evidence/results.md#before-the-tests-4-dec-2026
[ev-t1]: evidence/results.md#test-1-delete-one-api-pod-5-dec-2026
[ev-t2]: evidence/results.md#test-2-delete-the-schema-registry-pod-5-dec-2026
[ev-t3]: evidence/results.md#test-3-scalability-clean-dma-for-2026-08-0107-with-1-2-and-3-executors-5-dec-2026
[ev-t4]: evidence/results.md#test-4-restart-cassandra-0-5-dec-2026
[ev-t5]: evidence/results.md#test-5-hdfs-namenode-restart-not-run-on-purpose
[ev-disk]: evidence/results.md#operational-risk-the-shared-nodes-root-disk-read-only-findings-4-to-5-dec-2026
[ev-demo]: evidence/hdfs-replicated-demo-2026-12-05.log
[ev-cold]: evidence/cold-start-2026-12-10.md
[demo-deploy]: evidence/hdfs-replicated-demo-2026-12-05.log#L1-L42
[demo-write]: evidence/hdfs-replicated-demo-2026-12-05.log#L43-L116
[demo-a]: evidence/hdfs-replicated-demo-2026-12-05.log#L117-L213
[demo-b1]: evidence/hdfs-replicated-demo-2026-12-05.log#L214-L433
[demo-b2]: evidence/hdfs-replicated-demo-2026-12-05.log#L434-L608
[demo-undo]: evidence/hdfs-replicated-demo-2026-12-05.log#L609-L662
[demo-read]: evidence/hdfs-replicated-demo-2026-12-05.log#L664-L673
