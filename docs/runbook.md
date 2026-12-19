# School runbook (bd-gr-05)

Every step to deploy and run the Port Analysis Tool on the school cluster, in order, from the
images to the dashboard. Each step has the command, then the check and what it printed on school.
Times are UTC. Outputs come from the runs of 29 Nov to 5 Dec 2026 (the docs linked at each step)
or from read-only checks on 3 Dec 2026 between 19:35 and 19:48.

Each step has run on school at least once, except step 4 (the test data reset) and some of the
failure tests (step 3 says which). To redo one step, read "Before every step" first, then only
that step. Steps 3 and 4 assume the stack of steps 5 to 7 is running, as it is on school now; on
an empty namespace, do them after step 7.

## Where school is now (3 Dec 2026, read-only checks)

| What | State on 3 Dec | Checked with |
|---|---|---|
| Pods | 20 Running with 0 restarts, 5 Completed (finished Jobs) | `kubectl -n bd-gr-05 get pods` |
| Images | `pf/api:87d8276` (2 replicas), `pf/dashboard:65a2f02`, `pf/kafka-connect:dede587`, `pf/ais-producer:issue14-fixes-8aef8a9`, recorders on `spark-jobs:e02b0e0` | `kubectl -n bd-gr-05 get deploy,sts -o wide` |
| Kafka | the 12 topics of the topic Job, `_schemas` and the tools' own topics (19 in all), each with replication factor 1; `auto.create.topics.enable=false` | step 6 |
| Schema Registry | 12 subjects | step 3 |
| Kafka Connect | `open-meteo-wind-dkebj`, `open-meteo-marine-dkebj`, `dmi-wind-dkebj-06080`, all RUNNING | step 7 |
| Recorders | 4 StatefulSets (`ais.position`, `ais.static`, `weather.forecast`, `weather.observation`), each a driver and an executor pod | step 7 |
| Lake | 119 DMA days in landing, standardized and quarantine; visits for 2026-08 to 2026-11 in `/lake/curated/visits` | steps 8 and 9 |
| Cassandra | 2,232 rows in `visits_by_port_month` and 2,232 in `stays_by_vessel` | step 10 |
| API | `/ready` gives `{"store":"cassandra","ready":true}`; `/visits` 2,232 rows, 668 with `large=true` | step 11 |
| Root disk | 32,951,549,952 B free (30.7 GiB), no taints | "The disk rule" below |

## Before every step

### Access

Get the kubeconfig first: [infra/k8s/cluster/cluster_setup.md](../infra/k8s/cluster/cluster_setup.md).
From the repo root, in **bash** (in zsh, `env.sh` fails because `BASH_SOURCE` is empty,
[spark-milestones.md](spark-milestones.md), S3):

```bash
bash
source infra/k8s/cluster/env.sh
```

```
KUBECONFIG set. Context bd-gr-05-context, namespace bd-gr-05.
```

Never use any other context. The make targets below source `env.sh` themselves.

### The disk rule

The node's root disk is shared by every group, and the kubelet evicts pods when it has 1 GiB free
([school-deploy-2026-11-29.md](school-deploy-2026-11-29.md), cluster notes). So (#26):

- work in daytime, and tell the group first
- make one change at a time
- check free root disk between steps, and stop if it drops below 1.5 GiB
- start the Spark Jobs of steps 8 to 10 only with 2 GiB free (the gate used for all 119 DMA days,
  [dma-october.md](dma-october.md))

```bash
kubectl get --raw /api/v1/nodes/leftover/proxy/stats/summary | jq '.node.fs.availableBytes / 1073741824'
kubectl get node leftover -o jsonpath='{.spec.taints}'
```

On 3 Dec at 19:40: `30.688522338867188` (GiB free), and no taints (the second command prints
nothing). On 1 Dec it was 37.4 GiB (#25).

### Health before and after

```bash
make k8s-health GAP=60
```

Run it before a change and again after it. It is read-only: two rounds `GAP` seconds apart
(default 60), then a table with a verdict per line: the producer's message counter, the Kafka end
offsets of the 4 recorder topics, the 3 connectors, each recorder's newest batch and today's
`day=` file count, pod restarts in the last 24 h, and approximate rows per day for `ais.position`
(Kafka messages per UTC day). `make k8s-health` comes with #58. `make k8s-check` (next) and the
checks in each step cover part of the same ground.

### The smoke test

```bash
make k8s-check
```

Read-only. On 3 Dec at 19:39 it printed:

```
  OK    kafka            broker answers
  OK    schema-registry  REST API answers
  OK    hdfs             datanode registered with namenode
  OK    hdfs             lake folders exist (hdfs-init job)
  OK    cassandra        CQL answers
  OK    cassandra        keyspace portcongestion exists
  OK    kafka            project topics exist
  OK    kafka-connect    REST API answers
  OK    kafka-connect    every connector RUNNING

Some services failed. Look closer with: kubectl get pods, kubectl describe pod <name>, kubectl logs <name>
```

Anything that says FAIL is a real problem. `make k8s-check` and `make k8s-up` exit with an
error when a check fails.

## 1. Images and tags

Push from a clean working tree. `make images-push` tags every image with the short git commit and
refuses a `-dirty` tag, and untracked files count (`Makefile:205`, `Makefile:266-268`). Commit or
move them first.

```bash
git status --porcelain           # must print nothing
make images-push                 # all five; a subset: make images-push IMAGES="pf/api pf/dashboard"
```

You need `docker login ghcr.io` first, and a new package must be made public once on GitHub
([infra/k8s/README.md](../infra/k8s/README.md), Images). Per image it prints
`pushed ghcr.io/vedat-esendag/<image>:<sha> (linux/amd64)`, then `done: <images> at <sha>`. A tree
that isn't clean stops it with:

```
error: uncommitted or untracked files (git status); commit or move them, then push again
```

Check a Spark image before its tag goes anywhere (see Lessons learned):

```bash
make spark-image-check TAG=<sha>
```

It prints `anonymous manifest fetch: HTTP 200`, `anonymous pull: ok, digest sha256:...`, the
image's Python (3.10.12) and `cassandra-driver` version, `ok    jobs/<job>.py --help` for every
job in `spark/jobs`, and ends `== all checks passed` (`scripts/check_spark_image.sh`). For the other
images, pull with an empty Docker config, as for `pf/dashboard:65a2f02` in #54:

```bash
DOCKER_CONFIG=$(mktemp -d) docker pull --platform linux/amd64 ghcr.io/vedat-esendag/pf/api:<sha>
```

Then set the tags in one PR: `images:` in `infra/k8s/overlays/school/kustomization.yaml`, and
`newTag` in `infra/k8s/spark/school/image/kustomization.yaml` for `spark-jobs`. On main on 11 Dec
(the school column is from 3 Dec, before #68 applies the new tags):

| Image | Tag on main | Running on school |
|---|---|---|
| `pf/api` | `1652c70` (#120, /live, 13 Dec; before it `813deb4`, #105, and `87d8276`) | `87d8276` |
| `pf/dashboard` | `65a2f02` | `65a2f02` |
| `pf/kafka-connect` | `dede587` | `dede587` |
| `pf/ais-producer` | `e953311` (#70) | `issue14-fixes-8aef8a9` |
| `spark-jobs` | `7147ae7` (#116, #121, 13 Dec; before it `c465788`, #106, `4e3a91b`, #99–#101, `abef6b0`, #94, and `e953311`, #66) | `e02b0e0` (recorders). Of the one-off Jobs, `visits` and `load-cassandra` ran on `1d621a9` (3 Dec), the DMA load and clean on `e02b0e0` and `91da1bd` ([dma-august-to-november.md](dma-august-to-november.md)), `lake-check` and `send-fixtures` on `dede587` (`kubectl get jobs`, 3 Dec) |

The recorder code is the same in `e02b0e0` and `1d621a9` (`git diff e02b0e0 1d621a9` changes only
`spark/Dockerfile` among the recorder's files), so the next apply of step 7 only restarts them.

## 2. Secrets

Keys go in `.env`, never in a manifest.

```bash
make k8s-secrets
```

It prints `applied aisstream-secret`, and `skip    alert-webhook-secret (ALERT_WEBHOOK_URL is empty
in .env)` when that key is empty (`scripts/create_k8s_secrets.sh`). The webhook is not used by the
analysis. Check:

```bash
kubectl -n bd-gr-05 get secret aisstream-secret
```

It must exist (type `Opaque`). Without it the producer pod shows `CreateContainerConfigError`
([infra/k8s/README.md](../infra/k8s/README.md)).

## 3. Failure tests

Run them while the 20 position and 6 static test rows are still in the lake, so before step 4.
Each one restarts a service, so follow the disk rule and tell the group. The tests of 5 Dec also
stopped at 90 % root disk used (19.58 GiB free), well before the 1.5 GiB of the disk rule, because
the node was at 88 % and the kubelet's image clean-up no longer freed anything. How each test was
measured, the timelines and results, and how to repeat them: [failure-tests.md](failure-tests.md).
In short:

| Test | Command | Success | Run on school |
|---|---|---|---|
| Recorder restart | `kubectl -n bd-gr-05 delete pod kafka-to-lake-ais-position-0` (the executor goes with it), then the lake check below | the next batch starts at the previous batch's end offsets; `duplicates 0`, `gaps 0` | 29 Nov, by an apply of `infra/k8s/spark/school` rather than a pod delete: the next batch started at the last batch's end offsets, no gap, no duplicates, 0 restarts ([school-deploy-2026-11-29.md](school-deploy-2026-11-29.md)). The lake check was not run then |
| Kafka restart | none of its own: on 29 Nov it came with the apply of the #18 Kafka change | the producer keeps producing, the recorders' batches stay back to back | 29 Nov: down 26 s, no gap |
| API pod | `kubectl -n bd-gr-05 delete pod <one of the 2 api pods>` | `GET /api/ready` through the dashboard stays 200 | 5 Dec: 81 of 81 requests 200, the new pod Ready in 12 s |
| Schema Registry restart | `kubectl -n bd-gr-05 delete pod -l app.kubernetes.io/name=schema-registry` | `GET /subjects` gives the same subjects and ids afterwards | 5 Dec: about 34 s without an endpoint; the same 14 subject versions and ids |
| `cassandra-0` restart | `kubectl -n bd-gr-05 delete pod cassandra-0` | back on claim `data-cassandra-0`; the API serves the same visits | 5 Dec: Cassandra 41 s without an endpoint, the API about 60 s without data; the same 2,232 visits |
| HDFS namenode restart | `kubectl -n bd-gr-05 delete pod hdfs-namenode-0`, with the checks in [failure-tests.md](failure-tests.md#hdfs-namenode-not-run-on-purpose) | the lake zones unchanged, the recorders' batches back to back | not run, on purpose: the highest risk to the lake and to all 4 recorders |
| HDFS restart script | `make k8s-test-hdfs` (HDFS down 1 to 2 min) | ends `HDFS keeps its data across pod restarts.` | not run on school ([failure-tests.md](failure-tests.md#make-k8s-test-hdfs-not-run-on-school)) |

The lake check. The old `lake-check` Job has no TTL and is still on school, so applying it again
without the delete runs nothing (#24):

```bash
kubectl -n bd-gr-05 delete job lake-check --ignore-not-found
kubectl apply -k infra/k8s/spark/school/one-off -l one-off=lake-check
kubectl -n bd-gr-05 logs job/lake-check | grep -E '^ais_'
```

Every line must say `duplicates 0` and `gaps 0`. After the test rows were sent on school it gave
20 and 6 rows, duplicates 0 ([spark-milestones.md](spark-milestones.md), S3b). That is its only
run on school. It has not run on today's raw zone: it reads all of `/lake/raw/ais_position` and
`/lake/raw/ais_static` (tens of thousands of small files by 3 Dec) in one pod with `local[2]`,
1Gi of memory and `activeDeadlineSeconds: 300` (`infra/k8s/spark/school/one-off/job-lake-check.yaml`),
so it may run out of time or memory there.

Schema Registry before and after its restart (port-forward in a second terminal):

```bash
kubectl -n bd-gr-05 port-forward svc/schema-registry 18081:8081
curl -s http://localhost:18081/subjects | jq length
```

On 3 Dec: `12`. On 5 Dec, before and after the restart: 12 subjects, 14 subject versions, ids 1
to 12.

## 4. Test data reset

**Not run on school yet, and no make target does it.** On 3 Dec the test rows that
`send-fixtures` sent on 23 Nov are still in the lake, in folders no live day shares:
`/lake/raw/ais_position/day=2026-10-01`, `/lake/raw/ais_static/day=2026-09-30` and
`/lake/raw/ais_static/day=2026-10-01` (`hdfs dfs -ls`). The reset planned in #26 deletes them,
and with them the live AIS recorded since 27 Nov (the first live `day=` folder) and everything
Kafka still holds for the two topics: on 3 Dec every partition still started at offset 0, the
test rows of 23 Nov (`kafka-get-offsets --time -2`). Decide in #26 whether that is wanted. The
steps (#26):

**DESTRUCTIVE: these commands delete the live AIS archive, both recorder checkpoints and both
topics. Run them only if #26 decides so.**

```bash
kubectl -n bd-gr-05 scale statefulset kafka-to-lake-ais-position kafka-to-lake-ais-static --replicas=0
kubectl -n bd-gr-05 exec hdfs-namenode-0 -- hdfs dfs -rm -r /lake/raw/ais_position /lake/raw/ais_static /checkpoints/kafka_to_lake/ais.position /checkpoints/kafka_to_lake/ais.static
kubectl -n bd-gr-05 exec kafka-0 -c kafka -- kafka-topics --bootstrap-server localhost:9092 --delete --topic ais.position
kubectl -n bd-gr-05 exec kafka-0 -c kafka -- kafka-topics --bootstrap-server localhost:9092 --delete --topic ais.static
```

The lake folders and the checkpoints go together: a checkpoint without its topic stops the
recorder with a data-loss error ([spark-milestones.md](spark-milestones.md), S3b, known risk).
Then step 6 runs the topic Job alone, which creates the two topics again, and step 7 applies the
two recorders by label, which sets each back to its one replica; they begin at the earliest
offset. The producer can't write while the two topics are gone (auto-create is off,
#18); a message it can't deliver is logged as `delivery failed for <topic>: <error>`
(`services/ais-producer/src/ais_producer/kafka_sink.py:69`). Check: `kafka-topics --list` no
longer shows the two topics before step 5, and `hdfs dfs -ls /lake/raw` no longer shows the two
folders.

## 5. Deploy the stack

`make k8s-up` is `make k8s-apply` (the whole `infra/k8s/overlays/school`, through
`infra/k8s/deploy.sh`, which refuses anything outside `bd-gr-05`) followed by `make k8s-check`. It
applies every object that differs from the repo, so on school, where the stack already runs, don't
use it (see the first lesson below). Diff the whole overlay, then apply only the objects you mean,
by label.

```bash
kubectl -n bd-gr-05 get job kafka-create-topics
make k8s-diff
```

The first must say `NotFound`: a finished topic Job's spec can't change, so an old one must be gone
before an apply (it deletes itself an hour after it finishes, `ttlSecondsAfterFinished: 3600`). See
the topic Job note in [infra/k8s/README.md](../infra/k8s/README.md#what-runs). In the diff the
Jobs `kafka-create-topics` and `cassandra-init` always show as new; that is expected
([school-deploy-2026-11-29.md](school-deploy-2026-11-29.md), last section). On 3 Dec the overlay
on main renders the same images as the Deployments and StatefulSets running on school.

Then apply only the objects you mean to change, by label, as for the API and the dashboard on
3 Dec (#26), and run the smoke test:

```bash
kubectl diff -k infra/k8s/overlays/school -l 'app.kubernetes.io/name in (api,dashboard)'
kubectl apply -k infra/k8s/overlays/school -l 'app.kubernetes.io/name in (api,dashboard)'
make k8s-check
```

`make k8s-up` is only for a namespace with nothing of ours running in it, where an apply can't
restart anything. It ends with the smoke test.

Check: `kubectl -n bd-gr-05 get pods` shows every pod Running and Ready, with 0 restarts, and the
other Deployments and StatefulSets keep their image (`kubectl -n bd-gr-05 get deploy,sts -o wide`).

## 6. Topic Job done

```bash
kubectl -n bd-gr-05 get job kafka-create-topics
kubectl -n bd-gr-05 exec kafka-0 -c kafka -- kafka-topics --bootstrap-server localhost:9092 --list
kubectl -n bd-gr-05 exec kafka-0 -c kafka -- kafka-configs --bootstrap-server localhost:9092 --describe --entity-type topics --entity-name _schemas
kubectl -n bd-gr-05 exec kafka-0 -c kafka -- kafka-configs --bootstrap-server localhost:9092 --describe --entity-type brokers --entity-name 1 --all | grep -E '^ +auto\.create\.topics\.enable='
```

The Job must show `1/1` completions (within the hour before it deletes itself). The topic list
must hold the topics the Job creates: `ais.position`, `ais.static`, `weather.forecast`,
`weather.observation`, and `_schemas`, plus Connect's own topics and Kafka's own
`__consumer_offsets` and `__transaction_state`. On 3 Dec at 19:40:

```
Dynamic configs for topic _schemas are:
  cleanup.policy=compact sensitive=false synonyms={DYNAMIC_TOPIC_CONFIG:cleanup.policy=compact, DEFAULT_CONFIG:log.cleanup.policy=delete}
  auto.create.topics.enable=false sensitive=false synonyms={STATIC_BROKER_CONFIG:auto.create.topics.enable=false, DEFAULT_CONFIG:auto.create.topics.enable=true}
```

To run the topic Job again on a running stack (after step 4, or when it failed because `kafka-0`
was still restarting): wait until `kafka-0` is Ready, then apply that Job alone. It creates only
missing topics (`--if-not-exists`). It has no label of its own (only `app.kubernetes.io/part-of`
and `env`), so `-l` can't select it; this picks it from the rendered overlay by name (checked
locally against the overlay on main; not run on school yet):

```bash
kubectl -n bd-gr-05 delete job kafka-create-topics --ignore-not-found
kubectl kustomize infra/k8s/overlays/school | python3 -c 'import sys; print("\n---\n".join(d for d in sys.stdin.read().split("\n---\n") if "\nkind: Job\n" in "\n" + d and "\n  name: kafka-create-topics\n" in d))' | kubectl apply -f -
```

After Kafka lost its volume, also restart Schema Registry and register the schemas again
([infra/k8s/README.md](../infra/k8s/README.md#what-runs)).

## 7. Spark recorders and weather connectors

`make k8s-diff-spark` and `make k8s-apply-spark` run `infra/k8s/deploy.sh diff|apply spark`:
`infra/k8s/spark/school` behind the same `bd-gr-05` namespace guard as `make k8s-apply` (#68).
`SELECTOR=<labels>` limits them to some objects. The folder holds the two Spark ConfigMaps and the
four recorder StatefulSets with their headless Services, never the one-off Jobs (those live in
`one-off/`, [infra/k8s/spark/README.md](../infra/k8s/spark/README.md)). On 29 Nov the whole folder
was applied while the two AIS recorders ran; that was the recorder restart test, and both resumed
with no gap ([school-deploy-2026-11-29.md](school-deploy-2026-11-29.md)). Now there are four.
Diff the whole folder, then apply one recorder at a time by its
`spark-job` label (its StatefulSet and Service), and the ConfigMaps by
`-l app.kubernetes.io/component=spark-settings` when they change:

```bash
make k8s-diff-spark
make k8s-diff-spark SELECTOR=spark-job=kafka-to-lake-ais-position
make k8s-apply-spark SELECTOR=spark-job=kafka-to-lake-ais-position
```

On 3 Dec an apply of the whole folder would move all four recorders from `e02b0e0` to `1d621a9`
and restart them at once; each resumes from its checkpoint.

```bash
kubectl -n bd-gr-05 get pods | grep kafka-to-lake
kubectl -n bd-gr-05 logs kafka-to-lake-ais-position-0 | grep kafka_to_lake | tail -3
```

Four driver pods Running (`kafka-to-lake-ais-position-0`, `-ais-static-0`, `-weather-forecast-0`,
`-weather-observation-0`), each with one executor pod (`...-exec-1`). The log shows a batch about
every minute; on 3 Dec at 19:45 `ais.position` committed batch 8779. On 29 Nov, after a restart,
each recorder's next batch started at the previous batch's end offsets
([school-deploy-2026-11-29.md](school-deploy-2026-11-29.md)).

Weather connectors, once Kafka Connect runs (it is part of the overlay):

```bash
make k8s-weather-connectors
```

It deploys only the Open-Meteo and DMI sources. Check with `make k8s-check` (line
`kafka-connect    every connector RUNNING`), or through a port-forward:

```bash
kubectl -n bd-gr-05 port-forward svc/kafka-connect 18083:8083
curl -s 'http://localhost:18083/connectors?expand=status' | jq -r 'to_entries[] | "\(.key) \(.value.status.connector.state)"'
```

On 3 Dec: `open-meteo-wind-dkebj RUNNING`, `open-meteo-marine-dkebj RUNNING`,
`dmi-wind-dkebj-06080 RUNNING`.

## 8. History load

DMA days into `/lake/landing/dma`, in 7-day chunks, one Job at a time, with the disk rule before
each Job. FROM and TO are both included. DMA publishes a day about 3 days late; a day that isn't
there yet is skipped and the Job ends with exit code 3
([infra/k8s/spark/README.md](../infra/k8s/spark/README.md), DMA days).

```bash
make k8s-dma-load FROM=2026-08-01 TO=2026-08-07
kubectl -n bd-gr-05 logs -f job/load-dma
```

The target prints `Started load-dma for 2026-08-01 to 2026-08-07.` (and first
`Replacing the finished Job load-dma (Complete).` when one is left). A 7-day chunk took 1:59 to
2:23 ([dma-august-to-november.md](dma-august-to-november.md)). Check per chunk: Job `Complete`, one
CSV per day in landing with the size of its load log, no `.tmp` files. For all 119 days, on 3 Dec:

```bash
kubectl -n bd-gr-05 exec hdfs-namenode-0 -- hdfs dfs -count /lake/landing/dma
```

```
         120          119       406778356679 /lake/landing/dma
```

## 9. Standardize, arrivals, visits

**Standardize** (`clean-dma`), for the same chunks, then the independent count and the cleanup:

```bash
make k8s-dma-clean FROM=2026-08-01 TO=2026-08-07
make k8s-week-count FROM=2026-08-01 TO=2026-08-07
kubectl -n bd-gr-05 logs job/week-count | grep week-count
make k8s-dma-cleanup
```

`make k8s-dma-clean` waits and ends `OK: clean-dma driver <pod> exited 0. Next: make
k8s-dma-cleanup`, or a FAILED banner. A 7-day chunk took 8:11 to 9:57 on the current code (#36,
August); every day's load log must say `balanced: true`, and `week-count` must agree with the load
logs on every number. `make k8s-dma-cleanup` saves each driver's log to `data/logs/dma/`, prints
`Saved data/logs/dma/<pod>.log: exit code 0, <n> lost tasks, <n> of them OOM.` and deletes the
driver with its executors and claims. For all 119 days, on 3 Dec:

```bash
kubectl -n bd-gr-05 exec hdfs-namenode-0 -- hdfs dfs -count /lake/standardized/ais_positions/source=dma /lake/quarantine/ais_positions/source=dma
```

```
         120          120          829380185 /lake/standardized/ais_positions/source=dma
         120          120          316478641 /lake/quarantine/ais_positions/source=dma
```

The same as the sizes in [dma-august-to-november.md](dma-august-to-november.md).

**Arrivals**: there is no arrivals Job on school. The dashboard's arrivals and departures are
counted by the API from the visits (`/movements`). The earlier arrivals analysis (R1,
`make r1-arrivals`) runs only in docker compose, on the October `portarea` files
([spark-milestones.md](spark-milestones.md), R1).

**Visits**, for every month at once, after the last load (a month's visits depend on every day,
so after new days are loaded every month is run again):

```bash
make k8s-visits FROM=2026-08-01 TO=2026-11-30
make k8s-dma-cleanup
```

On 3 Dec it took 3 min 21 s, with 2 executors, 0 lost tasks and 0 OOM. The target prints one line
per month (the format of `spark/jobs/esbjerg_visits.py:88-92`, the numbers of that run in
[spark-milestones.md](spark-milestones.md), V1):

```
[visits] 2026-08 751 visits complete 637 incomplete 92 ambiguous 22 -> hdfs://hdfs-namenode:8020/lake/curated/visits/month=2026-08
[visits] 2026-09 537 visits complete 512 incomplete 11 ambiguous 14 -> hdfs://hdfs-namenode:8020/lake/curated/visits/month=2026-09
[visits] 2026-10 473 visits complete 435 incomplete 19 ambiguous 19 -> hdfs://hdfs-namenode:8020/lake/curated/visits/month=2026-10
[visits] 2026-11 471 visits complete 394 incomplete 65 ambiguous 12 -> hdfs://hdfs-namenode:8020/lake/curated/visits/month=2026-11
```

and ends `OK: visits driver <pod> exited 0. Next: make k8s-dma-cleanup`. 2,232 visits in all.

## 10. Cassandra load

Both visits tables from `/lake/curated/visits`, every month of the lake. It writes every visit
over its old row, then deletes the visits the lake no longer has; the tables are never empty
while it runs (#82).

```bash
make k8s-load-cassandra
make k8s-dma-cleanup
```

It must end with these lines (#52), then `OK: load-cassandra driver <pod> exited 0. Next: make
k8s-dma-cleanup`.

```
[load-cassandra] 2232 visits of 2026-08, 2026-09, 2026-10, 2026-11 from hdfs://hdfs-namenode:8020/lake/curated/visits
[load-cassandra] loaded 2232 deleted 0 visits_by_port_month 2232 stays_by_vessel 2232
```

Check against the lake, per table and per month:

```bash
kubectl -n bd-gr-05 exec cassandra-0 -- cqlsh -e "SELECT count(*) FROM portcongestion.visits_by_port_month; SELECT count(*) FROM portcongestion.stays_by_vessel;"
kubectl -n bd-gr-05 exec cassandra-0 -- cqlsh -e "SELECT month, count(*) FROM portcongestion.visits_by_port_month WHERE port='dkebj' AND month IN ('2026-08','2026-09','2026-10','2026-11') GROUP BY port, month;"
```

On 3 Dec at 19:37: `2232` and `2232`, and 751, 537, 473 and 471 for the four months, the same
as `/lake/curated/visits`.

### Keeping the visits current (#82)

New DMA days go through the same steps as August to November, so their visits have the same
quality flags. DMA publishes a day a few days late, so the visits lag real time by that much.
For the days after the last one loaded (FROM) up to the newest DMA has (TO):

```bash
make k8s-dma-load FROM=<first new day> TO=<newest DMA day>
make k8s-dma-clean FROM=<first new day> TO=<newest DMA day>
make k8s-visits FROM=2026-08-01 TO=<newest DMA day>
make k8s-load-cassandra
```

The visits step runs every month again, because a visit still open on the old last day gets its
departure from the new days (`esbjerg_visits.py --all-months` does the same off the cluster). The
load writes every visit over its old row and then deletes the ones the lake no longer has, so
`/visits` keeps answering while it runs. Start the Spark steps only with 2 GiB free on the
node's root disk (the disk rule above).

### The dashboard's daily jobs (M2)

M2 went live on school on Sat 19 Dec 2026: live since 14:16 UTC, build `7363bc6` (pin PR #137, main
`c1cec53`). It has 2 CronJobs in `infra/k8s/spark/school/dashboard/`, each Spark in local mode in
its own pod, with scratch on the /data disk:

| CronJob | When (UTC) | Writes | Reads |
|---|---|---|---|
| `vessel-profiles` | 00:40 | Cassandra `vessel_profiles` | standardized `source=dma` (static columns), raw `ais_static` after the last DMA day |
| `dashboard-stats` | 01:20 | Cassandra `dashboard_stats` (eta_test, crew_eta, eta_live, pipeline, quality) | the model folder score-eta uses, `eta_training_history_wx`, the ETA run tables, Cassandra `vessel_profiles`, Kafka offsets, HDFS sizes |

They have their own `spark-jobs` image pin (`kustomization.yaml` there), so moving them to a new
build never restarts the recorders, score-eta or refresh-visits. The tables come from
`cassandra/schema.cql` (`CREATE TABLE IF NOT EXISTS`, through the cassandra-init Job). The API
reads both tables, and dashboard-stats also reads `vessel_profiles`; an API without them serves
every row with the group rule applied and `profiled` false.

Never apply the whole `overlays/school` (see "Never apply a whole overlay" below): it would create
and run `hdfs-init`. Every apply here is by label or by folder, with the server dry run first, and
after each apply `kubectl -n bd-gr-05 get job hdfs-init` must answer `NotFound`.

The order matters, because each step needs the one before it: (1) the schema, (2) the CronJobs and
one hand run of each, (3) the API, (4) the dashboard. The API needs the 2 tables; the dashboard
needs the new API.

**1. The Cassandra schema**, by label. The dry run must print exactly the ConfigMap and the Job:

```bash
kubectl -n bd-gr-05 apply -k infra/k8s/overlays/school -l app.kubernetes.io/name=cassandra-init --dry-run=server -o name
kubectl -n bd-gr-05 apply -k infra/k8s/overlays/school -l app.kubernetes.io/name=cassandra-init
kubectl -n bd-gr-05 wait --for=condition=complete job/cassandra-init --timeout=900s
kubectl -n bd-gr-05 logs job/cassandra-init
kubectl -n bd-gr-05 get job hdfs-init   # must answer NotFound
```

On 19 Dec cassandra-init was Complete in 8 s and the keyspace showed the 7 tables. Nothing old
reads the new tables, so there is nothing to undo for the data.

**2. The 2 CronJobs, then one hand run of each**, vessel-profiles first (it needs the schema).
Before the apply, check `kubectl kustomize infra/k8s/spark/school/dashboard | grep 'image:'`: 2 lines
with `spark-jobs:<SHA>`, never `pin-after-merge`.

```bash
kubectl -n bd-gr-05 apply -k infra/k8s/spark/school/dashboard --dry-run=server -o name
kubectl -n bd-gr-05 apply -k infra/k8s/spark/school/dashboard
kubectl -n bd-gr-05 get cronjob -o wide
kubectl -n bd-gr-05 create job --from=cronjob/vessel-profiles vessel-profiles-first
kubectl -n bd-gr-05 logs -f job/vessel-profiles-first
kubectl -n bd-gr-05 get job vessel-profiles-first -o wide
kubectl -n bd-gr-05 create job --from=cronjob/dashboard-stats dashboard-stats-first
kubectl -n bd-gr-05 logs -f job/dashboard-stats-first
kubectl -n bd-gr-05 get job dashboard-stats-first -o wide
kubectl -n bd-gr-05 get job hdfs-init   # must answer NotFound
```

The CronJobs are created switched on (`suspend: false`), so they fire on their own at 00:40 and
01:20 UTC.

The profiles log ends with `wrote N rows`. The stats log has one `wrote` line per document; a
document that fails keeps yesterday's and the job exits 1. Measured on 19 Dec:

| Run | Time (UTC) | Duration | Result |
|---|---|---|---|
| `vessel-profiles-first` | 13:53:10 to 13:56:46 | 3 min 36 s | `wrote 625 rows` (625 vessel profiles) |
| `dashboard-stats-first` | 13:58:30 to 13:58:59 | 29 s | 5 documents written, no `FAILED` |

The pod has 6 Gi memory for vessel-profiles (3 Gi for dashboard-stats); stop on `FAILED`,
`wrote 0 rows`, exit 137 (out of memory) or a Pending pod after 5 minutes. The first runs of the
nightly CronJobs themselves (00:40 and 01:20 UTC) had not happened when this was written; after
01:50 UTC `vessel-profiles-<n>` and `dashboard-stats-<n>` must be Complete.

**3. The API**, by label, one pod at a time behind the `/ready` probe, so it is never fully down:

```bash
kubectl -n bd-gr-05 apply -k infra/k8s/overlays/school -l app.kubernetes.io/name=api --dry-run=server -o name
kubectl -n bd-gr-05 apply -k infra/k8s/overlays/school -l app.kubernetes.io/name=api
kubectl -n bd-gr-05 rollout status deployment/api --timeout=300s
kubectl -n bd-gr-05 get deploy api -o wide
kubectl -n bd-gr-05 get pods -l app.kubernetes.io/name=api
kubectl -n bd-gr-05 get job hdfs-init   # must answer NotFound
```

On 19 Dec the apply started at 14:05:18 UTC and the rollout finished at 14:05:47 UTC (29 s):
`pf/api:7363bc6`, 2/2 Ready, 0 restarts. Do it after a score-eta run has finished.

**4. The dashboard**, by label, after the API:

```bash
kubectl -n bd-gr-05 apply -k infra/k8s/overlays/school -l app.kubernetes.io/name=dashboard --dry-run=server -o name
kubectl -n bd-gr-05 apply -k infra/k8s/overlays/school -l app.kubernetes.io/name=dashboard
kubectl -n bd-gr-05 rollout status deployment/dashboard --timeout=300s
kubectl -n bd-gr-05 get deploy dashboard -o wide
kubectl -n bd-gr-05 get job hdfs-init   # must answer NotFound
```

On 19 Dec the apply started at 14:16:01 UTC and the rollout finished at 14:16:17 UTC (16 s):
`pf/dashboard:7363bc6`, 1/1 Ready. That is the moment M2 went live. Then check the 4 pages through
`kubectl -n bd-gr-05 port-forward svc/dashboard 8080:8080` (section 11).

**Rollback**, in this order: the dashboard first, then the API, then the CronJobs. The API must
never go back while the new dashboard is still running, because the new dashboard is built for
the new API.

```bash
kubectl -n bd-gr-05 rollout undo deployment/dashboard
kubectl -n bd-gr-05 rollout status deployment/dashboard --timeout=300s
kubectl -n bd-gr-05 get deploy dashboard -o wide
kubectl -n bd-gr-05 rollout undo deployment/api
kubectl -n bd-gr-05 rollout status deployment/api --timeout=300s
kubectl -n bd-gr-05 get deploy api -o wide
kubectl -n bd-gr-05 delete -k infra/k8s/spark/school/dashboard
kubectl -n bd-gr-05 delete job vessel-profiles-first dashboard-stats-first --ignore-not-found
kubectl -n bd-gr-05 get cronjob
```

The images before M2 were `pf/dashboard:a5096d6` and `pf/api:1652c70`; the last command must list
only refresh-visits and score-eta. If an undo does not give those images, apply the saved copy of
the Deployment from before the deploy (the deploy record, kept outside the repo, holds one for
each). Rows already written to the 2 tables stay; nothing old reads them. Then revert the pin PR in
git, so the repo matches school again.

## 11. Open the dashboard: `kubectl port-forward`

```bash
kubectl -n bd-gr-05 port-forward svc/dashboard 8080:8080
```

Open <http://localhost:8080>. The dashboard's nginx passes `/api/` on to the API, so the same
port-forward checks the API (in a second terminal):

```bash
curl -s http://localhost:8080/api/ready
curl -s http://localhost:8080/api/visits | jq length
curl -s 'http://localhost:8080/api/visits?large=true' | jq length
curl -s 'http://localhost:8080/api/visits?from=2026-10-01T00:00:00Z&to=2026-11-01T00:00:00Z' | jq length
```

On 3 Dec at 19:42: `{"store":"cassandra","ready":true}`, `2232`, `668` and `473`. Each month's
`/visits` must equal its `visits_by_port_month` count from step 10 (#26).

**The map tiles come from the internet.** The browser loads them from OpenFreeMap
(`https://tiles.openfreemap.org`, `services/dashboard/src/components/HarbourMap.tsx`), not
through the port-forward, so the demo browser needs a connection. Everything else comes from
the API.

What it looks like: [dashboard.md](dashboard.md).

## Lessons learned

### Never apply a whole overlay

On 3 Dec the API and the dashboard went onto school by label only
(`-l 'app.kubernetes.io/name in (api,dashboard)'`), after a server-side dry run and diff showed
just those 4 objects; every other Deployment and StatefulSet, the recorders included, kept its
generation and image (#26). An apply of the whole `overlays/school` re-applies everything that
differs from main:

- On 1 Dec the overlay already listed the API with the placeholder tag `set-in-26`; a whole apply
  then would have put the api pods in `ImagePullBackOff` (#26).
- A changed pod template restarts its pod: the Kafka change of #18 restarted `kafka-0` (down 26 s
  on 29 Nov). Every restart schedules a pod again on the shared node, whose root disk had
  1.178 GiB free on 29 Nov ([school-deploy-2026-11-29.md](school-deploy-2026-11-29.md), cluster
  notes).
- The first dashboard image was OOMKilled on start (#54). Applied by label together with the API,
  it broke nothing else.

The same goes for `infra/k8s/spark/school`: on 3 Dec an apply of the whole folder restarts all
four recorders at once. So diff the whole folder first (`make k8s-diff`, `kubectl diff -k
<folder>`), then apply only what you mean to change: by label (`-l`, steps 5 and 7), or, for an
object with no label of its own, by name from the rendered folder (the topic Job, step 6). The one
exception is a namespace with nothing of ours running in it (step 5).

### Check the Spark driver's exit code, not the Job

On 3 Dec `load-cassandra`'s driver exited 1 on its first line
(`ValueError: invalid literal for int() with base 10: 'tcp://10.152.183.137:9042'`, a Kubernetes
service variable), both tables stayed empty, and its Job said `Complete` (#52). The Job only runs
spark-submit, which exits 0 either way. The make targets of steps 9 and 10 now check the driver;
for a job started earlier, by hand, or after Ctrl-C:

```bash
make k8s-spark-result JOB=visits
```

It prints the job's `[visits]` lines and `OK: visits driver <pod> exited 0`, or a FAILED banner
and fails. It needs the driver pod, so run it before `make k8s-dma-cleanup`.

### `make spark-image-check TAG=<sha>` before every image bump

On 1 Dec `jobs/load_cassandra.py` failed on import in `spark-jobs:739bb90`:
`ImportError: cannot import name 'UTC' from 'datetime' (/usr/lib/python3.10/datetime.py)` (#49).
The tests run on Python 3.12 and passed; the image runs 3.10.12. The check runs every job in
`spark/jobs` with `--help` inside the pushed image, so a job that can't start fails there, not on
school. On `739bb90` it printed `FAIL jobs/load_cassandra.py --help`.

### `make k8s-health` before and after any change

A pod can be Running while the data stops: a producer that sends nothing, offsets that don't
grow, a recorder that writes no files. The Kafka restart of 29 Nov was checked by hand that way,
before and after: pod restarts, each recorder's batch and end offsets, the size and file count of
`/lake/raw`, the producer's counters ([school-deploy-2026-11-29.md](school-deploy-2026-11-29.md)).
`make k8s-health GAP=<seconds>` (#58) does those checks in one command, except that it counts
today's files rather than sizes (see "Health before and after" above).

## More

- [infra/k8s/README.md](../infra/k8s/README.md): what runs, images, secrets, how to stop
- [infra/k8s/spark/README.md](../infra/k8s/spark/README.md): the Spark objects, scratch space,
  the DMA Jobs, the OrbStack rehearsal
- [school-deploy-2026-11-29.md](school-deploy-2026-11-29.md),
  [dma-october.md](dma-october.md), [dma-august-to-november.md](dma-august-to-november.md): the
  runs on school, with all numbers
- [spark-milestones.md](spark-milestones.md): the Spark work, V1 for the visits
- [decisions.md](decisions.md): why things are the way they are
