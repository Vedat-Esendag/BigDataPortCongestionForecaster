# Spark on the school cluster, and its rehearsal on OrbStack

| Folder | What |
|---|---|
| `school/` | Spark settings and the two recorders, namespace `bd-gr-05`. Safe to deploy as a whole |
| `school/one-off/` | The smoke job, the test sender, the lake check, the scratch check, the DMA loader and cleaning job, and the week count: one-off Jobs, applied one at a time by hand (the DMA ones and the week count through make) |
| `school/image/` | The image for both (a kustomize Component), with the IMAGE setting |
| `rehearsal/` | **Local OrbStack only.** The base Kafka, Schema Registry, HDFS and Spark RBAC, plus `school/` and `school/one-off/` with a local image, and a `hostpath-custom` storage class |
| `rehearsal/hdfs-replicated/` | **Local OrbStack only.** The rehearsal's HDFS with 3 datanodes and `dfs.replication` 3, for the three-copy demo in `docs/failure-tests.md` |

`school/` adds only Spark objects. Kafka, Schema Registry, HDFS and the `spark` service account
come from `overlays/school`. Deploy it with `make k8s-diff-spark` and `make k8s-apply-spark`
(`infra/k8s/deploy.sh diff|apply spark`, with the same `bd-gr-05` namespace guard as
`make k8s-apply`; `SELECTOR=<labels>` for some objects only).

The one-off Jobs are kept out of `school/` so that deploying it never runs them: `send-fixtures`
would put test rows into the real `ais.position` and `ais.static` topics, and from there into the
lake. On the school cluster, run one with
`kubectl apply -k infra/k8s/spark/school/one-off -l one-off=<name>`.

## What is in `school/` and `school/one-off/`

| Object | Kind | What it does |
|---|---|---|
| `spark-school-conf` | ConfigMap | `spark-defaults.conf`: master, namespace, sizes, `dfs.replication 1` |
| `spark-school-env` | ConfigMap | `kafka:9092`, `http://schema-registry:8081`, `hdfs://hdfs-namenode:8020` |
| `kafka-to-lake-ais-position`, `kafka-to-lake-ais-static` | StatefulSet + headless Service | the recorders (`spark/streaming/kafka_to_lake.py`), running all the time |
| `smoke-count` | Job, in `one-off/` | counts the fixture in the image, prints `rows 20` |
| `send-fixtures` | Job, in `one-off/` | test sender: 20 rows to `ais.position`, 6 to `ais.static` |
| `lake-check` | Job, in `one-off/` | rows, duplicates and offset gaps per dataset in `/lake/raw` |
| `scratch-check` | Job, in `one-off/` | forces about 400 MB of shuffle files, to see them land on `/spark-local` |
| `load-dma` | Job, in `one-off/` | DMA zips to `/lake/landing/dma`, script from the `load-dma-script` ConfigMap |
| `clean-dma` | Job, in `one-off/` | landing CSVs to the Esbjerg rows in `/lake/standardized/ais_positions/source=dma` |
| `week-count` | Job, in `one-off/` | independent count of cleaned days, script from the `week-count-script` ConfigMap |
| `dma-history` | Job, in `one-off/` | DMA days to the history box (`source=dma_history`), one day at a time, raw landing file deleted after each day; scripts from the `dma-history-script` ConfigMap (#84) |
| `visits` | Job, in `one-off/` | standardized rows to one row per visit in `/lake/curated/visits/month=YYYY-MM` (#20), whole months: `make k8s-visits FROM=... TO=...` |
| `load-cassandra` | Job + `spark-pod-templates` ConfigMap, in `one-off/` | `/lake/curated/visits` to the Cassandra visits tables (#21), full reload: `make k8s-load-cassandra` |
| `clean-dma-history` | Job, in `one-off/` | landing CSVs to the wider history box in `source=dma_history_main` (#77): `make k8s-dma-clean-history FROM=... TO=...` |
| `eta-data` | Job, in `one-off/` | that history box to the ETA table `/lake/curated/eta_training_history_main` (#77): `make k8s-eta-data FROM=... TO=...` |
| `train-eta` | Job, in `one-off/` | the ETA model with the committed choices to `/models/eta-vedat` (#77), with a test check: `make k8s-eta-train` |
| `eta-check` | Job, in `one-off/` | the same check on the original `/lake/curated/eta_training_history`, read-only, model to `/models/eta-vedat-check`: `make k8s-eta-check` |
| `eta-schema` | Job + `eta-cassandra-schema` ConfigMap, in `one-off/eta-schema/` | the ETA tables in Cassandra from `cassandra/schema.cql` (#78): `make k8s-eta-schema` |
| `eta-monthly` | Job, in `one-off/` | the full-year monthly backtest and final ETA model to `/models/eta-year` (#117), once; checks the root disk and the pinned image first: `make k8s-eta-monthly` |
| `score-eta` | Job, in `one-off/` | the ships near port from the live feed, scored with #77's model, to the ETA tables (#78): `make k8s-score-eta` |
| `score-eta` | CronJob, in `scheduled/` | the same scoring every 15 minutes, in local mode in its own pod; ships suspended: `make k8s-score-eta-cron ACTION=apply\|resume\|suspend\|status` |
| `refresh-visits` | CronJob, in `school/maintenance/` | Loads and publishes the next DMA day; ships suspended. See [school data maintenance](../../../docs/school-data-maintenance.md). |

Two settings are marked in the files:
- **IMAGE** (`school/image/kustomization.yaml`, one place for both folders):
  `ghcr.io/vedat-esendag/spark-jobs:<git sha>`, public, linux/amd64. To use a new build, push
  it and change `newTag` there. `make spark-image` builds
  `spark-jobs:<git sha>` locally. `make spark-push` builds the linux/amd64 variant and pushes it to
  `$SPARK_REGISTRY/spark-jobs:<git sha>` (default `ghcr.io/vedat-esendag`); it refuses a tree
  with uncommitted or untracked files. `make images-push` pushes it together with our other
  images, with the same tag (`infra/k8s/README.md`, Images).
- **NETWORKPOLICY** (`school/spark-defaults.conf`): one line skips the NetworkPolicy that Spark
  4.2 creates in cluster mode, because the `spark` Role may not create it.

### Scratch space on the /data disk (#22)

The node's root disk is shared by every group and nearly full. A Spark job that writes its temp
and shuffle files there can push the node into disk pressure and get every group's pods evicted.
So no Spark pod here writes scratch data to its own filesystem:

- **Pods Spark creates** (cluster-mode drivers, all executors) get a volume `spark-local-dir-1`
  from `school/spark-defaults.conf` (SCRATCH): an on-demand claim of storage class
  `hostpath-custom`, which lives on the node's `/data` disk, mounted at `/spark-local`. Spark
  uses it instead of the default emptyDir and sets `SPARK_LOCAL_DIRS=/spark-local`.
  `java.io.tmpdir` and `TMPDIR` point there too.
- **Pods Spark does not create** (the recorders in client mode, `lake-check` in local mode) mount
  their own `/spark-local`: an ephemeral `hostpath-custom` claim, which lives as long as the pod.

The driver pod owns every claim of its job. Spark's own clean-up at the end of a job is refused,
because it deletes by label (`deletecollection`), which the `spark` Role does not have and our
token can't grant. Spark does remove its files, so the leftover claims are empty, but they stay
until the driver pod is deleted. After a one-off job:

```bash
kubectl -n bd-gr-05 delete pod -l spark-role=driver,spark-job=<name>
```

That removes the driver, its executor pods and all their claims. Never put an ephemeral-storage
limit on a Spark pod: the scratch files would count against it.

What still goes to a pod's own filesystem, small and of fixed size: the JVM's
`/tmp/hsperfdata_spark` (32 KB) and, on executors and cluster-mode drivers, a copy of the job's
own jar or `--py-files` in the working directory.

To check it (the rehearsal below, or on school in the #26 window): run the `scratch-check` Job
and, while it runs, look inside an executor:

```bash
kubectl -n bd-gr-05 get pvc
```

```bash
kubectl -n bd-gr-05 exec <executor pod> -- sh -c 'echo $SPARK_LOCAL_DIRS; df -h /spark-local; du -sh /spark-local'
```

### DMA days (#10)

Load the days, then clean them, for the same FROM and TO (both included). Never edit the days in
the Job files: the make targets set `DMA_FROM` and `DMA_TO` when they apply the Job
(`school/run-dma.sh`), so the Job on the cluster shows which days it ran. A finished Job of the
same name is replaced; a running one is never touched. DMA publishes a day about 3 days late; a
day that is not there yet is skipped and the Job ends with exit code 3.

```bash
make k8s-dma-load FROM=2026-10-01 TO=2026-10-07
```

```bash
kubectl -n bd-gr-05 logs -f job/load-dma
```

The loader runs in any spark-jobs image, with `scripts/load_dma.py` from the `load-dma-script`
ConfigMap, which the target refreshes first. The cleaning job needs an image with
`spark/jobs/clean_dma.py` (IMAGE setting above):

```bash
make k8s-dma-clean FROM=2026-10-01 TO=2026-10-07
```

The Spark targets (`k8s-dma-clean`, `k8s-visits`, `k8s-load-cassandra`) wait for the job, print
its `[<job>]` log lines and **fail unless the driver pod exited 0**. Never read the result from
the Job: it only runs spark-submit, which ends 0 even when the driver fails, so the Job says
Complete either way (on 3 Dec 2026 load-cassandra's driver exited 1 and its Job said Complete).
Ctrl-C stops only the waiting. To follow the log, or to check a job later:

```bash
kubectl -n bd-gr-05 logs -f -l spark-role=driver,spark-job=clean-dma | grep clean-dma
```

```bash
make k8s-spark-result JOB=clean-dma
```

Once it has finished, delete its driver pod, which takes the executors and all claims with it
(Spark's own clean-up is refused, see Scratch space above). The Job itself goes a day after it
finishes (`ttlSecondsAfterFinished`); the driver pod does not, because Spark created it. The
driver's log goes with the pod and is the only record of lost tasks and executor OOMs, so the
target first saves it to `data/logs/dma/<driver pod>.log` and prints its exit code and how many
tasks were lost. It covers clean-dma, visits and load-cassandra drivers, deletes their pods and
claims by the driver's `spark-app-selector` label, and fails at the end if any driver had failed.

```bash
make k8s-dma-cleanup
```

To see the Job a target would apply, without a cluster:

```bash
infra/k8s/spark/school/run-dma.sh render clean-dma 2026-10-01 2026-10-07
```

#### History-box days without keeping the raw files (#84)

`scripts/dma_history.py` loads, cleans and deletes one day at a time, so a day's ~3 GB of raw
CSV is gone before the next day starts. Per day: `load_dma.py` streams the zip to
`/lake/landing/dma/day=<day>`, `clean_dma.py --box history` (Spark local mode in the Job's pod,
scratch on its `spark-local` claim on the /data disk) writes `source=dma_history` in the
standardized and quarantine zones and the day's load log last, and once the load log is there and
balanced, the landing folder is deleted. A day with a load log is skipped, so a rerun resumes and
the days already there (1 Aug to 27 Nov 2026) are never written again or their landing touched. A
failed day keeps its landing file for the next run; three failed days in a row stop the run.

```bash
make k8s-dma-history FROM=2025-12-01 TO=2025-12-01
```

```bash
kubectl -n bd-gr-05 logs -f job/dma-history | grep -F '[dma-history]'
```

Each day logs `raw_bytes`, `filtered_bytes`, rows and seconds; the last line is a JSON summary.
No Spark driver or executor pods are created, so there is nothing to clean up afterwards.

#### Check the cleaned days independently

`scripts/week_count.py` counts the cleaned days with plain `spark.read.parquet` and none of the
repo's code, so a bug in `spark/common/dma.py` can't show up the same way in both. Per day it
prints kept rows, distinct MMSI, exact duplicate kept rows, the kept lat/lon range, quarantined
rows, and quarantined rows per exact `reject_reason`. It runs in local mode in one pod (no
executors), with the script from the `week-count-script` ConfigMap:

```bash
make k8s-week-count FROM=2026-10-01 TO=2026-10-07
```

```bash
kubectl -n bd-gr-05 logs job/week-count | grep week-count
```

Compare `kept` and `quarantined` with each day's load log below. A quarantined row has one
`reject_reason` with every reason that applies, joined by `;`, so the script's per-reason lines
add up to `quarantined`; the load log's `quarantined_by_reason` counts a row once under each of
its reasons, so its sum can be larger. `kept_exact_duplicates` compares every kept column except
the file position (`line_no`, `chunk`).

Each day's load log (rows in, kept, quarantined by reason, MMSI, seconds, shuffle) is a JSON
line in `/lake/standardized/_loads/source=dma/day=<day>/`. Numbers for 2026-10-01 are in
`docs/spark-milestones.md` (D1), and for August to November 2026 on school in `docs/dma-october.md` and
`docs/dma-august-to-november.md`.

### The ETA model (#77)

Three Jobs, in this order, each from the image (no ConfigMap code, no pip at runtime). They
write only new folders; the history box, ETA tables and models made on 7-9 Dec by PR #65's Jobs
(`source=dma_history`, `eta_training*`, `/models/eta`, `/models/history`) stay as they are.

```bash
make k8s-dma-clean-history FROM=2026-08-01 TO=2026-11-27
```

```bash
make k8s-eta-data FROM=2026-08-01 TO=2026-11-27
```

```bash
make k8s-eta-train
```

Run `make k8s-dma-cleanup` after each (it covers these drivers too).

- `clean-dma-history`: `spark/jobs/clean_dma.py --box history --source dma_history_main`, the
  landing CSVs cut to the history box of `config/ports.yaml`, into
  `/lake/standardized/ais_positions/source=dma_history_main` (and its quarantine and load logs).
  Not to be confused with `dma-history` (#84), which downloads new days into
  `source=dma_history` and deletes their landing files. It skips 1 Aug to 27 Nov, which already
  have a load log, so their landing CSVs, which this Job reads, stay.
- `eta-data`: `spark/jobs/build_eta_dataset.py` into `/lake/curated/eta_training_history_main`.
  Each day comes from the one source whose day range covers it (#96): positions from
  `dma_history` for 1 Dec 2025 to 31 Jul 2026 and from `dma_history_main` for 1 Aug to 27 Nov,
  visits from `dma_history` and from the port box `dma` for the same two ranges. Aug-Nov is read
  the way the table of the committed ETA results was built, and the old Aug-Nov extract in
  `source=dma_history` is never read. `FROM=2026-08-01 TO=2026-11-27` gives the arrival days of
  `config/eta_eval.yaml`; `FROM=2025-12-01 TO=2026-11-27` gives the full year (3 executors with
  6g each, up to 6 h). A day asked for that its source lacks stops the Job.
- `train-eta`: `spark/training/evaluate_eta.py test --other-input`. It applies
  `docs/eta/results/selection.json` (copied into the image) unchanged: no tuning. It trains on
  every arrival before the test split, as the harness does, and saves to
  `/models/eta-vedat/v=<UTC time>/`:
  - `model/`: the Spark pipeline.
  - `metadata/`: the commit (`build.git_sha`, the image's `GIT_SHA`), the image, the table and
    its date range (`input`, `trained_on`), the splits, the chosen setting, and the hybrid gate
    and cutoff.
  - `evaluation/`: the test stage run on this table, to compare with the committed
    `docs/eta/results/test.md`.

  The driver log's `[train-eta]` lines show the same test table. It never writes to
  `docs/eta/results`.

`make k8s-eta-check` runs the same check on the original table (read-only, model to
`/models/eta-vedat-check`). It exists because the GBT fit depends on the order its rows arrive
in, and that order follows the file listing, which differs between a Mac folder, a Linux folder
and HDFS. On the identical table (same fingerprint), the image's run changed many numbers of
`test.json`, while the Mac reran them exactly (the PR for #77 has the comparison). So:
- `eta-check` vs `docs/eta/results/test.md` is the effect of the file order alone;
- `train-eta` vs `eta-check` is the effect of the rebuilt data.

### The live ETA (#78)

Two Jobs, from the image. First the tables, once:

```bash
make k8s-eta-schema
```

It applies `cassandra/schema.cql` with cqlsh, like cassandra-init, but as a Job and ConfigMap of
its own (`eta-schema`, `eta-cassandra-schema-<hash>`), so the cassandra-init resources stay as
they are. Every statement is `IF NOT EXISTS` (or `DROP TABLE IF EXISTS` for tables that are long
gone), so the run adds `eta_runs_by_port` and `eta_ships_by_run` and changes nothing else. Its log
lists the tables.

Then a scoring run:

```bash
make k8s-score-eta
```

```bash
make k8s-dma-cleanup
```

`spark/jobs/score_eta.py` reads the last 8 days of the live feed (`/lake/raw/ais_position`,
`ais_static`), loads `/models/eta-vedat/v=20261212T045908Z` (named in the Job), and scores the
ships near port at the moment it starts. It writes the ships to `eta_ships_by_run`, then one row
to `eta_runs_by_port` with the counts, the model folder, the commit the model was trained with
and the image that scored. The driver's `[score-eta]` lines list every ship with its status
(`heading_in`, `waiting_off_port`, `leaving`), and the ETA and typical error of the ships heading in.
It also writes the last position of every ship seen in the port box in the last 30 minutes to
`live_positions_by_run`, for the map (#81). It writes nothing to HDFS. How the ships, status and
typical error are chosen: `docs/eta/HOW_IT_WORKS.md`, "Live scoring".

#### Every 15 minutes: the score-eta CronJob

`scheduled/cronjob-score-eta.yaml` runs the same `score_eta.py`, with the same model folder, at
:00, :15, :30 and :45 UTC, so `/forecast` is never more than about 15 minutes behind the live
feed. It ships suspended, so applying it starts nothing:

```bash
make k8s-score-eta-cron
```

```bash
make k8s-score-eta-cron ACTION=resume
```

```bash
make k8s-score-eta-cron ACTION=status
```

`ACTION=suspend` stops new runs; applying the file again also suspends it. `apply` and `resume`
check the node's root disk first and change nothing under 2 GiB free (`MIN_FREE_GIB`, the
runbook's gate for Spark Jobs); `resume` also checks that the ETA tables exist. The disk is not
checked again before each run, so suspend it when the disk gets short.

Unlike the one-off Job, a run is Spark in local mode in the Job's own pod: no driver or executor
pods, executor claims or `spark-exec-*` ConfigMaps are created, so nothing is left behind and no
`make k8s-dma-cleanup` is needed. Its scratch is a 5 Gi claim on the /data disk, removed with the
pod. `concurrencyPolicy: Forbid` skips a quarter hour while the previous run still runs, a run
that can't start within 5 minutes is skipped rather than started late, and a run is stopped after
14 minutes. The last 3 successful and 3 failed Jobs stay, with their pods and logs. Each run adds
one row to `eta_runs_by_port` and one per ship to `eta_ships_by_run`; the tables have no TTL.

### Why the recorders are StatefulSets

The driver runs inside the StatefulSet pod (client mode) and starts one executor pod. When the
driver pod dies or is deleted, Kubernetes starts a new one by itself, and it continues from the
checkpoint in HDFS, so nothing is lost or written twice. A StatefulSet with one replica starts
the new pod only after the old one is gone, so two drivers never write the same checkpoint (a
Deployment can briefly run both). The executor pods are owned by the driver pod and are removed
with it. A failed streaming query ends the process, and the container restarts.

## Rehearsal on OrbStack

**Every command passes `--context orbstack`.** Never use `cluster/env.sh`,
`cluster/kubeconfig.yaml`, `deploy.sh` or `check.sh` with this folder. Check first:

```bash
kubectl config get-contexts
```

All commands from the repo root. About 7 GiB of memory for everything; stop the compose stack
first (`make down`).

### 1. Image

```bash
make spark-image
```

It prints the tag, `spark-jobs:<git sha>` (with `-dirty` when there are uncommitted changes).
Give that image the name the rehearsal uses:

```bash
docker tag spark-jobs:<tag> spark-jobs:rehearsal
```

### 2. Kafka, Schema Registry, HDFS

Everything except the Spark objects:

```bash
kubectl --context orbstack apply -k infra/k8s/spark/rehearsal -l 'layer!=spark-jobs'
```

```bash
kubectl --context orbstack -n bd-gr-05 rollout status statefulset/kafka statefulset/hdfs-namenode statefulset/hdfs-datanode deployment/schema-registry --timeout=5m
```

### 3. Topics, schemas, HDFS folders (rehearsal only)

On the school cluster these belong to Oskar (topics, schemas) and Ahmed (HDFS folders). Here
they are one-off commands, run again after a Kafka or HDFS pod restarts (no persistent storage).

```bash
for t in ais.position ais.static; do kubectl --context orbstack -n bd-gr-05 exec kafka-0 -- kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic $t --partitions 3 --replication-factor 1; done
```

In a second terminal, keep a port-forward to Schema Registry open:

```bash
kubectl --context orbstack -n bd-gr-05 port-forward svc/schema-registry 18081:8081
```

```bash
python3 scripts/register_schemas.py --url http://localhost:18081
```

Spark runs as user `spark`, so it must own its folders:

```bash
kubectl --context orbstack -n bd-gr-05 exec hdfs-namenode-0 -- sh -c 'hdfs dfs -mkdir -p /lake/raw /checkpoints && hdfs dfs -chown -R spark /lake /checkpoints'
```

### 4. Spark settings, then the smoke job

The two ConfigMaps every Spark pod reads:

```bash
kubectl --context orbstack apply -k infra/k8s/spark/rehearsal -l app.kubernetes.io/component=spark-settings
```

If you ran `overlays/local` in this namespace before, delete its Job of the same name first
(`kubectl --context orbstack -n bd-gr-05 delete job smoke-count`). Then:

```bash
kubectl --context orbstack apply -k infra/k8s/spark/rehearsal -l one-off=smoke-count
```

On a laptop the smoke job (about 2.6 GiB) does not fit next to both running recorders: its
executors stay `Pending` (`Insufficient memory`). Run it before step 5, or first scale the
recorders to 0, and afterwards back to 1 (they continue from their checkpoints):

```bash
kubectl --context orbstack -n bd-gr-05 scale statefulset -l app.kubernetes.io/name=kafka-to-lake --replicas=0
```

The driver pod must end `Succeeded`, and its log shows `rows 20`:

```bash
kubectl --context orbstack -n bd-gr-05 get pods -l spark-role=driver,spark-job=smoke-count
```

```bash
kubectl --context orbstack -n bd-gr-05 logs -l spark-role=driver,spark-job=smoke-count --tail=-1 | grep -E '^(rows|master|executors) '
```

The scratch check (about 30 seconds) the same way, then delete its driver pod, which removes the
claims:

```bash
kubectl --context orbstack apply -k infra/k8s/spark/rehearsal -l one-off=scratch-check
```

```bash
kubectl --context orbstack -n bd-gr-05 delete pod -l spark-role=driver,spark-job=scratch-check
```

### 5. Recorders

Both recorders (StatefulSets and their Services):

```bash
kubectl --context orbstack apply -k infra/k8s/spark/rehearsal -l app.kubernetes.io/name=kafka-to-lake
```

If memory is short, apply one recorder with `-l spark-job=kafka-to-lake-ais-position`. Pods: `kafka-to-lake-ais-position-0` (driver) and `kafka-to-lake-ais-position-…-exec-1`.

```bash
kubectl --context orbstack -n bd-gr-05 logs kafka-to-lake-ais-position-0 | grep kafka_to_lake
```

### 6. Send the fixtures, check the lake

```bash
kubectl --context orbstack apply -k infra/k8s/spark/rehearsal -l one-off=send-fixtures
```

```bash
kubectl --context orbstack -n bd-gr-05 logs job/send-fixtures
```

After the next trigger (up to a minute):

```bash
kubectl --context orbstack -n bd-gr-05 exec hdfs-namenode-0 -- hdfs dfs -ls -R /lake/raw
```

```bash
kubectl --context orbstack apply -k infra/k8s/spark/rehearsal -l one-off=lake-check
```

```bash
kubectl --context orbstack -n bd-gr-05 logs job/lake-check | grep -E '^ais_'
```

`duplicates 0` and `gaps 0` mean every Kafka record is in the lake exactly once.

### Run a one-off Job again

A Job runs once. Delete it, then apply it again with the same command as above:

```bash
kubectl --context orbstack -n bd-gr-05 delete job send-fixtures
```

### Restart test

Delete the driver pod of a running recorder. The StatefulSet starts a new one, which continues
from the checkpoint. Send the fixtures again; `lake-check` then shows exactly twice the rows,
still with `duplicates 0`.

```bash
kubectl --context orbstack -n bd-gr-05 delete pod kafka-to-lake-ais-position-0
```

```bash
kubectl --context orbstack -n bd-gr-05 get pods -o wide -w
```

### Clean up

Stop the recorders and remove the Spark objects (the driver pods of `smoke-count` stay behind
as `Completed`; delete them with `-l spark-role=driver,spark-job=smoke-count`):

```bash
kubectl --context orbstack delete -k infra/k8s/spark/rehearsal -l layer=spark-jobs
```

Remove everything, the `bd-gr-05` namespace and the `hostpath-custom` storage class included
(also what `overlays/local` created there):

```bash
kubectl --context orbstack delete -k infra/k8s/spark/rehearsal
```
