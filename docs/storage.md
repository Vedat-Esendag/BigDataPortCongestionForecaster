# Cassandra: how it works in this project

This explains what the serving store holds, where its data comes from, why it is built the way
it is, and how to run and inspect it. For the whole data flow see
[architecture.md](architecture.md).

## The short version

| Store | Role | Holds | If it is lost |
|---|---|---|---|
| **HDFS** | The main store (the data lake) | Raw, standardized and curated data, kept indefinitely | Real data loss |
| **Kafka** | The conveyor belt between stages | Recent live messages only (days) | The live path stops; HDFS still has what was recorded |
| **Cassandra** | Serving store for the dashboard | The visits of the port analysis, shaped for the dashboard's two questions | Rebuilt from HDFS by one job |

Cassandra sits at the **end** of the batch path. It never sees raw AIS messages, and nothing
analyses data inside it: Spark computes the visits, and Cassandra keeps them in a shape the API
can read in milliseconds.

```
/lake/standardized/ais_positions/source=dma   (clean_dma.py)
        │  spark/jobs/esbjerg_visits.py (#20)
        ▼
/lake/curated/visits/month=YYYY-MM            Parquet, VISITS_SCHEMA
        │  spark/jobs/load_cassandra.py (#21), writes over old rows, then deletes stale keys
        ▼
Cassandra: visits_by_port_month, stays_by_vessel
        │  services/api (#12), read only
        ▼
/visits, /movements, /vessels/{mmsi}/stays ──► dashboard (#13)
```

---

## Cassandra: the visits

### What it holds

One row per visit of a ship to the harbour, with every column of the visits contract
(`VISITS_SCHEMA` in [spark/common/visits.py](../spark/common/visits.py), described in
[spark-milestones.md](spark-milestones.md) V1): ship, arrival, departure, time in port, and the
quality flag (`complete`, `incomplete` or `ambiguous`, with a reason). The same visit is stored
twice, once per question the dashboard asks:

| Table | Primary key | Answers |
|---|---|---|
| `visits_by_port_month` | `((port, month), arrival, mmsi)` | "visits to Esbjerg between these times" (`/visits`, `/movements`) |
| `stays_by_vessel` | `((mmsi), arrival DESC, port)` | "every stay of this ship, newest first" (`/vessels/{mmsi}/stays`) |

The tables are defined in [cassandra/schema.cql](../cassandra/schema.cql), keyspace
`portcongestion`.

### Where it comes from

[spark/jobs/load_cassandra.py](../spark/jobs/load_cassandra.py) reads
`/lake/curated/visits`, collects the rows on the driver (a few thousand), and writes every visit
of the loaded months (default: all of them) to both tables, with prepared statements run
concurrently. Then it deletes from both tables the visits of those months that the lake no longer
has, counts, and fails if the loaded months or the two tables disagree with the lake. It never
truncates (#82).

It writes with the Python `cassandra-driver`, not the Spark Cassandra connector: that connector
has no release for Spark 4, and our image runs 4.2.0. At this size the driver collecting the
rows is fine; at millions of rows it would not be, and a connector or a per-partition write would
be needed.

Run it after the visits job: `make k8s-load-cassandra` on school (Job
`infra/k8s/spark/school/one-off/job-load-cassandra.yaml`), or locally
`spark-submit spark/jobs/load_cassandra.py --visits <path> --cassandra localhost`.

### How the tables are designed

Cassandra is fast only when a query matches how the data is laid out on disk. So the tables are
designed **from the dashboard's questions**, not from the shape of the data:

- **`(port, month)` is the partition key** of `visits_by_port_month`. All visits to Esbjerg that
  arrive in one month are stored together, on one node, sorted by arrival. "Visits from 3 to 10
  October" reads one partition and a contiguous slice of it. The month keeps partitions bounded
  (Esbjerg has a few thousand visits a month), which Cassandra needs: a partition that grows
  forever gets slow. A range across months reads one partition per month; the API finds which
  months exist with `SELECT DISTINCT port, month`, which only reads partition keys.
  This listing is the one query that names no partition key.
- **`mmsi` is the partition key** of `stays_by_vessel`, with `arrival DESC` as clustering order,
  so one ship's history is one partition read, newest first, with no sorting.
- **Departures in a range** can't be read directly, because the table is ordered by arrival. The
  API reads the arrival months that can hold them (up to 120 days before the range) and filters on
  `departure`.

Writing the same visit to two tables is the normal Cassandra way (denormalisation): disk is cheap,
and each read then hits exactly one partition.

### Why a reload gives no duplicates

In Cassandra, writing a row whose primary key already exists **replaces** that row. So a visit
that was still open at the lake's last day, and later got its departure, is updated in place:
same port, month, arrival and MMSI. A visit that disappeared from the lake (its key changed when
new days joined two stays, or the rules changed) is deleted after the writes: the load lists the
keys `visits_by_port_month` holds for each loaded month and deletes, from both tables, those the
lake doesn't have. Running the load twice leaves the same rows.

The tables are never empty while a load runs (#82). Until 13 Dec the load truncated both tables
first, so `/visits` could briefly answer with nothing. Now, at worst, a reader sees a visit's old
row next to its new one for the moment between the writes and the deletes. Deleting whole
partitions by MMSI is avoided: it would also delete that ship's rows from months that are not
being loaded.

### Why Cassandra: benefits and trade-offs

**Benefits**

- **Fast, predictable reads for known questions.** A query that names the partition key is a
  single disk lookup and a slice, milliseconds however much history there is. That is what a web
  API behind a dashboard needs.
- **Scales out without a redesign.** Partitions spread over nodes by hash. More ports or more
  years mean more partitions, not bigger ones, and more nodes can be added.
- **No single master.** Every node can take reads and writes (Dynamo-style ring, gossip), and with
  a replication factor above 1 a node can fail without downtime. Consistency is tunable per query.
- **Writes are cheap** (append to a commit log and a memtable), which suits bulk reloads.

**Trade-offs**

- **Queries must be known up front.** No joins, no ad-hoc `WHERE` on any column: a new question
  usually means a new table. We store each visit twice for exactly this reason. Ad-hoc analysis
  stays in Spark over HDFS.
- **Hard to set up and run.** It is a JVM database with heavy memory needs (on the laptop stack it
  gets 1.25 GiB just to start), slow startup (one to two minutes), and operational concepts
  (compaction, tombstones, repair) a relational database hides.
- **Eventual consistency by default.** Fine for derived, reloaded data like ours; something to
  think about for data written from many places at once.
- **One node here.** The keyspace uses `SimpleStrategy` with replication factor 1, because the
  school cluster is a single node. That gives no fault tolerance, which is acceptable only because
  the data is derived: the load job rebuilds both tables from HDFS in one run. On a real cluster:
  `NetworkTopologyStrategy`, factor 3.

**Why not the alternatives**

- **HDFS directly**: built for Spark scanning large Parquet files, which takes seconds. A poor fit
  for "these visits, now" inside a web request.
- **Redis**: everything in memory, no time-range queries; months of visits there would be costly
  and awkward.
- **A relational database (PostgreSQL)**: would do this job well at this size, with ad-hoc SQL.
  Cassandra was chosen for the course's scale-out requirement and is demonstrated here; at our
  volume its advantage is the predictable read path, not raw capacity.

---

## How the API reads it

The API (`services/api`) only reads, and only Cassandra (`VISITS_SOURCE=cassandra`; `fixture`
serves a sample file instead, for development and tests).

| Endpoint | Table | Query |
|---|---|---|
| `GET /visits?from=&to=&quality=&ship_type=&large=` | `visits_by_port_month` | one partition per month in the range, `arrival >= ? AND arrival < ?`; quality, type and `large` filtered in the API |
| `GET /movements?from=&to=&bucket=day\|hour&large=` | `visits_by_port_month` | as above, from 120 days before `from`; arrivals and departures counted per bucket and quality |
| `GET /vessels/{mmsi}/stays?from=&to=` | `stays_by_vessel` | one partition, newest first |
| `GET /forecast?port=` | `eta_runs_by_port`, then `eta_ships_by_run` | the newest run (`LIMIT 1` on `scored_at DESC`), then that run's partition; ships heading in first, then waiting off port, then leaving, nearest first; `[]` when no run is stored |
| `GET /live?port=` | `eta_runs_by_port`, then `live_positions_by_run` | the same newest run, then its live positions partition (#81); ships moving first, those in the harbour (`in_port`) last; `[]` when no run is stored |
| `GET /vessels?port=` | `vessel_profiles` | one partition per port (`WHERE port = ?`), joined in the API with the visits of `visits_by_port_month` |
| `GET /vessels/{mmsi}?port=` | `vessel_profiles` | the same port partition, then the one vessel; the vessel's row of the newest run comes from `/live`'s tables; 404 if it has neither a profile nor a visit |
| `GET /stats/{name}` | `dashboard_stats` | one partition per name (`WHERE name = ?`); `name` is `eta_test`, `eta_live`, `crew_eta`, `pipeline` or `quality`; 404 until the nightly job has written it |
| `GET /forecast/runs?port=&limit=` | `eta_runs_by_port` | the newest `limit` runs of the port (default 96, `LIMIT ?` on `scored_at DESC`) |
| `GET /forecast/{mmsi}/runs?port=` | `eta_runs_by_port`, then `eta_ships_by_run` | the newest runs, then each run's ships partition for the runs after the last daily check; the older ETAs come from the `eta_live` stat |
| `GET /ready` | `visits_by_port_month` | 200 if the `SELECT DISTINCT` answers, 503 if not |

`/forecast` (#79) serves the tables `spark/jobs/score_eta.py` writes (#78, the live ETA in
[eta/HOW_IT_WORKS.md](eta/HOW_IT_WORKS.md), "Live scoring"). The scorer writes a run's ships
first and its run row last, so the run the API finds always has all its ships. Each ship carries
the run's `scored_at`, `data_until`, `model_version` and `model_git_sha`. A ship heading in has
an `eta` and its `typical_error_min`: the hybrid's median validation error for that lead, a
typical error, never a confidence interval.

`/live` (#81) serves the last live position of every ship seen in the port box in the 30 minutes
before that run, for the map: harbour craft and ships in the harbour too. How current they are is
the run's `scored_at`; a client that shows only current ships checks it.

When Cassandra is down the visit endpoints, `/forecast` and `/live` answer **503** with `{"store": "cassandra"}`, never
500, and `/ready` fails, so Kubernetes stops sending traffic to that pod. Rows that don't fit the
`Visit` model are skipped, logged and counted in `api_invalid_documents_total{store="cassandra"}`.
Timestamps go out as ISO 8601 in UTC (`2026-10-01T06:10:00Z`).

---

Redis was in the first design and was removed in M1 (15 Dec 2026).

---

## Running Cassandra on Kubernetes

Manifests: [infra/k8s/base/cassandra/](../infra/k8s/base/cassandra/).

| | Cassandra |
|---|---|
| Workload | StatefulSet, 1 node |
| Address in the namespace | `cassandra:9042` |
| Volume | claim `data-cassandra-0` (10 Gi) at `/var/lib/cassandra` |
| Setup | Job `cassandra-init` runs `schema.cql` |
| Load | Job `load-cassandra` (`make k8s-load-cassandra`), after `make k8s-visits` |

### Surviving restarts

Cassandra runs `nodetool drain` just before its pod stops, which writes everything still in
memory to disk. It would also recover from its commit log without that, only slower. The volume
uses the `hostpath-custom` storage class on the school cluster: the data survives pod restarts
and redeploys, but not the loss of the node, and then the load job rebuilds it.

### The keyspace Job

`cassandra-init` waits until Cassandra answers, runs `schema.cql`, and prints the resulting
tables. It runs on every deploy, which is safe because every statement says `IF NOT EXISTS` or
`IF EXISTS`. Kubernetes removes the finished Job after five minutes, because a Job can't be
changed once created and a leftover one would block the next deploy after a schema change.

`schema.cql` is the only copy of the schema. Docker compose mounts it, and Kubernetes builds a
ConfigMap from it through [cassandra/kustomization.yaml](../cassandra/kustomization.yaml).

To **change** an existing table, add an `ALTER TABLE` statement to `schema.cql`. Editing a
`CREATE TABLE ... IF NOT EXISTS` does nothing to a table that already exists. Since both visits
tables are rebuilt by the load job, dropping and recreating them is also fine.

### What deletes data

The visits in Cassandra are derived, so what matters most is what deletes the data they are
rebuilt from.

- **Kafka** keeps messages 7 days (the broker default; no topic sets its own `retention.ms`).
  After that a live message exists only if it was written to HDFS.
- **HDFS** (`/lake`) keeps everything until a job replaces it. Cleaning a day again
  (`make k8s-dma-clean`) deletes that day's folder in `standardized` first and writes it anew
  (`replace_day_partitions` in `common/esbjerg_r1.py`). The visits job replaces whole months in
  `/lake/curated/visits` and leaves the other months alone.
- **Quarantine** (`/lake/quarantine/ais_positions/source=dma/day=<day>`) is never cleaned up on
  its own. It changes only when its day is cleaned again, which replaces the day's rejects the
  same way, so a day's old rejects go with its old rows.
- **Cassandra**: every load replaces the visits of the months it loads and deletes the ones the
  lake no longer has (above); it never truncates. `kubectl delete pvc
  data-cassandra-0` deletes the tables for good; `make k8s-load-cassandra` refills them from the
  lake.
- Restarting or deleting a **pod** loses nothing. `kubectl delete -k infra/k8s/overlays/school`
  keeps the Kafka, HDFS and Cassandra claims, because Kubernetes never deletes claims created by
  a StatefulSet.

### Looking inside

```bash
source infra/k8s/cluster/env.sh

kubectl logs job/cassandra-init                                    # did the schema apply?
kubectl exec cassandra-0 -- cqlsh -e 'DESCRIBE TABLES' -k portcongestion
kubectl exec cassandra-0 -- cqlsh -e "SELECT count(*) FROM portcongestion.visits_by_port_month"
kubectl exec cassandra-0 -- cqlsh -e "SELECT arrival, mmsi, name, quality FROM portcongestion.visits_by_port_month WHERE port='dkebj' AND month='2026-10' LIMIT 10"
kubectl exec cassandra-0 -- cqlsh -e "SELECT arrival, port, stay_min, quality FROM portcongestion.stays_by_vessel WHERE mmsi=219000123"
kubectl logs -l spark-role=driver,spark-job=load-cassandra | grep load-cassandra   # the last load
```

### When something is wrong

| Symptom | Likely cause |
|---|---|
| Cassandra pod logs `Permission denied` on its data folder | The volume isn't writable for the non-root user. `fsGroup: 999` normally fixes this, but some storage types ignore it. |
| Cassandra pod stuck `Pending` | Its volume claim can't be bound. `kubectl describe pvc data-cassandra-0` shows why. |
| `kubectl apply` fails with "field is immutable" on `job/cassandra-init` | The previous Job is less than five minutes old. Wait, or `kubectl delete job cassandra-init`, then deploy again. |
| `load-cassandra` fails with `unconfigured table` | `cassandra-init` hasn't run the new `schema.cql` yet. Deploy again, then reload. |
| API `/ready` is 503 and `/visits` says `cassandra is unavailable` | Cassandra is down, still starting, or the tables are missing. `kubectl logs deploy/api` shows the driver's error. |
| `/visits` is empty | The load hasn't run, or the visits job wrote nothing for that month. Count the tables (above). |
