# Port Analysis Tool

Big Data and Data Science Technology, SDU. A group project.

The Port Analysis Tool shows a port planning analyst in Esbjerg how ships used the harbour:
when they arrived and left, how long each stay lasted, and how far each visit can be trusted. It
is built from the AIS history the Danish Maritime Authority (DMA) publishes, and it runs on the
course's Kubernetes cluster. Live AIS and weather are recorded in the data lake, and every 15
minutes the live ships are given an arrival-time estimate (ETA).

![The Now page, replaying the run of 15 Dec 18:15 with three ships coming in](docs/images/dashboard-now.png)

## What the duty planner sees

Four pages, for the harbour duty planner: who is here, who is coming in the next hour, and is
that normal ([docs/dashboard.md](docs/dashboard.md)).

- **Now:** every ship seen in the last 30 minutes, in a list and on a map of the harbour, both with
  the same filters. For the ships coming in: the ETA the crew sent and ours with its range (±13 min
  for distance and speed), how late the ship is, and whether it may have to wait. A gauge counts the
  late merchant ships. A red banner says when the feed or the ETA job is more than 30 minutes behind.
  Any stored run can be replayed, by a button or by its address, clearly labelled as not live.
- **History:** arrivals per day, by weekday and time of day, stay lengths and visits by group,
  for a period and a group (merchant by default). Every figure lists the visits behind it, and a
  day shows who was in port as a timeline.
- **Vessels:** every vessel that visited, sortable, or as tiles by group.
- **Data and accuracy:** the pipeline's numbers, the ETA's test accuracy by lead with 95 % ranges,
  the live check of our ETAs, the crew ETA against the real arrival, and data quality.
- **Merchant** means Cargo, Tanker or Passenger and 50 m long or more, apart from 9 standby,
  offshore and ferry vessels classified by hand (`config/dashboard.yaml`). The API serves each
  vessel's group; the pages never work it out themselves.
- **Data quality per visit:** `complete`, `incomplete` (the ship was already inside when the data
  starts, or no exit is seen before it ends) or `ambiguous` (a silence over 6 h inside the harbour,
  or a stay under 10 min). The rules are in [docs/spark-milestones.md](docs/spark-milestones.md)
  (V1).

![The History page, merchant vessels since 1 Aug](docs/images/dashboard-history.png)

The screenshots are of the API in fixture mode on data cut from the school cluster on 16 Dec 2026.

School visit history refreshes every six hours, one published DMA day per run. DMA publishes
historical files a few days after the vessel movements. The API can lag further during a
backfill. See [school data maintenance](docs/school-data-maintenance.md) for the rollout and checks.

### The numbers behind it

| What | Number | Date and source |
|---|---|---|
| DMA days in the lake | 138 days, 2026-08-01 to 2026-12-16 (119 days to 2026-11-27 at the first load) | 19 Dec 2026: 138 day files in `/lake/landing/dma` (`GET /stats/pipeline`), newest day from the refresh-visits log; first load: docs/dma-august-to-november.md |
| Rows DMA published for the first 119 days | 2,256,552,152 | first load, 29 to 30 Nov 2026: docs/dma-august-to-november.md:17 |
| Esbjerg rows, first 119 days | 41,839,985: 31,088,121 kept, 10,751,864 quarantined | first load, 29 to 30 Nov 2026: docs/dma-august-to-november.md:17 |
| Visits | 2,493: 2,227 complete, 190 incomplete, 76 ambiguous | 19 Dec 2026, from `GET /visits` |
| Merchant vessels (M2 rule) | 164 vessels, 450 visits | 19 Dec 2026, from `GET /vessels` (the Vessels page); the rule: docs/dashboard.md |
| Cassandra | 7 tables; the visits are in `visits_by_port_month` and `stays_by_vessel` | cassandra/schema.cql |
| ETA accuracy (distance and speed, up to 2 h out) | 59 of 83 inside ±13 min on 14 to 16 Dec 2026 (the days the range was chosen on); 48 of 58 on 17 to 19 Dec 2026 (after it) | measured 19 Dec 2026 on the stored runs with the Data page's rule (`GET /stats/eta_live` gives 107 of 141 over both); the range: config/dashboard.yaml |

## How it is built

Two chains, both running in namespace `bd-gr-05` on the course cluster (one node). The history
chain builds the visits from the DMA files. The live chain records what comes in, and every 15
minutes it gives each ship near Esbjerg an arrival-time estimate (ETA). Two small daily jobs
prepare the dashboard's vessel groups and accuracy figures.

```mermaid
flowchart LR
  subgraph history["History chain: visits from the DMA files"]
    DMA["DMA daily AIS files"] --> REFRESH["refresh-visits<br/>(CronJob, every 6 h:<br/>load, clean, visits, Cassandra)"]
    REFRESH --> LANDING[("HDFS<br/>/lake/landing/dma")]
    LANDING --> STD[("HDFS<br/>/lake/standardized<br/>/lake/quarantine")]
    STD --> CURATED[("HDFS<br/>/lake/curated/visits")]
    CURATED --> CAS[("Cassandra<br/>visits_by_port_month<br/>stays_by_vessel")]
  end
  subgraph live["Live chain: recorded, and scored every 15 minutes"]
    AIS["aisstream.io<br/>WebSocket"] --> PROD["ais-producer"]
    OM["Open-Meteo<br/>wind and marine"] --> CONNECT["Kafka Connect<br/>3 HTTP sources"]
    DMI["DMI wind<br/>station 06080"] --> CONNECT
    PROD --> KAFKA[("Kafka + Schema Registry<br/>Avro, 4 topics")]
    CONNECT --> KAFKA
    KAFKA --> REC["4 recorders<br/>(Spark Structured Streaming)"]
    REC --> RAW[("HDFS<br/>/lake/raw")]
    RAW --> SCORE["score-eta<br/>(CronJob, every 15 min,<br/>Spark SQL + MLlib model)"]
    SCORE --> ETA[("Cassandra<br/>eta_runs_by_port<br/>eta_ships_by_run<br/>live_positions_by_run")]
  end
  subgraph daily["Daily dashboard jobs"]
    STD --> PROFILES["vessel-profiles<br/>(00:40 UTC)"]
    RAW --> PROFILES
    PROFILES --> PROF[("Cassandra<br/>vessel_profiles")]
    ETA --> STATS["dashboard-stats<br/>(01:20 UTC)"]
    STATS --> STAT[("Cassandra<br/>dashboard_stats")]
  end
  CAS --> API["FastAPI API<br/>(2 replicas)"]
  ETA --> API
  PROF --> API
  STAT --> API
  API --> DASH["React dashboard<br/>(nginx)"]
```

**History.** `scripts/load_dma.py` streams each DMA day file into `/lake/landing/dma`.
`spark/jobs/clean_dma.py` keeps the rows inside the Esbjerg box and puts bad ones (invalid MMSI,
impossible position, duplicates) in quarantine with their reason. `spark/jobs/esbjerg_visits.py`
turns the cleaned positions into one row per visit of a ship to the harbour, with arrival,
departure, time in port and quality. `spark/jobs/load_cassandra.py` writes the visits into the two
visits tables over their old rows, then deletes the visits of the loaded months that the lake no
longer has, and never empties them. The API (`services/api`) reads only Cassandra, and the
dashboard (`services/dashboard`) reads only the API. On school the `refresh-visits` CronJob
(`spark/jobs/refresh_visits.py`) runs these steps every 6 hours, for at most one new DMA day per
run. The first load ran them as one-off Kubernetes Jobs started with make targets
([docs/runbook.md](docs/runbook.md), steps 8 to 10). The CronJob is running. Those Jobs are still
there for a backfill, and the CronJob needs pausing only while a backfill runs
([docs/school-data-maintenance.md](docs/school-data-maintenance.md)).

**Live.** The producer (`services/ais-producer`) subscribes to aisstream.io for the Esbjerg box
and writes `ais.position` and `ais.static`. Kafka Connect polls Open-Meteo (hourly) and DMI (every
10 minutes) into `weather.forecast` and `weather.observation`. Each of the four topics has a
recorder (`spark/streaming/kafka_to_lake.py`) that writes it as Parquet to `/lake/raw`, one folder
per topic and day (for example `/lake/raw/ais_position/day=2026-12-02/`), every minute.

Every 15 minutes the `score-eta` CronJob (`spark/jobs/score_eta.py`, Spark in local mode in its
own pod) takes each ship's newest position from the raw zone, works out an ETA with the hybrid
rule (distance divided by speed when it is close, the MLlib model otherwise) and writes the run
to Cassandra. The API serves it as `/forecast` and `/live`. So far every live ETA has come from
distance divided by speed (150 of 150 rows, 14 to 19 Dec 2026): the model has not answered live
yet.

### Three Spark frameworks

| Framework | Where | What it does |
|---|---|---|
| Spark Structured Streaming | `spark/streaming/kafka_to_lake.py`, run as 4 StatefulSets (the recorders) | one streaming query per topic: Avro from Kafka to Parquet in the raw zone, a micro-batch every minute, with a checkpoint in HDFS so a restart neither loses nor repeats a record |
| Spark SQL (DataFrame API), batch | `spark/jobs/clean_dma.py`, `esbjerg_visits.py`, `load_cassandra.py`, `refresh_visits.py`, `build_eta_dataset.py`, `score_eta.py`, `build_vessel_profiles.py`, `build_dashboard_stats.py` | cleaning the DMA days, building the visits, loading Cassandra, building the ETA table, scoring the live ships, the two daily dashboard jobs |
| Spark MLlib | `spark/training/train_eta.py` (the training), `spark/jobs/score_eta.py` (loads the model) | the ETA model: a `Pipeline` of `StringIndexer`, `Imputer`, `VectorAssembler` and `GBTRegressor` |

Spark 4.2.0 runs on Kubernetes directly, not on YARN; why is in
[docs/decisions.md](docs/decisions.md) (section 2, item 18).

### What runs on school

| Component | Kind | Image or version |
|---|---|---|
| Kafka (KRaft, 1 broker), Schema Registry | StatefulSet, Deployment | Confluent Platform 8.4.0 (Kafka 4.4); `cp-kafka:8.4.0`, `cp-schema-registry:8.4.0` |
| HDFS namenode and datanode | StatefulSets | `apache/hadoop:3.5.0` |
| Cassandra | StatefulSet, 1 node | `cassandra:5.0.9` |
| AIS producer | Deployment | `pf/ais-producer:e953311` |
| Kafka Connect (3 weather sources) | Deployment | `pf/kafka-connect:dede587` |
| Recorders | 4 StatefulSets, a driver and an executor pod each | `spark-jobs:8fd3855` |
| `score-eta`, `refresh-visits` | CronJobs, every 15 min and every 6 h | `spark-jobs:8fd3855` |
| `vessel-profiles`, `dashboard-stats` | CronJobs, 00:40 and 01:20 UTC | `spark-jobs:7363bc6` |
| API | Deployment, 2 replicas | `pf/api:7363bc6` |
| Dashboard | Deployment, 1 replica, nginx with 2 workers | `pf/dashboard:2a4d12e` |

Our images are public on `ghcr.io/vedat-esendag`, tagged with the git commit. Checked with
`kubectl -n bd-gr-05 get deploy,sts,cronjob -o wide` on 19 Dec 2026, the dashboard on 30 Dec 2026.

## Run it locally

You need git, make, Docker with Compose, [uv](https://docs.astral.sh/uv/), Java 21 (Temurin) for
the Spark tests, and Node 24 for the dashboard. The steps per system (macOS, Ubuntu, Windows
through WSL2), with checks and fixes for common problems, are in [docs/setup.md](docs/setup.md).
Versions of every component are in [versions.env](versions.env).

**The dashboard on the API's sample data** (no Docker): the API in fixture mode and the Vite dev
server, in two terminals ([docs/dashboard.md](docs/dashboard.md) has the full-size fixtures).

```bash
cd services/api && VISITS_SOURCE=fixture uv run uvicorn api.main:app --port 8000
```

```bash
cd services/dashboard && npm ci && npm run dev    # http://localhost:5173
```

**The API and the dashboard in Docker**, on the same 16 sample visits, which ship inside the API
(`VISITS_SOURCE=fixture`, the default in compose):

```bash
docker compose -f infra/docker-compose.yml --profile apps up -d --build api dashboard
```

| What | Where |
|---|---|
| Dashboard | <http://localhost:8080> |
| API docs | <http://localhost:8000/docs> |

**The whole stack in Docker** (Kafka, Schema Registry, Connect, HDFS, Cassandra, a Spark
container, the producer, the API, the dashboard, Prometheus and Grafana), with the live chain:

```bash
cp .env.example .env            # then put your aisstream.io key in AISSTREAM_API_KEY
make up                         # every compose profile: core, storage, apps, monitoring
make topics schemas             # create the Kafka topics, register the Avro schemas
make spark-lake TOPIC=ais.position   # record a topic in the raw lake zone (spark/README.md)
```

The producer container reads the key from `.env`. Redpanda Console on <http://localhost:8085>
shows the topics fill up. `make down` stops everything, `make down-volumes` also deletes the
data. The compose profiles are `core`, `storage`, `apps` and `monitoring`; a subset is enough on a
laptop.

**The same manifests as school, on a local kind cluster:**

```bash
make local-up                   # create the cluster, build and load our images, deploy, wire, check
make local-load-sample          # the 16 sample visits into its Cassandra, for the dashboard
kubectl port-forward svc/dashboard 8080:8080   # http://localhost:8080 (after source infra/k8s/kind/env.sh)
make local-check                # check it again later (read-only)
make local-down                 # delete the cluster and its data
```

Needs Docker with 8 GB of memory, kind and kubectl. Cassandra starts empty there, so the dashboard
shows no visits until `make local-load-sample` loads the sample (it needs uv and Java 21). Details:
[infra/k8s/overlays/local/README.md](infra/k8s/overlays/local/README.md).

`make help` lists every target. Before you push: `make lint test`.

## Run it on the school cluster

[docs/runbook.md](docs/runbook.md) has every step in order, each with its check and expected
output: images and tags, secrets, failure tests, the stack, topics, the recorders, the history
load, the Spark jobs, the Cassandra load and the port-forward to the dashboard.

## Known limitations

- **The live ETA is new and its model has not answered live.** Visits are history (DMA files, a few
  days late, refreshed every six hours). The live feed is scored every 15 minutes, but every live
  ETA so far came from distance divided by speed (150 of 150 rows, 14 to 19 Dec 2026), not from
  the MLlib model. The live feed sees ships only inside the port box of `config/ports.yaml` (about
  15 nm out to sea from Esbjerg), so most ships get their first live ETA less than an hour before
  they arrive (46 of 57 approaches, 14 to 19 Dec 2026).
- **The live AIS source ends on 31 Dec 2026 (noted 19 Dec 2026).** aisstream.io, the live AIS
  source, shuts down on 31 Dec 2026 (its own notice), so the live map and the live ETAs stop then.
  The DMA history and the Vessels and Data pages keep working. The Now page can replay any stored run
  by its address; its buttons only cover the newest 2000 runs, so they are gone about 21 days after
  the last ship ([docs/demo.md](docs/demo.md)). aisstream was silent on 19 Dec 2026 from about 08:14
  to 12:02 UTC and from 14:14 UTC. It came back, and school's last position is from 23 Dec 2026,
  07:56 UTC (checked 28 Dec). A replacement (Open
  Waters, AISHub data) was tested on 19 Dec and was unsuitable for live ETAs at Esbjerg: snapshots
  every 5 minutes, 2 to 6 minutes late, no static data.
- **One node, one copy of everything.** HDFS keeps one copy of each block (`dfs.replication` 1),
  every Kafka topic has replication factor 1, and the Cassandra keyspace has replication factor 1.
  A stopped pod is replaced and continues from its volume or, for Schema Registry, from Kafka:
  Kafka and the recorders were restart-tested on school on 29 Nov, the API pod, Schema Registry
  and `cassandra-0` on 5 Dec, all without data loss; the HDFS namenode was not, on purpose, and no
  test was a hard crash ([docs/failure-tests.md](docs/failure-tests.md)). That is fast recovery,
  not redundancy.
  Losing the node loses the data. The Cassandra tables can be rebuilt from the lake; the lake
  can't be rebuilt from anything on the cluster.
- **Small files.** A recorder writes a file per Kafka partition and day on every one-minute
  trigger, and nothing compacts them. On 3 Dec 2026 (19:35 UTC, `hdfs dfs -count`),
  `/lake/raw/ais_position/day=2026-12-02` held 3,967 files with 18,233,079 bytes (4,596 bytes per
  file on average), and `/lake/raw/ais_static/day=2026-12-02` 2,211 files with 10,690,666 bytes.
- **The map tiles come from the internet** (OpenFreeMap,
  `services/dashboard/src/components/HarbourMap.tsx`), so the demo browser needs a connection.
- **The zones in `config/ports.yaml` are rough** and marked as placeholders. The map does not draw
  them: it draws the harbour zone the visits use (`PORT_ZONE` in `spark/common/esbjerg_r1.py`).
- **Leftovers of the first design** were removed from the running system in M1
  ([docs/decisions.md](docs/decisions.md)). The old notes in that file still describe them.

## Documentation

| Document | What |
|---|---|
| [docs/runbook.md](docs/runbook.md) | the school runbook, every step in order |
| [docs/decisions.md](docs/decisions.md) | the choices made, and why |
| [docs/spark-milestones.md](docs/spark-milestones.md) | the Spark work step by step, with real output; V1 is the visits |
| [docs/dashboard.md](docs/dashboard.md) | the dashboard on school, with screenshots |
| [docs/dma-august-to-november.md](docs/dma-august-to-november.md) | the 119 DMA days on school, per day |
| [docs/school-deploy-2026-11-29.md](docs/school-deploy-2026-11-29.md) | the school deploy of 29 Nov and its restart tests |
| [docs/failure-tests.md](docs/failure-tests.md) | the failure tests and scalability runs on school (4 and 5 Dec), and the one-node high-availability trade-off |
| [docs/storage.md](docs/storage.md) | the Cassandra tables and how the API reads them |
| [docs/architecture.md](docs/architecture.md) | the architecture as built: components, data flow, formats, traits |
| [docs/first-design.md](docs/first-design.md) | the first design, kept as a record |
| [infra/k8s/README.md](infra/k8s/README.md) | the Kubernetes setup on school |
| [infra/k8s/spark/README.md](infra/k8s/spark/README.md) | Spark on school, the one-off Jobs, the local rehearsal |
| [docs/setup.md](docs/setup.md) | installing the tools, per system |

## How the repo is organized

```
config/            ports.yaml (everything port-specific), dashboard.yaml (groups, merchant rule,
                   ETA range), eta_eval.yaml (ETA evaluation), thresholds.yaml (mostly unused)
schemas/avro/      one .avsc per Kafka topic: the contract between all components
services/
  ais-producer/    aisstream WebSocket to Kafka (Python, uv)
  api/             FastAPI: visits, movements, stays, forecast, live, vessels and stats endpoints
  dashboard/       React + TypeScript + Vite, MapLibre map, charts drawn as SVG, served by nginx
spark/
  jobs/            the batch jobs: clean_dma, esbjerg_visits, load_cassandra, refresh_visits,
                   build_eta_dataset, score_eta, build_vessel_profiles, build_dashboard_stats, checks
  streaming/       kafka_to_lake.py, the recorders
  common/          shared code: Avro decoding, DMA cleaning rules, visit rules, lake paths
  tests/           pytest with a local SparkSession
  training/        train_eta, evaluate_eta, weather_experiment (MLlib); train_congestion is not
                   deployed
  batch/           empty (a first-design leftover)
connect/           one JSON per Kafka Connect connector, and the Connect image
cassandra/         schema.cql: the 7 tables (visits, live ETA runs, vessel profiles, dashboard stats)
infra/             docker compose, Kubernetes (k8s/: base, apps, overlays, spark), monitoring
scripts/           load_dma.py, check_visits.py, create_topics.sh, register_schemas.py and more
docs/              runbook, decisions, milestones, the runs on school
notebooks/         exploration only; nothing in the pipeline imports from here
```

## Team conventions

- Work on a feature branch, never on `main`.
- Every change goes through a pull request that one teammate reviews before it is merged.
- **Never commit `.env`** or any key. Secrets come from the environment; `.env.example` holds names
  only.
- Run `make lint test` before you push. CI runs the same, plus a dashboard build and a compose check.
- Change a version in `versions.env`, not in five places. Change a schema in `schemas/avro/` and
  re-run `make schemas`.
