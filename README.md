# Port Analysis Tool

Big Data and Data Science Technology, SDU. A group project.

The Port Analysis Tool shows a port planning analyst in Esbjerg how ships used the harbour:
when they arrived and left, how long each stay lasted, and how far each visit can be trusted. It
is built from the AIS history the Danish Maritime Authority (DMA) publishes, and it runs on the
course's Kubernetes cluster. Live AIS and weather are recorded next to it in the data lake.

![The dashboard, merchant ships only](docs/images/dashboard-merchant.png)

## What the analyst sees

One page, for the port picked at the top (Esbjerg):

- **Expected arrivals** refreshes every minute from `/forecast` for the selected port.
  It shows inbound ships in ETA order, the scoring time (UTC), and the model version.
  The typical range is the ETA plus or minus the median validation error for that lead
  time, not a confidence interval. The merchant checkbox applies here too. A failed
  refresh marks the previous result as stale. The panel also warns when the run or its
  AIS data is over 30 minutes old. An empty run shows no forecast. On school the scorer runs
  every 15 minutes (the `score-eta` CronJob). The panel is in main's dashboard code but not yet in
  the dashboard image school runs (`pf/dashboard:a5096d6`, checked 14 Dec 2026). See the
  [local replay and school checks](docs/eta/replay.md).
- **Arrivals and departures per day or per hour (UTC).** The tooltip splits each bar by data
  quality.
- **Stays per vessel:** MMSI, name, ship type, arrival, departure, time in port and a quality
  badge. Type a full MMSI to get that ship's stays, newest first.
- **Merchant ships only:** a checkbox that keeps Cargo and Tanker ships, and other ships of 90 m
  and longer that are not passenger, fishing, leisure, military or service craft (the rule is
  `large_ship` in `spark/common/esbjerg_r1.py`). Most visits are harbour craft, such as pilot boats.
- **Data quality per visit:** `complete`, `incomplete` (the ship was already inside when the data
  starts, or no exit is seen before it ends) or `ambiguous` (a silence over 6 h inside the harbour,
  or a stay under 10 min). The rules are in [docs/spark-milestones.md](docs/spark-milestones.md)
  (V1).
- **A map** of Esbjerg with the port's zones from `config/ports.yaml`.

| All ships | One ship's stays (WIND PEAK, 219032994) |
|---|---|
| ![All ships](docs/images/dashboard-all.png) | ![WIND PEAK's stays](docs/images/dashboard-stays.png) |

The screenshots are from the school cluster on 3 Dec 2026 ([docs/dashboard.md](docs/dashboard.md)).

School visit history refreshes every six hours, one published DMA day per run. DMA publishes
historical files a few days after the vessel movements. The API can lag further during a
backfill. See [school data maintenance](docs/school-data-maintenance.md) for the rollout and checks.

### The numbers behind it

| What | Number | Source |
|---|---|---|
| DMA days in the lake | 119, from 2026-08-01 to 2026-11-27 | [docs/dma-august-to-november.md](docs/dma-august-to-november.md) |
| Rows DMA published for those days | 2,256,552,152 | same |
| Esbjerg rows | 41,839,985: 31,088,121 kept, 10,751,864 quarantined | same |
| Visits | 2,232: 1,978 complete, 187 incomplete, 67 ambiguous | [docs/spark-milestones.md](docs/spark-milestones.md), V1 |
| Merchant calls among them | 668 | V1 and [docs/dashboard.md](docs/dashboard.md) |
| Rows in Cassandra | 2,232 in `visits_by_port_month`, 2,232 in `stays_by_vessel` | V1; `cqlsh` on school, 3 Dec 2026 |

## How it is built

Two chains, both running in namespace `bd-gr-05` on the course cluster (one node). The history
chain is the analysis. The live chain records what comes in, and every 15 minutes the ETA scorer
reads the newest live positions and writes an ETA for each ship near the port.

```mermaid
flowchart LR
  subgraph history["History chain: the analysis"]
    DMA["DMA daily AIS files"] --> LOAD["load-dma<br/>(Python Job)"]
    LOAD --> LANDING[("HDFS<br/>/lake/landing/dma")]
    LANDING --> CLEAN["clean-dma<br/>(Spark batch)"]
    CLEAN --> STD[("HDFS<br/>/lake/standardized<br/>/lake/quarantine")]
    STD --> VISITS["visits<br/>(Spark batch)"]
    VISITS --> CURATED[("HDFS<br/>/lake/curated/visits")]
    CURATED --> LOADC["load-cassandra<br/>(Spark batch)"]
    LOADC --> CAS[("Cassandra<br/>visits_by_port_month<br/>stays_by_vessel")]
    CAS --> API["FastAPI API<br/>(2 replicas)"]
    API --> DASH["React dashboard<br/>(nginx)"]
  end
  subgraph live["Live chain: recorded, and scored every 15 minutes"]
    AIS["aisstream.io<br/>WebSocket"] --> PROD["ais-producer"]
    OM["Open-Meteo<br/>wind and marine"] --> CONNECT["Kafka Connect<br/>3 HTTP sources"]
    DMI["DMI wind<br/>station 06080"] --> CONNECT
    PROD --> KAFKA[("Kafka + Schema Registry<br/>Avro")]
    CONNECT --> KAFKA
    KAFKA --> REC["4 recorders<br/>(Spark Structured Streaming)"]
    REC --> RAW[("HDFS<br/>/lake/raw")]
    RAW --> SCORE["score-eta<br/>(Spark + MLlib model,<br/>CronJob every 15 min)"]
    SCORE --> ETA[("Cassandra<br/>eta_runs_by_port, eta_ships_by_run<br/>live_positions_by_run")]
  end
  ETA --> API
```

**History.** `scripts/load_dma.py` streams each DMA day file into `/lake/landing/dma`.
`spark/jobs/clean_dma.py` keeps the rows inside the Esbjerg box and puts bad ones (invalid MMSI,
impossible position, duplicates) in quarantine with their reason. `spark/jobs/esbjerg_visits.py`
turns the cleaned positions into one row per visit of a ship to the harbour, with arrival,
departure, time in port and quality. `spark/jobs/load_cassandra.py` writes those visits into the
two Cassandra tables, over their old rows, without emptying them first (#82). The API (`services/api`) reads only Cassandra, and the dashboard
(`services/dashboard`) reads only the API. Each batch step is a one-off Kubernetes Job started with
a make target ([docs/runbook.md](docs/runbook.md), steps 8 to 10).

**Live.** The producer (`services/ais-producer`) subscribes to aisstream.io for the Esbjerg box
and writes `ais.position` and `ais.static`. Kafka Connect polls Open-Meteo (hourly) and DMI (every
10 minutes) into `weather.forecast` and `weather.observation`. Each of the four topics has a
recorder (`spark/streaming/kafka_to_lake.py`) that writes it as Parquet to `/lake/raw`, one folder
per topic and day (for example `/lake/raw/ais_position/day=2026-12-02/`), every minute. Every 15
minutes the `score-eta` CronJob (`spark/jobs/score_eta.py`, Spark in local mode in its own pod)
takes each ship's newest position from the raw zone, applies the ETA model and writes the run to
Cassandra; the API serves it as `/forecast` (the ETAs) and `/live` (the ships seen near the port).

### Spark frameworks

| Framework | Where | What it does |
|---|---|---|
| Spark Structured Streaming | `spark/streaming/kafka_to_lake.py`, run as 4 StatefulSets (the recorders) | one streaming query per topic: Avro from Kafka to Parquet in the raw zone, a micro-batch every minute, with a checkpoint in HDFS so a restart neither loses nor repeats a record |
| Spark SQL (DataFrame API), batch | `spark/jobs/clean_dma.py`, `esbjerg_visits.py`, `load_cassandra.py`, `build_eta_dataset.py`, run as one-off Jobs in cluster mode | cleaning the DMA days, building the visits, loading Cassandra, building the ETA training table |
| Spark MLlib | `spark/training/train_eta.py` and `evaluate_eta.py` (the `train-eta` and `eta-monthly` Jobs); `spark/jobs/score_eta.py` loads the model | the ETA model: a `Pipeline` of `StringIndexer`, `Imputer`, `VectorAssembler` and `GBTRegressor`, trained and scored by arrival time ([docs/eta/HOW_IT_WORKS.md](docs/eta/HOW_IT_WORKS.md)); `score_eta.py` applies it to the ships near the port |

Spark 4.2.0 runs on Kubernetes directly, not on YARN; why is in
[docs/decisions.md](docs/decisions.md) (section 2, item 18).

### What runs on school

| Component | Kind | Image or version |
|---|---|---|
| Kafka (KRaft, 1 broker), Schema Registry, ksqlDB | StatefulSet, Deployments | Confluent 8.4.0 |
| HDFS namenode and datanode | StatefulSets | Hadoop 3.5.0 |
| Cassandra | StatefulSet, 1 node | 5.0.9 |
| AIS producer | Deployment | `pf/ais-producer:e953311` |
| Kafka Connect (3 weather sources) | Deployment | `pf/kafka-connect:dede587` |
| Recorders | 4 StatefulSets, a driver and an executor pod each | `spark-jobs:abef6b0` (applied 12 Dec, #68) |
| ETA scorer | CronJob `score-eta`, every 15 minutes, running | `spark-jobs:7147ae7` |
| One-off Spark Jobs | Jobs | `spark-jobs:7147ae7`, the tag pinned in `infra/k8s/spark/school/image` (the recorders take it when they are next applied) |
| API | Deployment, 2 replicas | `pf/api:1652c70` (`/visits`, `/movements`, `/vessels/{mmsi}/stays`, `/forecast`, `/live`) |
| Dashboard | Deployment, nginx with 2 workers | `pf/dashboard:a5096d6` |

Our images are public on `ghcr.io/vedat-esendag`, tagged with the git commit they were built
from. Redis also still runs there, unused (see Known limitations). Checked read-only on 14 Dec 2026
at 09:55 UTC (`kubectl -n bd-gr-05 get deploy,sts,cronjob,pods`); `/forecast` and `/live` answered
from the 09:45 scoring run.

## Run it locally

You need git, make, Docker with Compose, [uv](https://docs.astral.sh/uv/), Java 21 (Temurin) for
the Spark tests, and Node 24 for the dashboard. The steps per system (macOS, Ubuntu, Windows
through WSL2), with checks and fixes for common problems, are in [docs/setup.md](docs/setup.md).
Versions of every component are in [versions.env](versions.env).

**The dashboard alone, with a mock API** (no Docker): the 16 sample visits in
`services/dashboard/mock/`.

```bash
cd services/dashboard
npm ci
npm run dev:mock                # http://localhost:5173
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

- **The analysis is batch over history.** The dashboard shows the DMA days from 1 August to
  27 November 2026, as of the last `make k8s-visits` and `make k8s-load-cassandra`. The live AIS
  and weather are only archived in `/lake/raw`; nothing analyses them yet. The live messages also
  use number codes where the DMA files use text, so they need a converter first (#15).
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
  `services/dashboard/src/components/PortMap.tsx:15`), so the demo browser needs a connection.
- **The port zones are approximate.** The polygons in `config/ports.yaml` (and so the zones
  on the map) are hand-drawn guesses, marked as placeholders in the file, not surveyed geometry.
  The visits use their own harbour zone, a rectangle of latitude and longitude (`PORT_ZONE` in
  `spark/common/esbjerg_r1.py`), which is approximate too: a ship counts as in port when it is
  inside that box.
- **Leftovers of the first design** are still in the repo, unused: nothing on school runs them
  and no job imports them. They are stubs marked `TODO(F...)`:
  - `spark/streaming/predictor.py` (a placeholder that returns the crew's ETA), `live_job.py`,
    `model_loader.py` and `outlook.py`;
  - `spark/batch/analytics_weather_delay.py` and `evaluate_forecasts.py`;
  - `spark/common/clean.py`, `features.py` (`parse_weather_forecast` raises
    `NotImplementedError`, `build_features` returns placeholder columns) and `port_events.py`.

  The live ETA is `spark/jobs/score_eta.py`, and the DMA cleaning is `spark/common/dma.py` with
  `spark/jobs/clean_dma.py`. Also unused: three sink connector configs and the ksqlDB alert
  query. On the cluster, five of their Kafka topics, ksqlDB and Redis still run, unused: ksqlDB's
  two history queries read a topic nothing writes, and Redis holds no keys. They stay until after
  the course ([docs/decisions.md](docs/decisions.md), items 2 and 5, #86). The alert
  query is in the repo only and does not run on school, which is why `make k8s-check` reports
  one FAIL there ([docs/runbook.md](docs/runbook.md)).
- **Dashboard details seen on 3 Dec** (#26), fixed in `pf/dashboard:a5096d6` (#62) and deployed
  on school on 12 Dec (#69): times in port are whole minutes, the stays table shows the Quality
  column, and the chart's bars span the four months.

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
| [docs/architecture.md](docs/architecture.md) | the original design, from before the scope became this analysis; parts of it are out of date |
| [infra/k8s/README.md](infra/k8s/README.md) | the Kubernetes setup on school |
| [infra/k8s/spark/README.md](infra/k8s/spark/README.md) | Spark on school, the one-off Jobs, the local rehearsal |
| [docs/setup.md](docs/setup.md) | installing the tools, per system |

## How the repo is organized

```
config/            ports.yaml (everything port-specific), thresholds.yaml
schemas/avro/      one .avsc per Kafka topic: the contract between all components
services/
  ais-producer/    aisstream WebSocket to Kafka (Python, uv)
  api/             FastAPI: the visits, movements, stays, forecast and live endpoints (Python, uv)
  dashboard/       React + TypeScript + Vite, MapLibre map, Recharts, served by nginx
spark/
  jobs/            the batch jobs: clean_dma, esbjerg_visits, load_cassandra, build_eta_dataset,
                   score_eta (the live ETA), checks
  streaming/       kafka_to_lake.py, the recorders (the other modules are first-design stubs, unused)
  training/        the ETA model with MLlib: train_eta, evaluate_eta (select, test, monthly);
                   train_congestion (the congestion forecast, not deployed)
  common/          shared code: Avro decoding, DMA cleaning rules, visit rules, ETA features,
                   lake paths (clean.py, features.py, port_events.py are first-design stubs, unused)
  tests/           pytest with a local SparkSession
  batch/           first-design stubs, unused
connect/           one JSON per Kafka Connect connector, and the Connect image
ksql/              the split of raw DMA rows into the history topics
cassandra/         schema.cql: the two visits tables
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
