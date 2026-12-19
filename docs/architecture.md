# Architecture

This is the system as built on 19 Dec 2026, read from the code. Facts cite the file and line that
state them. The first design (mostly not built) is in [first-design.md](first-design.md).
One port, Esbjerg (`config/ports.yaml:22-23`). Live ship positions (AIS) flow through Kafka into
HDFS. Spark jobs turn them into rows in Cassandra. A FastAPI API (`services/api/src/api/main.py:52`)
and a React dashboard (`services/dashboard/package.json:21`) show them.

## Data flow

```mermaid
flowchart LR
  AIS["aisstream.io"] -- "JSON over WebSocket" --> PROD["AIS producer"]
  PROD -- "Avro on Kafka" --> KAFKA[("Kafka")]
  SR["Schema Registry"] -.-|"Avro schemas"| KAFKA
  WX["DMI and Open-Meteo"] -- "JSON over HTTP" --> CONNECT["Kafka Connect"]
  CONNECT -- "Avro on Kafka" --> KAFKA
  KAFKA -- "Avro on Kafka" --> REC["4 recorders"]
  REC -- "Parquet" --> RAW["/lake/raw"]
  DMA["DMA daily zips"] -- "CSV" --> LAND["/lake/landing/dma"]
  LAND -- "CSV" --> REFRESH["refresh-visits"]
  REFRESH -- "Parquet" --> ZONES["/lake/standardized, quarantine, curated"]
  REFRESH -- "CQL rows" --> CASS[("Cassandra")]
  RAW -- "Parquet" --> SCORE["score-eta"]
  MODELS["/models"] -- "MLlib model: JSON and Parquet" --> SCORE
  SCORE -- "CQL rows" --> CASS
  RAW -- "Parquet" --> PROF["vessel-profiles"]
  ZONES -- "Parquet" --> PROF
  PROF -- "CQL rows" --> CASS
  ZONES -- "Parquet" --> STATS["dashboard-stats"]
  MODELS -- "JSON" --> STATS
  CASS -- "CQL rows" --> STATS
  STATS -- "CQL rows" --> CASS
  CASS -- "CQL rows" --> API["API, 2 replicas"]
  API -- "JSON over HTTP" --> DASH["Dashboard, nginx"]
```

The picture shows the data each job reads and writes. dashboard-stats also reads metadata for the
Data page's pipeline figures: Kafka offsets and the size of each lake zone (see below).

- The producer reads `wss://stream.aisstream.io/v0/stream` (`services/ais-producer/src/ais_producer/config.py:31`)
  and serializes with Avro through Schema Registry (`services/ais-producer/src/ais_producer/kafka_sink.py:31-41`).
- Kafka Connect pulls the weather over HTTP, for example DMI wind (`connect/http-source-dmi.json:8`),
  and writes Avro (`connect/http-source-dmi.json:35`).
- A recorder is one Spark streaming query per topic. It writes Parquet partitioned by day
  (`spark/streaming/kafka_to_lake.py:109,111`) and keeps its checkpoint in HDFS (`spark/streaming/kafka_to_lake.py:70-72`).
- DMA's daily zips are unzipped on the way and land as CSV in `/lake/landing/dma` (`scripts/load_dma.py:2-7`).
  `clean_dma.py` writes Parquet to standardized and the rejected rows to quarantine (`spark/jobs/clean_dma.py:4-5`).
- refresh-visits writes the visit rows to Cassandra (`spark/jobs/refresh_visits.py:90`).
- score-eta reads the live positions in `/lake/raw` and one model folder in `/models`
  (`spark/jobs/score_eta.py:3-5`, `infra/k8s/spark/school/scheduled/cronjob-score-eta.yaml:75-76`).
- vessel-profiles reads the cleaned DMA rows and the live static topic (`spark/jobs/build_vessel_profiles.py:3-6`).
  dashboard-stats reads the model's evaluation, the crew-ETA table in the curated zone, the ETA tables and
  `vessel_profiles` in Cassandra, Kafka offsets and the HDFS sizes (`spark/jobs/build_dashboard_stats.py:5-14`).
- The dashboard's nginx forwards `/api/` to the API (`services/dashboard/nginx.conf:19-20`).

## Kafka topics

Four topics (`scripts/create_topics.sh:20-23`). The producer writes the two AIS topics
(`services/ais-producer/src/ais_producer/config.py:34-35`). Connect writes Open-Meteo to `weather.forecast`
(`connect/http-source-open-meteo-wind.json:6`, `connect/http-source-open-meteo-marine.json:6`) and DMI to
`weather.observation` (`connect/http-source-dmi.json:6`).

| Topic | Partitions | Carries |
|---|---|---|
| `ais.position` | 3 | AIS position reports |
| `ais.static` | 3 | AIS static data (name, type, size) |
| `weather.forecast` | 1 | Open-Meteo forecasts |
| `weather.observation` | 1 | DMI observations |

## Cassandra tables

Seven tables in keyspace `portcongestion` (`cassandra/schema.cql:7-170`).

| Table | Question it answers | Primary key |
|---|---|---|
| `visits_by_port_month` (`cassandra/schema.cql:19`) | Which ships visited the port in a time range? | `((port, month), arrival, mmsi)` (`cassandra/schema.cql:36`) |
| `stays_by_vessel` (`cassandra/schema.cql:40`) | What are the stays of one vessel, newest first? | `((mmsi), arrival, port)` (`cassandra/schema.cql:57`) |
| `eta_runs_by_port` (`cassandra/schema.cql:73`) | When did the scorer run and which model did it use? | `((port), scored_at)` (`cassandra/schema.cql:86`) |
| `eta_ships_by_run` (`cassandra/schema.cql:91`) | Which ships did one run score and what ETA did each get? | `((port, scored_at), mmsi)` (`cassandra/schema.cql:113`) |
| `live_positions_by_run` (`cassandra/schema.cql:119`) | Where were the ships near port at one run, for the map? | `((port, scored_at), mmsi)` (`cassandra/schema.cql:131`) |
| `vessel_profiles` (`cassandra/schema.cql:140`) | What do we know about one vessel or all vessels of the port? | `((port), mmsi)` (`cassandra/schema.cql:160`) |
| `dashboard_stats` (`cassandra/schema.cql:165`) | What are the figures of the Data page? | `((name))` (`cassandra/schema.cql:169`) |

## Schedules

| What | When | Source |
|---|---|---|
| 4 recorders | Always running; a micro-batch every minute (the code's default trigger, which no recorder manifest changes) | `spark/streaming/kafka_to_lake.py:82-85`, `infra/k8s/spark/school/recorder-ais-position.yaml:31-39` |
| score-eta | Every 15 minutes | `infra/k8s/spark/school/scheduled/cronjob-score-eta.yaml:30` |
| refresh-visits | Every 6 hours, at minute 10 | `infra/k8s/spark/school/maintenance/cronjob-refresh-visits.yaml:9` |
| vessel-profiles | 00:40 UTC daily | `infra/k8s/spark/school/dashboard/cronjob-vessel-profiles.yaml:15` |
| dashboard-stats | 01:20 UTC daily | `infra/k8s/spark/school/dashboard/cronjob-dashboard-stats.yaml:14` |

vessel-profiles and dashboard-stats are on school since the M2 deploy of 19 Dec 2026 (the M2 part
of [runbook.md](runbook.md)). Their first nightly runs had not happened when this was written.

## What this is not

The cluster is one node, and there is one copy of everything.

- Cassandra keeps one replica (`cassandra/schema.cql:7-8`) on one pod (`infra/k8s/base/cassandra/statefulset.yaml:16`).
- HDFS keeps one copy of each block (`infra/k8s/base/hdfs/configmap.yaml:23`) on one datanode (`infra/k8s/base/hdfs/datanode-statefulset.yaml:13`).
- Kafka has one broker (`infra/k8s/base/kafka/statefulset.yaml:12`) and its internal topics keep one copy
  (`infra/k8s/base/kafka/statefulset.yaml:57-60`).
- The API runs 2 replicas (`infra/k8s/apps/api/deployment.yaml:10`). They keep no state, but both read
  the one Cassandra: if it is down, both answer 503 (`services/api/src/api/main.py:60-67`).
- Each recorder is a StatefulSet with one replica, so two drivers never write the same checkpoint
  (`infra/k8s/spark/school/recorder-ais-position.yaml:39`, `infra/k8s/spark/school/recorder-ais-static.yaml:39`,
  `infra/k8s/spark/school/recorder-weather-forecast.yaml:32`, `infra/k8s/spark/school/recorder-weather-observation.yaml:32`).
- Recovery is a restart plus checkpoints, not redundancy. A restarted recorder continues from its checkpoint in
  HDFS (`spark/streaming/kafka_to_lake.py:13-14`). The visit tables are derived from the lake, so they can be rebuilt
  (`cassandra/schema.cql:4-5`). With one copy of each block, a lost HDFS disk loses the recorded data.
