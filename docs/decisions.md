# Decisions

## 1. Versions chosen (looked up 2026-10-27)

Rule from the team: use the latest stable release of each component, not whatever happens to be
installed. Everything is pinned in [`versions.env`](../versions.env) (and the lock files of the
Python and Node projects). **None of this is matched to the course cluster.** When the cluster
versions are known, change `versions.env` and the pins that repeat it (`spark/pyproject.toml`
pins `pyspark`, `infra/k8s` repeats image tags); `spark/tests/test_versions.py` fails if
the pyspark pin and `versions.env` drift apart.

| Component | Version | Why this one |
|-----------|---------|--------------|
| Confluent Platform | 8.4.0 | Newest release that ships Kafka 4.x (KRaft only). The docs list releases up to 8.3 (Kafka 4.3); 8.4.0 images appeared on Docker Hub on 2026-10-26 and the 8.4.x branches exist in the source repositories. 8.4 is taken to ship Kafka 4.4 (CP 8.N has shipped Kafka 4.N so far, and Kafka 4.4.0 is the newest Apache release); confirm with `make up-core`. It is one day old, so if it misbehaves, set `CP_VERSION=8.3.2` |
| Spark | 4.2.0 | Latest on PyPI, Maven Central, Docker Hub and apache.org. There is no 4.2.x patch release yet. Scala 2.13, image `4.2.0-scala2.13-java21-python3-ubuntu` |
| Java | 21 (Temurin) | Per the team. Spark 4.2 also runs on 17, and the tests accept 17+, but install 21 (steps per OS in `docs/setup.md`) |
| Python | 3.12 | The team asked for 3.12+. Pinned to 3.12, not the newest (3.14), because PySpark requires the driver and the executors to run the same minor version and the Ubuntu-based Spark image ships 3.12 |
| Node | 24 (LTS "Krypton", 24.22.1) | Newest LTS. Node 26 is still "Current" on 2026-10-27, so it is not used; the local Node 26 builds the dashboard fine |
| Hadoop (HDFS) | 3.5.0 | The `stable` link on downloads.apache.org points to it. The official image is amd64 only, so it runs emulated on Apple Silicon |
| Cassandra | 5.0.9 | Latest GA. The Docker tag `latest` is 6.0 **alpha**, so the version is pinned explicitly |
| Redis | 8.8.4 | Latest. Redis 8 includes the JSON type used for latest state |
| Redpanda Console | v3.13.1 | Latest |
| Kafka lag exporter | danielqsj/kafka_exporter v1.11.0 | Latest. See decision 7 |
| Prometheus / Grafana | v3.15.1 / 13.2.5 | Latest |
| uv / ruff | 0.13.6 / 0.17.3 | Latest on PyPI (the local uv is older, 0.11.7; it works) |
| Connect plugins | see `docs/connectors.md` | Chosen by license, Kafka 4 compatibility and release recency |
| Dashboard | React 19.3.1, Vite 8.3.5, TypeScript 7.0.2, MapLibre GL JS 6.16.0, Recharts 3.10.1 | Latest from npm (`package-lock.json`) |
| Python libraries | locked by `uv.lock` | FastAPI 0.162, websockets 17, confluent-kafka 2.16, redis-py 8.1 and so on |

## 2. Choices made for the team

1. **Avro in Spark without schema evolution.** Confluent writes 5 bytes (magic byte and schema
   id) before every Avro payload, and Spark's `from_avro` does not understand them. The code
   strips the header and decodes with the schema in `schemas/avro/<topic>.avsc` (`spark/common/avro_io.py`),
   and writes the same way with the id looked up at start-up. **This ignores schema evolution:**
   the id in a message is never read, so if a producer starts writing a new schema version, the
   Spark jobs keep decoding with the old file until it is updated and the job restarted. That is
   acceptable while we own every producer. Alternatives: the ABRiS library, or reading the id and
   fetching that schema from the registry.
2. **DMA replay needs one more topic.** A DMA row can hold a position, static data or both, and a
   connector writes to one topic. FilePulse writes every row to `ais.history.raw` and
   `ksql/history_split.sql` splits it into `ais.history.position` and `ais.history.static`.
3. **Weather payloads stay raw JSON.** An HTTP source cannot unpack Open-Meteo's columnar hourly
   arrays into one record per hour, so `weather.*` carry `port`, `product`, `fetched_at` and the
   raw `payload`; Spark parses it (`common/features.py`, TODO(F6)).
4. **Batch results go from Spark to Cassandra directly, with the Python driver** (changed in #21).
   `spark-cassandra-connector` is not used: it has no release for Spark 4, and our image runs
   4.2.0. `spark/jobs/load_cassandra.py` collects the curated visits on the driver (a few
   thousand rows) and writes them with `cassandra-driver` as a full reload. The earlier route,
   Spark to Kafka to the Cassandra sink, was dropped with the prediction design: the DataStax sink
   never wrote a row on Kafka 4 (`docs/connectors.md`), and going through Kafka added two hops
   for data that is computed once a day in batch.
5. **Latest state in Redis is one JSON document per key**, written by the Redis sink, and live
   push uses Redis keyspace events because that sink cannot PUBLISH (`docs/connectors.md`).
   Redis 8 includes the JSON type, so no module is needed.
6. **Keys are plain strings** (MMSI or port id), values are Avro. No key schemas.
7. **Consumer lag: `kafka_exporter`, not KMinion.** Both are maintained and support Kafka 4
   (kafka_exporter reads KIP-848 consumer groups since v1.11.0). kafka_exporter has the simpler
   setup and a well-known Grafana metric set. Caveat: Spark Structured Streaming keeps offsets in
   its checkpoint and does not commit them to Kafka, so the exporter shows lag for the Connect
   sinks and ksqlDB but **not** for the Spark live job. Spark's own metrics (`/metrics/prometheus`
   on the driver, scraped as `spark-live`) must cover that; the Grafana dashboard says so.
8. **Map: MapLibre GL JS with OpenFreeMap** (`https://tiles.openfreemap.org/styles/liberty`).
   No API key and no sign-up. Data is from OpenStreetMap; the attribution the map shows must stay.
   The service documents limits only for offline tile downloads, so interactive use is fine for
   a demo; self-host tiles if this ever carries real traffic.
9. **Compose layout.** `infra/docker-compose.yml` only `include`s `infra/compose.services.yml`
   with `versions.env`. That keeps versions in one file and lets a bare
   `docker compose -f infra/docker-compose.yml config` work. Secrets reach only the containers
   that need them (`env_file` of the optional `.env`), and endpoints are set explicitly per
   service so host-side values in `.env` cannot leak into containers.
10. **Kubernetes: plain manifests, no operators and no Bitnami charts.** The course cluster is
    shared by every group, so we install nothing cluster-wide (no CRDs, no operators) and stay in
    our namespace `bd-gr-05`, as a Kustomize base plus a school overlay. Services are reached by
    short name inside the namespace (`kafka:9092`, `schema-registry:8081`, `hdfs-namenode:8020`).
    These differ from compose (`kafka:29092`, `namenode`), so app configs need per-environment
    values. For now only the base services run there, with no topics, schemas or persistent
    storage. See `infra/k8s/README.md`.
11. **FilePulse instead of spooldir** for the DMA CSV source, because spooldir has had no release
    since 2024-12 (see `docs/connectors.md`).
12. **`day` columns are text** (`yyyy-MM-dd`, UTC) so no component has to convert a date type.
13. **Redpanda Console, Prometheus and Grafana run without a healthcheck or with a simple one**;
    the Console image has no shell to run one with.
14. **The dashboard container serves static files with nginx** (`nginx:stable-alpine`, a base
    image only). Vite's own server is for development.
15. **Region and port: Denmark, Esbjerg only (`dkebj`).** Chosen by the team. This also settles
    the Danish-or-Norwegian question: DMA history and DMI wind observations both cover Denmark.
    The code is not tied to one port, so adding another is an entry in `config/ports.yaml` (and its
    DMI station id); the tests use invented ports to keep that case covered. Esbjerg's polygons and
    DMI station `06080` are still placeholders to replace with real values.
9. **The visits job reads every day of data on each run** (`spark/jobs/esbjerg_visits.py`, #20).
   A stay must be one visit even when it spans months, so the job needs to know, at the start of
   each month, whether a ship is still inside from before. Reading each month with a margin of a
   few days counted a stay twice when the ship was silent across the margin (53 visits on
   August to November 2026). Two ways out: **read every day on each run**, or **carry open
   visits forward**, where each month starts from the previous month's open visits and their
   last message. Carrying forward is the one that scales: a run reads one month, whatever the
   history. We read every day because the lake holds 829 MB of Esbjerg rows for 119 days, which
   one run reads in minutes, and because it keeps the job stateless: no stored state between
   runs, no order in which months must be run, and a rerun of one month gives the same rows as
   long as the lake is the same. The cost is that every month's rows depend on the whole lake,
   so all months are rerun after a load. Switch to carrying forward when a full read stops
   being comfortable on the school cluster (years of data, or more ports).

## 3. Open decisions

### Kappa replay via Connect versus loading DMA files straight into HDFS

- *Via Connect (what is scaffolded):* DMA files go through FilePulse into Kafka as `ais.history.*`
  topics, and the HDFS sink lands them in the lake. One path for live and historical data; Spark
  can replay history through the same code. Cost: DMA days are large (a CSV of 1 to 3 GB), a
  single connector task reads a file in order, and the history split adds a ksqlDB step.
- *Straight into HDFS:* `scripts/load_dma.py` streams each day into `/lake/landing/dma`, then
  `spark/jobs/clean_dma.py` cleans the Esbjerg rows into `standardized` (#10). Faster and simpler for bulk history; it gives up
  replaying history through Kafka.
- Both can coexist. Decide based on how much history training needs and whether replaying through
  Kafka is a course goal. The scaffold supports either.

### Which Kafka Connect connectors stay (proposal for #15)

Proposed by Zubeyr (Connect owner) on 26 Nov, for the group to decide in #15. Status is from
the run on 26 Nov ([connectors.md](connectors.md#second-run-26-november-2026)).

| Connector | Status | Proposal | Why |
|---|---|---|---|
| `dma-csv-source` (FilePulse) | works | **keep**, but don't use it for bulk history | It's the only way to replay history through Kafka and the ksqlDB split. A DMA day is about 3 GB and one task reads it row by row, so for #10 loading filtered files straight into HDFS is faster. Keep it for small replays and the demo. |
| `open-meteo-*`, `dmi-wind-*` | work | **keep if weather stays in scope**, otherwise park | They're the weather side of the project (teacher's feedback: weather on stormy days). The MVP in #16 is the port analysis without weather, so if weather is dropped, remove them in one go with `weather.*`. If kept, something must write `weather.*` to the lake: the Spark recorders only cover `ais.position` and `ais.static` today. |
| `hdfs-parquet-sink` | fails (Java 25) | **cut** | The Spark recorders already write `ais.position` and `ais.static` to `/lake/raw` and run on the school cluster. Fixing the sink needs an older Connect base image on Java 21 just for a second copy of the same data. If weather stays, add `weather.*` to a recorder instead. |
| `cassandra-sink` | RUNNING, writes nothing | **cut** | It only reads `ship.prediction`, `port.outlook`, `analytics.weather_delay` and `eval.metrics`, which #15 removes. #12 fills Cassandra from `/lake/curated` with a Spark load job, not through Connect. |
| `redis-sink` | works | **cut with the prediction topics** | It reads `ship.prediction` and `port.outlook` only. If the API later needs live state in Redis, point it at a new topic then. |
| `webhook-sink` and `ksql/alerts.sql` | ksql works, sink not run | **park with `port.outlook`** | Both exist only to alert on the port outlook. |

If the group agrees, the result is two or three connectors (FilePulse, plus the weather sources
if weather stays), a smaller Connect image, and `make local-up` ending green. ksqlDB stays
either way, for the DMA history split.

### Spark on YARN versus Kubernetes

- The stack already has HDFS, which points at YARN on a Hadoop cluster. The course also offers
  a Kubernetes cluster, which is what `infra/k8s` targets.
- On YARN the CronJobs are replaced by a scheduler on the cluster, `--master yarn`, and Spark
  has to match the cluster's Hadoop version; Spark 4.2 needs Java 17 or 21 on every node.
- On Kubernetes the only requirement is a registry for the images in `spark/Dockerfile`.
- Needed from the course staff: the cluster's Hadoop, Spark, Kafka and Java versions.

## 4. Known stubs

Every stub carries a `TODO(Fx)` comment: `grep -rn "TODO(F" .` lists them. In short: cleaning
(F4), port events (F5), features (F6), training (F7), the real predictor and model loading (F8),
stateful outlook with waiting ships (F9), the API's Redis and Cassandra reads and the live push
(F10), the weather-delay analytics (F5 in the original spec, which also labels port events F5)
and the evaluation job (F12), and generating alert thresholds from `thresholds.yaml` (F13).
