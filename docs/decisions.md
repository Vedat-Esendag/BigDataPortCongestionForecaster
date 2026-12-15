# Decisions

## 1. Versions chosen (looked up 2026-10-27)

Rule from the team: use the latest stable release of each component, not whatever happens to be
installed. Everything is pinned in [`versions.env`](../versions.env) (and the lock files of the
Python and Node projects). The course cluster brings no versions of its own: everything runs in
our images or pinned upstream images on Kubernetes (item 18). To change a version, change
`versions.env` and the pins that repeat it (`spark/pyproject.toml` pins `pyspark`, `infra/k8s`
repeats image tags); `spark/tests/test_versions.py` fails if the pyspark pin and `versions.env`
drift apart.

| Component | Version | Why this one |
|-----------|---------|--------------|
| Confluent Platform | 8.4.0 | Newest release that ships Kafka 4.x (KRaft only). The docs list releases up to 8.3 (Kafka 4.3); 8.4.0 images appeared on Docker Hub on 2026-10-26 and the 8.4.x branches exist in the source repositories. 8.4 is taken to ship Kafka 4.4 (CP 8.N has shipped Kafka 4.N so far, and Kafka 4.4.0 is the newest Apache release); confirm with `make up-core`. It was one day old on 2026-10-27, so if it misbehaves, set `CP_VERSION=8.3.2` |
| Spark | 4.2.0 | Latest on PyPI, Maven Central, Docker Hub and apache.org. There is no 4.2.x patch release yet. Scala 2.13, image `4.2.0-scala2.13-java21-python3-ubuntu` |
| Java | 21 (Temurin) | Per the team. Spark 4.2 also runs on 17, and the tests accept 17+, but install 21 (steps per OS in `docs/setup.md`) |
| Python | 3.12, and 3.10 in the Spark image | The team asked for 3.12+, so the producer, the API and the tests use 3.12 (not the newest, 3.14). The Spark image (`apache/spark:4.2.0-scala2.13-java21-python3-ubuntu`) ships Python 3.10.12, and every Spark job runs inside it, driver and executors alike, so everything under `spark/` must run on 3.10 (item 17) |
| Node | 24 (LTS "Krypton", 24.22.1) | Newest LTS. Node 26 is still "Current" on 2026-10-27, so it is not used; the local Node 26 builds the dashboard fine |
| Hadoop (HDFS) | 3.5.0 | The `stable` link on downloads.apache.org points to it. The official image is amd64 only, so it runs emulated on Apple Silicon |
| Cassandra | 5.0.9 | Latest GA. The Docker tag `latest` is 6.0 **alpha**, so the version is pinned explicitly |
| Redis | 8.8.4 | Latest. Still deployed, but nothing uses it since the API reads only Cassandra (item 5) |
| Redpanda Console | v3.13.1 | Latest |
| Kafka lag exporter | danielqsj/kafka_exporter v1.11.0 | Latest. See decision 7 |
| Prometheus / Grafana | v3.15.1 / 13.2.5 | Latest |
| uv / ruff | 0.13.6 / 0.17.3 | Latest on PyPI (the local uv is older, 0.11.7; it works) |
| Connect plugins | see `docs/connectors.md` | Chosen by license, Kafka 4 compatibility and release recency |
| Dashboard | React 19.3.1, Vite 8.3.5, TypeScript 7.0.2, MapLibre GL JS 6.16.0, Recharts 3.10.1 | Latest from npm (`package-lock.json`) |
| Python libraries | locked by `uv.lock` | FastAPI 0.162 and cassandra-driver 3.30.1 (API), websockets 17 and confluent-kafka 2.16 (producer), and so on |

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
   The analysis doesn't use this route: its DMA history goes straight into HDFS (item 24). On
   school ksqlDB runs the split's two queries (`CSAS_HISTORY_POSITION_1`,
   `CSAS_HISTORY_STATIC_3`, RUNNING), but no connector feeds `ais.history.raw`: it had 0 messages
   in the read-only audit of 10 Dec 2026 (`SHOW QUERIES`, end offsets), so they write nothing.
   ksqlDB had a 590 MiB memory working set on 12 Dec 16:15 UTC (the node's kubelet stats summary)
   and asks for 300m CPU and 1 GiB. It stays deployed and unused (#86, item 5).
3. **Weather payloads stay raw JSON.** An HTTP source cannot unpack Open-Meteo's columnar hourly
   arrays into one record per hour, so `weather.*` carry `port`, `product`, `fetched_at` and the
   raw `payload`. The recorders archive them unchanged in `/lake/raw/weather_forecast` and
   `/lake/raw/weather_observation` (#42); nothing parses the payload yet.
4. **Batch results go from Spark to Cassandra directly, with the Python driver** (changed in #21).
   `spark-cassandra-connector` is not used: it has no release for Spark 4, and our image runs
   4.2.0. `spark/jobs/load_cassandra.py` collects the curated visits on the driver (a few
   thousand rows) and writes them with `cassandra-driver` as a full reload. The earlier route,
   Spark to Kafka to the Cassandra sink, was dropped with the prediction design, and
   `connect/cassandra-sink.json` with it (#47): the DataStax sink never wrote a row on Kafka 4
   (`docs/connectors.md`), and going through Kafka added two hops for data that is computed in
   batch. So no Cassandra sink connector runs anywhere.
5. **No Redis in the read path** (#46). The API reads only the visits store that `VISITS_SOURCE`
   picks: the Cassandra visits tables (`cassandra`, as on Kubernetes) or the sample file shipped in
   the package (`fixture`, the default, for tests and compose). It keeps no state of its own, so
   it runs as 2 replicas behind the `api` Service. The Redis client and the `redis` dependency
   left the API in #46, and with them the earlier choice of latest state in Redis, written by the
   Redis sink. Redis itself still runs: it is in `infra/k8s/base` and in compose, so the school
   overlay deploys it, and the `redis` Deployment was Running on 3 Dec 2026. Nothing reads or
   writes it: `redis-cli dbsize` gave 0 keys on 10 Dec. It had a 46 MiB memory working set on 12
   Dec 16:15 UTC and asks for 100m CPU, 256 MiB and a 1 GiB claim on the /data disk.
   **Decided 13 Dec 2026 (#86): Redis and ksqlDB (item 2) stay deployed and unused until after the
   course, and nothing new is built on them.** Both are left from the first design, which #15
   parked: Redis held the latest state for the prediction API, ksqlDB split the DMA replay and
   ran the outlook alerts. The analysis needs neither, and the live ETA (#78, #79) keeps its runs
   in Cassandra. Together they hold about 0.6 GiB of memory and almost no root disk (ksqlDB 36
   MiB, Redis none, same reading), while removing them means changing the school deployment and
   the checks that expect them (`infra/k8s/check.sh`, `scripts/k8s_health.py`,
   `make k8s-test-ksqldb`). Their cost is the noise: `make k8s-check` reports the ksqlDB alert
   query as FAIL on school ([runbook.md](runbook.md)). When they go, one PR removes `ksqldb` and
   `redis` from `infra/k8s/base/kustomization.yaml` and those checks, and the two Deployments,
   Services and the `data-redis` claim are deleted on school by label; compose can keep them for
   the first-design demo.
   M1 (15 Dec 2026) removed Redis, ksqlDB, and the eight unused topics from the running system.
   The notes above stay as the record.
6. **Keys are plain strings** (MMSI or port id), values are Avro. No key schemas.
7. **Consumer lag: `kafka_exporter`, not KMinion.** Both are maintained and support Kafka 4
   (kafka_exporter reads KIP-848 consumer groups since v1.11.0). kafka_exporter has the simpler
   setup and a well-known Grafana metric set. Caveat: Spark Structured Streaming keeps offsets in
   its checkpoint and does not commit them to Kafka, so the exporter shows lag for Connect and
   ksqlDB but **not** for the four recorders. Prometheus, Grafana and the exporter run only in
   compose, not on school. On school, `make k8s-health` (#58) shows each recorder's lag as the
   messages Kafka holds beyond its last committed batch. The `spark-live` scrape in
   `infra/monitoring/prometheus.yml` and the Grafana panel `TODO(F8)` belong to the first design's
   live job, which no longer exists.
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
    values. On 3 Dec 2026 the school namespace runs the base services with persistent volumes
    (storage class `hostpath-custom`), the 12 topics of the topic Job, 12 subjects in Schema
    Registry, our producer, Kafka Connect, API and dashboard, and the four Spark recorders. See
    `infra/k8s/README.md` and [runbook.md](runbook.md).
11. **FilePulse instead of spooldir** for the DMA CSV source, because spooldir has had no release
    since 2024-12 (see `docs/connectors.md`).
12. **`day` columns are text** (`yyyy-MM-dd`, UTC) so no component has to convert a date type.
13. **Redpanda Console, Prometheus and Grafana run without a healthcheck or with a simple one**;
    the Console image has no shell to run one with.
14. **The dashboard container serves static files with nginx** (#51, #54). The image is
    `nginxinc/nginx-unprivileged:stable-alpine`: nginx runs as user 101 with a read-only root,
    listens on 8080 (ports below 1024 need root) and passes `/api/` on to the `api` Service. It
    runs 2 nginx workers (#54): the stock `worker_processes auto` starts one worker per CPU nginx
    sees, which is every CPU of the node (256 on school), not the pod's limit, and the first
    dashboard pod on school was OOMKilled at its 64Mi limit. CI checks that the image starts
    exactly 2 workers. Vite's own server is for development.
15. **Region and port: Denmark, Esbjerg only (`dkebj`).** Chosen by the team. This also settles
    the Danish-or-Norwegian question: DMA history and DMI wind observations both cover Denmark.
    The code is not tied to one port, so adding another is an entry in `config/ports.yaml` (and its
    DMI station id); the tests use invented ports to keep that case covered. DMI station `06080`
    is real: Esbjerg Lufthavn, 10.6 km from the port, checked in DMI's station list (#15). The
    zone polygons in `config/ports.yaml` are still rough placeholders (`placeholder: true`). The
    map draws them, but the visits job uses its own harbour zone, `PORT_ZONE` in
    `spark/common/esbjerg_r1.py`.
16. **The visits job reads every day of data on each run** (`spark/jobs/esbjerg_visits.py`, #20,
    #48). A stay must be one visit even when it spans months, so the job needs to know, at the start
    of each month, whether a ship is still inside from before. Reading each month with a margin of a
    few days counted a stay twice when the ship was silent across the margin (53 visits on August to
    November 2026). Two ways out: **read every day on each run**, or **carry open visits forward**,
    where each month starts from the previous month's open visits and their last message. Carrying
    forward is the one that scales: a run reads one month, whatever the history. We read every day
    because the lake holds 829 MB of Esbjerg rows for 119 days, which one run reads in minutes, and
    because it keeps the job stateless: no stored state between runs, no order in which months must
    be run, and a rerun of one month gives the same rows as long as the lake is the same. The cost
    is that every month's rows depend on the whole lake, so all months are rerun after a load.
    Switch to carrying forward when a full read stops being comfortable on the school cluster (years
    of data, or more ports).
17. **Spark code runs on Python 3.10** (#49). The Spark image ships Python 3.10.12, while the
    producer, the API and the tests run on 3.12, so a 3.11+ feature passes the tests and fails
    only inside the image: `from datetime import UTC` in `jobs/load_cassandra.py` did exactly
    that. So `spark/pyproject.toml` requires `>=3.10`, `ruff.toml` targets py310 for `spark/**`,
    and `spark/tests/test_python310.py` fails on 3.11+ names (`datetime.UTC`, `tomllib`,
    `typing.Self` and others). Before a Spark tag goes into
    `infra/k8s/spark/school/image/kustomization.yaml`, `make spark-image-check TAG=<sha>` pulls the
    pushed image anonymously and runs every job in `spark/jobs` with `--help` inside it.
18. **Spark runs on Kubernetes, not YARN** (#6, #17). This settles the question that was open here:
    everything runs on the course's Kubernetes cluster, in `bd-gr-05`, and nothing runs on YARN.
    Spark 4.2 talks to Kubernetes itself (`spark.master k8s://https://kubernetes.default.svc:443` in
    `infra/k8s/spark/school/spark-defaults.conf`). The four recorders are StatefulSets with one
    replica each: the driver runs in the pod (client mode) with one executor pod, Kubernetes
    restarts a driver that dies, and it resumes from its checkpoint in HDFS. The one-off jobs
    (`clean-dma`, `visits`, `load-cassandra`) are Jobs that run spark-submit in cluster mode. Not
    chosen: the Spark Operator, which needs cluster-wide CRDs that our token can't install
    (`docs/spark-milestones.md`, S3a).
19. **Our images are public on ghcr.io and tagged with the git commit** (#17). `make images-push`
    builds `spark-jobs`, `pf/ais-producer`, `pf/kafka-connect`, `pf/api` and `pf/dashboard` for
    linux/amd64 and pushes each as `ghcr.io/vedat-esendag/<image>:<short sha>`. It refuses a tree
    with uncommitted or untracked files, so a tag always names a pushed commit, and no manifest
    uses `latest`. The packages are public, so the school node pulls them without a pull secret.
    The tags are set in `infra/k8s/overlays/school/kustomization.yaml` and
    `infra/k8s/spark/school/image/kustomization.yaml`. An image is pushed again when its code
    changes, so the tags differ per image: on 3 Dec 2026 school runs `pf/api:87d8276`,
    `pf/dashboard:65a2f02`, `pf/kafka-connect:dede587`, `pf/ais-producer:issue14-fixes-8aef8a9`
    (#31; this tag also names the branch it was built from), and `spark-jobs:e02b0e0` for the
    recorders. Main maps `spark-jobs:1d621a9` (#50). The visits and load-cassandra runs of 3 Dec
    used it; the DMA load and clean ran on `e02b0e0` and `91da1bd`
    ([dma-august-to-november.md](dma-august-to-november.md)), and `lake-check` and `send-fixtures`
    on `dede587`.
20. **Spark temp and shuffle files go to the /data disk** (#28, for #22). The node's root disk is
    shared by every group and had 1.178 GiB free on 29 Nov
    ([school-deploy-2026-11-29.md](school-deploy-2026-11-29.md)), and a Spark job that writes
    scratch files there can push the node into disk pressure and get pods evicted. Every Spark pod gets a claim of storage
    class `hostpath-custom` (the node's /data disk) at `/spark-local`, and `SPARK_LOCAL_DIRS`,
    `java.io.tmpdir` and `TMPDIR` point there. The driver owns the claims. Spark's own clean-up
    deletes by label (`deletecollection`), which the `spark` Role doesn't have and our token can't
    grant, so `make k8s-dma-cleanup` deletes a finished driver with its executors and claims. No
    Spark pod has an ephemeral-storage limit: the scratch files would count against it.
21. **A Spark one-off job worked only if its driver exited 0** (#52). The Job runs spark-submit,
    which exits 0 even when the driver fails: on 3 Dec 2026 `load-cassandra`'s driver exited 1 and
    its Job said Complete. `make k8s-dma-clean`, `make k8s-visits` and `make k8s-load-cassandra`
    wait for the driver and fail unless it exited 0; `make k8s-spark-result JOB=<name>` checks a
    job later.
22. **No service links** (#52). Kubernetes gives every pod a `<SERVICE>_PORT=tcp://<ip>:<port>`
    variable for each Service in the namespace. For the `cassandra` Service that is
    `CASSANDRA_PORT`, which `load_cassandra.py` read as a port number and failed on. Every
    Deployment, StatefulSet and Job of the school overlay sets `enableServiceLinks: false`, and so
    does the `load-cassandra` Job. Its driver, which Spark creates, gets it from a pod template
    (`infra/k8s/spark/school/one-off/no-service-links.yaml`), and its `CASSANDRA_PORT` is also set
    to `9042` explicitly. The four recorders and the other one-off Jobs in `infra/k8s/spark/school`
    don't set it.
23. **Kafka creates no topic on first use** (#18). The broker has
    `auto.create.topics.enable=false`. Every topic comes from the `kafka-create-topics` Job
    (`scripts/create_topics.sh` in compose), which also keeps `_schemas` compacted: a Schema
    Registry left running through a Kafka reset had made the broker create `_schemas` with the
    default delete policy, which would have dropped the schemas after 7 days. Checked on school on
    3 Dec 2026: `auto.create.topics.enable=false` and `_schemas` with `cleanup.policy=compact`.
24. **DMA history goes straight into HDFS** (#29, for #10). This settles "Kappa replay via Connect
    versus loading DMA files straight into HDFS", which was open here. `scripts/load_dma.py` (Job
    `load-dma`) streams each DMA day into `/lake/landing/dma`, and `spark/jobs/clean_dma.py` keeps
    the Esbjerg rows in `/lake/standardized` and puts rejects in `/lake/quarantine`. A DMA day is
    about 3.4 GB of CSV on average (406.8 GB for 119 days), which one FilePulse task would read
    row by row. The 119
    days of August to November 2026 went in this way
    ([dma-august-to-november.md](dma-august-to-november.md)). The FilePulse route (item 2) is still
    in the repo; on school its two ksqlDB queries run, but no connector feeds them.

    **The old Aug-Nov days in `source=dma_history`: kept, never read** (decided 13 Dec 2026, #96).
    The history box has two sources in `/lake/standardized/ais_positions/`: `dma_history_main`
    for 1 Aug to 27 Nov 2026, rebuilt from the landing CSVs (#77), and `dma_history` for 1 Dec
    2025 to 31 Jul 2026, downloaded a day at a time (#84). `dma_history` also holds an earlier
    extract of 1 Aug to 27 Nov, written on 7-9 Dec by PR #65's Jobs. Those days stay where they
    are, untouched, and nothing reads them: `build_eta_dataset.py` takes each day from the one
    source whose `--source-range` covers it, and the `eta-data` Job gives Aug-Nov to
    `dma_history_main` (positions) and `dma` (visits) (#103). They are kept rather than deleted or
    moved because they are what PR #65's models in `/models/eta` and `/models/history` were trained
    on, because `scripts/dma_history.py` skips a day that has a load log, so a rerun over those
    days downloads nothing again, and because on school existing HDFS paths stay untouched. They
    sit on HDFS's `/data` disk, not the node's root disk. Recording which source and day range each
    part of a training table came from is left to PR #106 (open).
25. **On school, Kafka Connect runs only the three weather sources** (#42). `open-meteo-wind-dkebj`
    and `open-meteo-marine-dkebj` write `weather.forecast`, `dmi-wind-dkebj-06080` writes
    `weather.observation` (deployed with `make k8s-weather-connectors`), and two more recorders
    archive both topics in `/lake/raw`. This settles the connector proposal for #15 that was here
    (Zubeyr, 26 Nov): the Cassandra sink is gone (item 4); the HDFS, Redis and webhook sinks and the
    FilePulse source are still in `connect/`, and `make local-up` deploys them locally, but none of
    them runs on school. #15 was closed on 1 Dec 2026 without removing them: what is left of the
    first design (code, topics, connector configs, Redis) stays in the repo, unused, until after
    9 Dec.
26. **High availability on one node: fast recovery, not redundancy** (#24). School gives us one
    shared node, and every store keeps one copy: HDFS `dfs.replication` 1, every Kafka topic
    replication factor 1, the Cassandra keyspace replication factor 1. Three copies on the same
    node and disk would be lost with it, so they buy nothing against losing the node, and they
    would triple the datanode CPU, memory and disk we take from the other groups. What we rely on
    instead: Kubernetes replaces a pod that is stopped, a StatefulSet's new pod gets the same
    claim, and the recorders resume from their checkpoints. The restart tests of 29 Nov and 5 Dec
    show each tested part (Kafka, the recorders, the API, Schema Registry, Cassandra) coming back
    without data loss after a graceful stop, with the measured times, in
    [failure-tests.md](failure-tests.md); the HDFS namenode was not tested, on purpose, and
    neither a hard crash nor a node failure. Production would need 3 nodes, NameNode HA, Kafka
    replication factor 3 with `min.insync.replicas=2`, Cassandra replication factor 3 and API
    replicas over the nodes; Cassandra at replication factor 1 is acceptable here because its
    tables are derived and `make k8s-load-cassandra` rebuilds them from `/lake/curated/visits`.

    **What school offers, checked for #87** (read-only `kubectl` with our namespace's token):
    - **Nodes:** one, `leftover`. `kubectl get nodes` listed only it on 16 Nov, 23 Nov (256 CPUs,
      1500 pods allocatable) and 10 Dec 2026 at 21:49 UTC (Ready, Kubernetes v1.35.6).
    - **Storage classes:** `hostpath-custom` (the default) and `microk8s-hostpath`, both
      `microk8s.io/hostpath` with `WaitForFirstConsumer` (29 Nov). `hostpath-custom` writes under
      `/data/k8s-storage` on that node (27 Nov). Every claim of ours uses it (12 Dec).
    - **Spreading pods:** not possible. With one node, a second or third DataNode, or
      `dfs.replication` 2 or 3, puts every copy on the same machine and the same `/data` disk.
    - **Quota:** none. `kubectl get resourcequota,limitrange` found nothing in `bd-gr-05` on 26 Nov
      and 29 Nov, and `kubectl describe resourcequota` nothing on 11 Dec.
    - **Room:** HDFS held 417.42 GB with 4.58 TB remaining on 12 Dec (`hdfs dfsadmin -report`), so
      the disk could hold more copies; they would still go with the node or the disk.

    **Decided 13 Dec 2026 (#87): keep one NameNode, one DataNode and replication 1 on school.**
    More copies on one node would cost disk and memory on a shared machine and protect against
    nothing that takes the node or its disk. What replication buys, a file that stays readable
    when one of three datanodes goes, is shown by the local three-copy demo
    (`infra/k8s/components/hdfs-replicated`, #60, [failure-tests.md](failure-tests.md)), whose
    three datanodes ran on OrbStack's one node. What one node costs on school, besides losing
    everything with it, is the cold start: after a node restart every pod starts at once, HDFS is
    in safe mode for a short while, and the recorders that start first fail and restart (#71).

## 3. Open decisions

None on 3 Dec 2026. The three that were open here are decided: Spark on Kubernetes (item 18),
DMA history straight into HDFS (item 24) and the connectors (item 25).

## 4. Known stubs

Every stub carries a `TODO(Fx)` comment: `grep -rn "TODO(F" .` lists them. They belong to the
project's first design: cleaning of live data (F4), port events (F5), features (F6), training
(F7), the model and its loading (F8), the stateful port view (F9), the weather-delay analytics
(F5 in the original spec, which also labels port events F5), the evaluation job (F12) and
alert thresholds rendered from `thresholds.yaml` (F13), plus the FilePulse history mapping (F2).
#15 left them in the repo, unused. The analysis chain (`scripts/load_dma.py`,
`spark/jobs/clean_dma.py`, `esbjerg_visits.py`, `load_cassandra.py`, the API and the dashboard)
uses none of them.
