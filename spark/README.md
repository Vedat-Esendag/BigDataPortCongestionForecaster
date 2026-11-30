# Spark jobs

| Folder | What |
|---|---|
| `common/` | shared code: Avro on Kafka (`avro_io.py`), config and lake paths, cleaning, features |
| `streaming/` | streaming jobs: `live_job.py` (predictions), `kafka_to_lake.py` (raw copy to HDFS) |
| `batch/`, `training/` | batch analytics, evaluation, model training |
| `jobs/` | small check jobs (`smoke_count.py`, `lake_counts.py`) |
| `tests/` | `make test` runs these; fixtures in `tests/fixtures/` |

The image (`spark/Dockerfile`) has the Kafka and Avro connectors baked in, so no job needs
`--packages` or internet access at run time.

## Record live AIS in the data lake (kafka_to_lake)

`streaming/kafka_to_lake.py` copies one Kafka topic, unfiltered, into the raw zone of the lake as
Parquet: `/lake/raw/<topic with dots as underscores>/day=yyyy-MM-dd/` (UTC day of `event_time`).
Each row keeps its Kafka partition, offset and timestamp. The checkpoint is
`/checkpoints/kafka_to_lake/<topic>`, so a restart continues where it stopped without writing
anything twice. Run one job per topic.

All commands from the repo root, local docker-compose stack only.

1. Start only what the job needs (HDFS runs emulated on Apple Silicon and takes a minute or two):

   ```bash
   docker compose -f infra/docker-compose.yml --profile core --profile storage --profile apps up -d --build kafka schema-registry namenode datanode hdfs-init spark
   ```

2. Create the topics and register the schemas:

   ```bash
   scripts/create_topics.sh
   ```

   ```bash
   make schemas
   ```

3. Start the job, one terminal per topic (it runs until you stop it with Ctrl+C):

   ```bash
   make spark-lake TOPIC=ais.position
   ```

   ```bash
   make spark-lake TOPIC=ais.static
   ```

   Options go in `LAKE_ARGS`, for example `make spark-lake LAKE_ARGS="--trigger available-now"`:
   `--trigger "30 seconds"` (default `1 minute`) or `--trigger available-now` to process what is
   there and stop; `--checkpoint <hdfs uri>`; `--time-column` for a topic whose timestamp field
   is not `event_time`. The make target also sets `spark.hadoop.dfs.replication=1`, because the
   compose HDFS has a single datanode.

4. Send test data: the 20 rows of `tests/fixtures/ais_sample.csv` to `ais.position` and the 6
   rows of `tests/fixtures/ais_static_sample.csv` to `ais.static`:

   ```bash
   uv run --no-project --with 'confluent-kafka[avro,schemaregistry]' python scripts/send_ais_fixtures.py
   ```

5. After the next trigger, look at the files:

   ```bash
   docker compose -f infra/docker-compose.yml --profile storage exec namenode hdfs dfs -ls -R /lake/raw
   ```

   Read them with Spark from a `pyspark` shell in the spark container
   (`docker compose -f infra/docker-compose.yml --profile apps exec spark /opt/spark/bin/pyspark`):

   ```python
   spark.read.parquet("hdfs://namenode:8020/lake/raw/ais_position").groupBy("day").count().show()
   ```

To start over, stop the jobs and delete both the output and its checkpoint (`hdfs dfs -rm -r
/lake/raw/ais_position /checkpoints/kafka_to_lake/ais.position`). Deleting only one of them
makes the job skip or rewrite data.

## Compare ETA models with and without weather

`training/eta_comparison.py` fits two GBT regressors on the same labeled samples: one with AIS
and vessel features, and one with those same features plus wind speed and wave height. It holds
out the latest 20% of distinct arrival dates by default, reports metrics separately by
`horizon_hours`, and includes the uncorrected broadcast ETA as a baseline. The split is
chronological; do not replace it with a random split.

The comparison job is `batch/compare_eta_models.py`. It expects a prepared Parquet dataset with
one row per ship arrival and forecast horizon, containing:

- Labels and timing: `mmsi`, `horizon_hours`, `prediction_time`, `actual_arrival`,
  `broadcast_eta`.
- AIS/vessel features: `distance_to_port_nm`, `sog_mean_30min`, `hours_to_broadcast_eta`,
  `length_m`, `draught_m`, `hour_of_day`, `day_of_week`, `ship_type`.
- Forecast features: `weather_issue_time`, `weather_valid_time`, `wind_speed_kn`,
  `wave_height_m`.

`actual_arrival` must be the first entry into the target port zone. The repository's current zone
geometry needs validation before these labels can be treated as ground truth. The weather values
must be a forecast for around the broadcast ETA, with `weather_issue_time` no later than
`prediction_time`. Rows with missing or future-issued weather are excluded from **both** variants,
so their scores use the same cohort. Observed weather or reanalysis alone cannot establish
predictive uplift; it can support a separate retrospective analysis.

`batch/prepare_eta_samples.py` builds the sample table from four normalized Parquet inputs:

- Positions: `mmsi`, `event_time`, `received_time`, `lat`, `lon`, `sog`.
- Static/voyage reports: `mmsi`, `event_time`, `received_time`, `eta_broadcast`, `ship_type`,
  `length_m`, `draught_m`.
- Arrivals: one validated first-entry row per call, with `mmsi`, `port`, `actual_arrival`,
  `port_lat`, and `port_lon`.
- Flattened weather forecasts: `port`, `weather_issue_time`, `weather_valid_time`,
  `wind_speed_kn`, and `wave_height_m`.

The job picks the latest position and ETA report available at each prediction time, averages speed
over the preceding 30 minutes, and selects a weather forecast issued by that time and valid within
the configured ETA tolerance. Rows without matching weather remain in the output; the comparison
job then removes them from both model cohorts. Forecast `weather_issue_time` should mean when the
forecast became available to the system (for example, the source fetch time). Times must be UTC;
positions use degrees and knots, wind uses knots, and wave height uses metres. Position inputs
should be cleaned first; `common/clean.py` is still a stub today. A horizon is a retrospective
fixed lead: `prediction_time = actual_arrival - horizon_hours`. This defines the evaluation
snapshot; it is not an online trigger based on an actual arrival known in advance.

The real-source adapters that turn this project's R1/standardized AIS and raw weather data into
those normalized tables are still needed. The arrival-zone geometry must also be validated before
real arrival labels are trusted. To exercise preparation and comparison end to end using generated
data, run from the repository root with the local Compose Spark/HDFS services running:

```bash
make eta-synthetic
```

This writes synthetic samples and comparison results under
`hdfs://namenode:8020/analysis/eta-synthetic/`. The synthetic forecast values are deliberately
made available before prediction time. Synthetic arrival labels are derived from generated AIS
tracks crossing a toy rectangle; future AIS/static/weather rows and a newer but misaligned forecast
are included to check that preparation ignores them. These results validate code paths only; they
are not evidence of real ETA accuracy or port geometry. The output directories must be new; choose
another `ETA_SYNTHETIC_ROOT` for a repeat run.

For normalized real inputs, run (the example paths are placeholders until source adapters write
tables with the documented schemas):

```bash
make eta-prepare ETA_PREP_ARGS="--positions hdfs://namenode:8020/lake/standardized/positions --static hdfs://namenode:8020/lake/standardized/static --arrivals hdfs://namenode:8020/lake/curated/arrivals --weather hdfs://namenode:8020/lake/curated/weather --output hdfs://namenode:8020/lake/curated/eta_samples"
make eta-compare ETA_ARGS="--samples hdfs://namenode:8020/lake/curated/eta_samples --output hdfs://namenode:8020/analysis/eta-weather"
```

Until the real-source adapters, validated port labels, and historical forecast vintages are
available, this command cannot produce project accuracy results. Comparison output must be new. It
contains `metrics/` JSON and held-out `predictions/` Parquet, including MAE, RMSE, sample counts,
broadcast-ETA MAE, and percentage improvement over that baseline. A positive improvement means the
model reduced absolute ETA error.
