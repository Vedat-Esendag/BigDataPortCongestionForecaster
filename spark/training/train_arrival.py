"""Train the arrival model: minutes from entering the port area until the ship is at the quay.

    in   /lake/curated/port_calls/port=<port>/      jobs/port_calls.py
    out  <HDFS>/models/arrival/v=<UTC timestamp>/
             slowdown/       Parquet: the learned correction per ship group and wave bucket
             gbt/            MLlib PipelineModel of the challenger (kept for comparison)
             metrics.json    errors of every estimate on the same held-out arrivals

Why this target: the moment a ship enters the port area is the moment the system can act, and
the time from there to the quay is what a pilot or tug dispatcher needs.

Four estimates, compared on the same held-out arrivals:

    ship_eta        the ETA the ship broadcast (what the port uses today)
    distance_speed  distance to the quays / speed at entry (physics only, no history)
    calibrated      distance_speed + the median extra minutes that ships of the same group needed
                    in the same wave bucket in the training period (ships slow down near the port,
                    more in rough sea). The production estimate.
    gbt             MLlib gradient-boosted trees on the same correction, with distance, speed,
                    size, time of day, wind and waves as features. The challenger.

On September 2025 the calibrated estimate wins: with a few hundred arrivals a month the trees
learn the training ships rather than the rule (docs/insights.md). The job keeps training both, so
the comparison is repeated every time more history is in the lake.

The split is by time (the last 25 % of arrivals are the test set), not random, so the test looks
like the future the model will be used on.
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone

from pyspark.ml import Pipeline
from pyspark.ml.feature import Imputer, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from common.config import lake_path
from common.model_paths import version_dir_name
from common.visits import MAX_APPROACH_MIN
from common.weather import bucket

NUMERIC = [
    "distance_nm",
    "enter_sog",
    "length_m",
    "draught_m",
    "enter_wave_height_m",
    "enter_wave_period_s",
    "enter_wind_speed_kn",
    "enter_wind_gust_kn",
    "hour_of_day",
]
CATEGORICAL = ["ship_group"]
LABEL = "approach_min"
GROUPS = ("merchant", "offshore_service", "other")
TEST_SHARE = 0.25
# Coarser than the analysis buckets: each cell needs enough arrivals for a stable median.
SLOWDOWN_WAVE_EDGES = (0.0, 1.0, 1.5, 2.0)
MIN_CELL = 5  # fewer arrivals than this in a cell -> use the group's median, then the overall one


def wave_cell(c: Column) -> Column:
    return F.coalesce(bucket(c, SLOWDOWN_WAVE_EDGES, "m"), F.lit("unknown"))


def training_rows(calls: DataFrame) -> DataFrame:
    base_min = (F.unix_timestamp("baseline_eta") - F.unix_timestamp("enter_time")) / 60.0
    return (
        calls.where(
            F.col("ship_group").isin(*GROUPS)
            & (F.col("outcome") == "berthed")
            & ~F.col("cut_at_start")
            & F.col(LABEL).between(1, MAX_APPROACH_MIN)
            & (F.col("enter_sog") >= 1.0)  # a ship entering at 0 kn was already waiting nearby
            & F.col("baseline_eta").isNotNull()
        )
        .withColumn("hour_of_day", F.hour("enter_time").cast("double"))
        .withColumn("base_min", base_min)
        .withColumn("extra_min", F.col(LABEL) - F.col("base_min"))
        .withColumn("wave_cell", wave_cell(F.col("enter_wave_height_m")))
        .select(
            "mmsi",
            "visit",
            "enter_time",
            "berth_time",
            "eta_broadcast",
            "base_min",
            "extra_min",
            "wave_cell",
            LABEL,
            *NUMERIC,
            *CATEGORICAL,
        )
    )


# ---------------------------------------------------------------- the production estimate
def fit_slowdown(train: DataFrame) -> DataFrame:
    """Median extra minutes per (ship_group, wave_cell), with fallbacks for thin cells.

    One row per cell seen in training, plus a row per group with wave_cell "*" and one
    ("*", "*") row, so every live ship finds a correction.
    """

    def med(df: DataFrame, keys: list[str]) -> DataFrame:
        return df.groupBy(*keys).agg(
            F.percentile_approx("extra_min", 0.5, 10000).alias("extra_min"),
            F.count("*").alias("n"),
        )

    cells = med(train, ["ship_group", "wave_cell"]).where(F.col("n") >= MIN_CELL)
    groups = med(train, ["ship_group"]).withColumn("wave_cell", F.lit("*"))
    overall = (
        med(train, []).withColumn("ship_group", F.lit("*")).withColumn("wave_cell", F.lit("*"))
    )
    cols = ["ship_group", "wave_cell", "extra_min", "n"]
    return cells.select(cols).unionByName(groups.select(cols)).unionByName(overall.select(cols))


def apply_slowdown(rows: DataFrame, table: DataFrame) -> DataFrame:
    """Add `calibrated_min` = base_min + the most specific correction available."""
    t = table.select("ship_group", "wave_cell", F.col("extra_min").alias("_c"))
    cell = t.where("wave_cell != '*'")
    group = t.where("wave_cell = '*' AND ship_group != '*'").select(
        "ship_group", F.col("_c").alias("_g")
    )
    overall = t.where("ship_group = '*'").select(F.col("_c").alias("_o"))
    return (
        rows.join(cell, ["ship_group", "wave_cell"], "left")
        .join(group, "ship_group", "left")
        .crossJoin(overall)
        .withColumn("calibrated_min", F.col("base_min") + F.coalesce("_c", "_g", "_o"))
        .drop("_c", "_g", "_o")
    )


# ---------------------------------------------------------------- the challenger
def gbt_pipeline() -> Pipeline:
    imputed = [f"{c}_i" for c in NUMERIC]
    return Pipeline(
        stages=[
            Imputer(inputCols=NUMERIC, outputCols=imputed, strategy="median"),
            StringIndexer(
                inputCols=CATEGORICAL,
                outputCols=[f"{c}_ix" for c in CATEGORICAL],
                handleInvalid="keep",
            ),
            VectorAssembler(
                inputCols=imputed + [f"{c}_ix" for c in CATEGORICAL], outputCol="features"
            ),
            # Small trees, few rounds and row sampling: only a few hundred arrivals a month.
            GBTRegressor(
                featuresCol="features",
                labelCol="extra_min",
                maxDepth=3,
                maxIter=40,
                stepSize=0.05,
                minInstancesPerNode=5,
                subsamplingRate=0.8,
                seed=7,
            ),
        ]
    )


# ---------------------------------------------------------------- evaluation
def errors(pred: DataFrame) -> dict:
    """Median and mean absolute error (minutes) and share within 30 / 60 min, per estimate."""

    def eta_from(minutes: str) -> Column:
        return F.timestamp_seconds(
            F.unix_timestamp("enter_time") + (F.col(minutes) * 60).cast("long")
        )

    p = (
        pred.withColumn("distance_speed_eta", eta_from("base_min"))
        .withColumn("calibrated_eta", eta_from("calibrated_min"))
        .withColumn("gbt_eta", eta_from("gbt_min"))
    )
    out = {}
    for name, col in (
        ("ship_eta", "eta_broadcast"),
        ("distance_speed", "distance_speed_eta"),
        ("calibrated", "calibrated_eta"),
        ("gbt", "gbt_eta"),
    ):
        e = p.where(F.col(col).isNotNull()).select(
            (F.abs(F.unix_timestamp("berth_time") - F.unix_timestamp(col)) / 60.0).alias("e")
        )
        row = e.agg(
            F.count("*").alias("n"),
            F.avg("e").alias("mae"),
            F.percentile_approx("e", 0.5, 10000).alias("median"),
            F.avg((F.col("e") <= 30).cast("int")).alias("w30"),
            F.avg((F.col("e") <= 60).cast("int")).alias("w60"),
        ).first()
        out[name] = {
            "n": row["n"],
            "median_abs_err_min": round(row["median"], 1) if row["n"] else None,
            "mae_min": round(row["mae"], 1) if row["n"] else None,
            "within_30_min_pct": round(row["w30"] * 100, 1) if row["n"] else None,
            "within_60_min_pct": round(row["w60"] * 100, 1) if row["n"] else None,
        }
    return out


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--port", default="dkebj")
    p.add_argument("--model-root", default=None, help="default <HDFS_URI>/models/arrival")
    args = p.parse_args()

    spark = SparkSession.builder.appName("train-arrival").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    calls = spark.read.parquet(lake_path("curated", f"port_calls/port={args.port}"))
    rows = training_rows(calls).cache()
    cut = rows.select(
        F.percentile_approx(F.unix_timestamp("enter_time"), 1 - TEST_SHARE, 10000)
    ).first()[0]
    train = rows.where(F.unix_timestamp("enter_time") < cut).cache()
    test = rows.where(F.unix_timestamp("enter_time") >= cut).cache()
    print(
        f"[train-arrival] {rows.count()} arrivals: {train.count()} train, {test.count()} test "
        f"(test from {datetime.fromtimestamp(cut, timezone.utc):%Y-%m-%d %H:%M} UTC)",
        flush=True,
    )

    slowdown = fit_slowdown(train).cache()
    gbt = gbt_pipeline().fit(train)

    def predict(df: DataFrame) -> DataFrame:
        return gbt.transform(apply_slowdown(df, slowdown)).withColumn(
            "gbt_min", F.col("base_min") + F.col("prediction")
        )

    metrics = {
        "trained_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "port": args.port,
        "production": "calibrated",
        "n_train": train.count(),
        "n_test": test.count(),
        "test": errors(predict(test)),
        "train": errors(predict(train)),
        "slowdown": [r.asDict() for r in slowdown.orderBy("ship_group", "wave_cell").collect()],
        "gbt_feature_importance": {
            name: round(float(w), 3)
            for name, w in zip(
                NUMERIC + CATEGORICAL, gbt.stages[-1].featureImportances.toArray(), strict=True
            )
        },
    }

    base = os.environ.get("HDFS_URI", "hdfs://namenode:8020").rstrip("/")
    root = args.model_root or f"{base}{os.environ.get('ARRIVAL_MODEL_ROOT', '/models/arrival')}"
    out = f"{root}/{version_dir_name(datetime.now(timezone.utc))}"
    slowdown.repartition(1).write.parquet(f"{out}/slowdown")
    gbt.write().save(f"{out}/gbt")
    spark.sparkContext.parallelize([json.dumps(metrics)], 1).saveAsTextFile(f"{out}/metrics.json")
    print(f"[train-arrival] model -> {out}", flush=True)
    print(json.dumps(metrics, indent=2, default=str), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
