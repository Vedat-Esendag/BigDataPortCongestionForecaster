"""Train and test the congestion forecast: arrivals at the port in the next 6, 12 and 24 hours.

Input:  /lake/curated/congestion_ships and congestion_counts (jobs/build_congestion_dataset.py)
Model:  per horizon h, a GBTClassifier gives every ship in view its chance of arriving within h.
        The forecast for an hour is the sum of those chances plus the usual number of arrivals
        from ships not in view yet, per hour of the day (unseen_rates), scaled by how busy the
        last LEVEL_DAYS days were against the training period (recent_level): traffic moves
        from month to month (August 15.5 arrivals a day, October 10). common/congestion.py
        explains the two parts.
Split:  by forecast hour. The latest --test-fraction of hours is the test period; training hours
        whose horizon reaches into it are dropped, so no test arrival is seen in training.
Checks: on the test hours, the error of the counts (all ships, and large ships) against two
        baselines: the average for that hour of the day, and the ships in view heading in
        fast enough to make it by distance / closing speed.
Output: <model root>/v=<UTC timestamp>/model_<h>h   one PipelineModel per horizon
        <model root>/v=<UTC timestamp>/metadata/    one JSON line: features, unseen rates and
                                                    the test errors
"""

from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timedelta, timezone

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.feature import Imputer, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import congestion as C
from common import eta_dataset as eta
from common.config import lake_path, model_root
from training.train_eta import SWITCH_MIN_CLOSING_KN, save_model

log = logging.getLogger("train_congestion")

P = "p_arrive"
LEVEL_DAYS = 7  # recent_level looks back this many days, all known at the forecast hour


def default_model_root() -> str:
    """The ETA model root's sibling folder `congestion` (…/models/congestion)."""
    return model_root().rsplit("/", 1)[0] + "/congestion"


def split_hours(
    ships: DataFrame, counts: DataFrame, test_fraction: float, horizons=C.HORIZONS_H
) -> tuple[DataFrame, DataFrame, DataFrame, DataFrame, object]:
    """(train ships, train counts, test ships, test counts, first test hour).

    Training hours whose longest horizon reaches the first test hour are left out.
    """
    _, _, test_from = eta.time_split(counts, test_fraction, column="forecast_ts")
    last_train = F.lit(test_from - timedelta(hours=max(horizons)))
    is_train = F.col("forecast_ts") <= last_train
    is_test = F.col("forecast_ts") >= F.lit(test_from)
    return (
        ships.where(is_train),
        counts.where(is_train),
        ships.where(is_test),
        counts.where(is_test),
        test_from,
    )


def fit_classifier(
    train: DataFrame, h: int, *, max_depth: int = 5, max_iter: int = 50
) -> PipelineModel:
    """GBTClassifier for arrives_within_<h>h on the ships in view."""
    numeric = [c for c in C.NUMERIC_FEATURES if train.where(F.col(c).isNotNull()).limit(1).count()]
    imputed = [f"{c}_imp" for c in numeric]
    indexed = [f"{c}_idx" for c in C.CATEGORICAL_FEATURES]
    stages = [
        StringIndexer(inputCols=C.CATEGORICAL_FEATURES, outputCols=indexed, handleInvalid="keep"),
        Imputer(inputCols=numeric, outputCols=imputed, strategy="median"),
        VectorAssembler(inputCols=imputed + indexed, outputCol="features"),
        GBTClassifier(
            featuresCol="features",
            labelCol=C.label(h),
            maxDepth=max_depth,
            maxIter=max_iter,
            maxBins=64,
            seed=42,
        ),
    ]
    return Pipeline(stages=stages).fit(_prepared(train))


def _prepared(df: DataFrame) -> DataFrame:
    out = df.fillna("unknown", subset=C.CATEGORICAL_FEATURES)
    for c in C.NUMERIC_FEATURES:
        out = out.withColumn(c, F.col(c).cast("double"))
    return out


def probability(model: PipelineModel, ships: DataFrame) -> DataFrame:
    """Add p_arrive, the model's chance that the ship arrives within the horizon."""
    scored = model.transform(_prepared(ships))
    return scored.withColumn(P, vector_to_array("probability")[1]).drop(
        "features", "rawPrediction", "probability", "prediction"
    )


def unseen_rates(ships: DataFrame, counts: DataFrame, h: int) -> dict[str, dict[int, float]]:
    """Per hour of day, the mean arrivals within h by ships that were not in view (all, large)."""
    seen = ships.groupBy("forecast_ts").agg(
        F.sum(C.label(h)).alias("_seen"),
        F.sum(F.when(F.col("large"), F.col(C.label(h))).otherwise(0.0)).alias("_seen_large"),
    )
    j = counts.join(seen, "forecast_ts", "left").fillna(0.0, subset=["_seen", "_seen_large"])
    rows = (
        j.groupBy(F.hour("forecast_ts").alias("hour"))
        .agg(
            F.avg(F.greatest(F.col(C.count_column(h)) - F.col("_seen"), F.lit(0.0))).alias("a"),
            F.avg(
                F.greatest(F.col(C.count_column(h, True)) - F.col("_seen_large"), F.lit(0.0))
            ).alias("l"),
        )
        .collect()
    )
    return {"all": {r.hour: r.a for r in rows}, "large": {r.hour: r.l for r in rows}}


def hour_of_day_means(counts: DataFrame, h: int) -> dict[str, dict[int, float]]:
    """The baseline: mean arrivals within h per hour of day (all, large)."""
    rows = (
        counts.groupBy(F.hour("forecast_ts").alias("hour"))
        .agg(F.avg(C.count_column(h)).alias("a"), F.avg(C.count_column(h, True)).alias("l"))
        .collect()
    )
    return {"all": {r.hour: r.a for r in rows}, "large": {r.hour: r.l for r in rows}}


def recent_level(counts: DataFrame, times: DataFrame, fit_counts: DataFrame) -> DataFrame:
    """forecast_ts, level, large_level: recent traffic against the training mean (1.0 = usual).

    The recent mean is the 24 h arrival count of the hours whose 24 h ended by t, over the
    LEVEL_DAYS days before that, so every arrival used is known at t. `counts` must cover those
    days (pass all hours, not only the ones being forecast). No history yet: 1.0.
    """
    mean = fit_counts.agg(
        F.avg(C.count_column(24)).alias("a"), F.avg(C.count_column(24, True)).alias("l")
    ).first()
    t = times.select("forecast_ts").alias("t")
    d = counts.select("forecast_ts", C.count_column(24), C.count_column(24, True)).alias("d")
    window = (
        F.col("d.forecast_ts") >= F.col("t.forecast_ts") - F.expr(f"INTERVAL {LEVEL_DAYS + 1} DAYS")
    ) & (F.col("d.forecast_ts") <= F.col("t.forecast_ts") - F.expr("INTERVAL 1 DAYS"))
    level = (
        t.join(d, window)
        .groupBy(F.col("t.forecast_ts").alias("forecast_ts"))
        .agg(
            (F.avg(C.count_column(24)) / F.lit(mean["a"])).alias("level"),
            (F.avg(C.count_column(24, True)) / F.lit(mean["l"] or 1.0)).alias("large_level"),
        )
    )
    return (
        times.select("forecast_ts")
        .join(level, "forecast_ts", "left")
        .fillna(1.0, subset=["level", "large_level"])
    )


def _by_hour(rates: dict[int, float]):
    """A column with the rate of forecast_ts's hour of day (0 for an hour never seen)."""
    out = F.lit(0.0)
    for hour, value in sorted(rates.items()):
        out = F.when(F.hour("forecast_ts") == hour, F.lit(float(value))).otherwise(out)
    return out


def forecast(
    scored: DataFrame,
    counts: DataFrame,
    h: int,
    unseen: dict[str, dict[int, float]],
    baseline: dict[str, dict[int, float]],
    level: DataFrame | None = None,
) -> DataFrame:
    """Per forecast hour: the actual counts, the model's forecast and both baselines.

    model         sum of p_arrive over ships in view + unseen rate x recent level (1 without)
    hour_of_day   mean count for that hour of day
    heading_in    ships in view closing at >= SWITCH_MIN_CLOSING_KN that reach the port within
                  h by distance / closing speed + unseen rate
    Each comes for all ships and for large ships (prefix large_).
    """
    fast = (F.col("closing_speed_kn") >= SWITCH_MIN_CLOSING_KN) & (
        F.col("closing_minutes") <= h * 60
    )
    per_hour = scored.groupBy("forecast_ts").agg(
        F.sum(P).alias("_p"),
        F.sum(F.when(F.col("large"), F.col(P)).otherwise(0.0)).alias("_p_large"),
        F.sum(fast.cast("double")).alias("_fast"),
        F.sum((fast & F.col("large")).cast("double")).alias("_fast_large"),
    )
    j = counts.join(per_hour, "forecast_ts", "left").fillna(
        0.0, subset=["_p", "_p_large", "_fast", "_fast_large"]
    )
    if level is None:
        j = j.withColumn("level", F.lit(1.0)).withColumn("large_level", F.lit(1.0))
    else:
        j = j.join(level, "forecast_ts", "left").fillna(1.0, subset=["level", "large_level"])
    out = j.select(
        "forecast_ts",
        F.col(C.count_column(h)).alias("actual"),
        F.col(C.count_column(h, True)).alias("large_actual"),
        (F.col("_p") + _by_hour(unseen["all"]) * F.col("level")).alias("model"),
        (F.col("_p_large") + _by_hour(unseen["large"]) * F.col("large_level")).alias("large_model"),
        _by_hour(baseline["all"]).alias("hour_of_day"),
        _by_hour(baseline["large"]).alias("large_hour_of_day"),
        (F.col("_fast") + _by_hour(unseen["all"])).alias("heading_in"),
        (F.col("_fast_large") + _by_hour(unseen["large"])).alias("large_heading_in"),
    )
    return out


def count_errors(fc: DataFrame) -> list[dict]:
    """Mean absolute error and bias (forecast - actual) of each forecast, all and large ships."""
    rows = []
    for prefix in ("", "large_"):
        actual = F.col(f"{prefix}actual")
        for name in ("model", "hour_of_day", "heading_in"):
            col = F.col(f"{prefix}{name}")
            r = fc.agg(
                F.count("*").alias("n"),
                F.avg(actual).alias("mean_actual"),
                F.avg(F.abs(col - actual)).alias("mae"),
                F.avg(col - actual).alias("bias"),
            ).first()
            rows.append(
                {
                    "ships": "large" if prefix else "all",
                    "forecast": name,
                    "hours": r["n"],
                    "mean_actual": r["mean_actual"],
                    "mae": r["mae"],
                    "bias": r["bias"],
                }
            )
    return rows


def main() -> None:
    p = argparse.ArgumentParser(description="Train and test the congestion forecast")
    p.add_argument("--start", required=True, help="first forecast day, yyyy-MM-dd")
    p.add_argument("--end", required=True, help="last forecast day, yyyy-MM-dd")
    p.add_argument("--ships", default=lake_path("curated", "congestion_ships"))
    p.add_argument("--counts", default=lake_path("curated", "congestion_counts"))
    p.add_argument("--test-fraction", type=float, default=0.15)
    p.add_argument("--model-root", default=default_model_root())
    args = p.parse_args()

    logging.basicConfig(level=logging.INFO)
    spark = SparkSession.builder.appName("train-congestion").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    day = F.to_date("forecast_ts")
    in_range = (day >= F.lit(args.start).cast("date")) & (day <= F.lit(args.end).cast("date"))
    ships = spark.read.parquet(args.ships).where(in_range)
    counts = spark.read.parquet(args.counts).where(in_range)
    train_s, train_c, test_s, test_c, test_from = split_hours(ships, counts, args.test_fraction)
    train_s, train_c, test_s, test_c = (d.cache() for d in (train_s, train_c, test_s, test_c))
    log.info(
        "train %d hours (%d ship rows), test %d hours from %s",
        train_c.count(),
        train_s.count(),
        test_c.count(),
        test_from,
    )

    level = recent_level(counts, test_c, train_c).cache()
    models, errors, rates = {}, {}, {}
    for h in C.HORIZONS_H:
        model = fit_classifier(train_s, h)
        unseen = unseen_rates(train_s, train_c, h)
        baseline = hour_of_day_means(train_c, h)
        fc = forecast(probability(model, test_s), test_c, h, unseen, baseline, level)
        errors[f"{h}h"] = count_errors(fc)
        for row in errors[f"{h}h"]:
            log.info("test next %dh %s", h, row)
        models[f"model_{h}h"] = model
        rates[f"{h}h"] = {"unseen": unseen, "hour_of_day": baseline}

    metadata = {
        "horizons_h": list(C.HORIZONS_H),
        "numeric_features": C.NUMERIC_FEATURES,
        "categorical_features": C.CATEGORICAL_FEATURES,
        "train_days": [args.start, args.end],
        "test_from": test_from,
        "rates": rates,
        # the live job scales the unseen rates by recent_level over the last LEVEL_DAYS days
        "level_days": LEVEL_DAYS,
        "train_mean_24h": train_c.agg(
            F.avg(C.count_column(24)), F.avg(C.count_column(24, True))
        ).first()[:],
        "test_errors": errors,
    }
    path = save_model(
        spark,
        None,
        json.loads(json.dumps(metadata, default=str)),
        args.model_root,
        datetime.now(timezone.utc),
        models,
    )
    log.info("saved models to %s", path)
    spark.stop()


if __name__ == "__main__":
    main()
