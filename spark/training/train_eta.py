"""F7: train the ETA model with MLlib, on the table jobs/build_eta_dataset.py writes.

Input:  /lake/curated/eta_training (common.eta_dataset.OUTPUT_COLUMNS), arrivals in [--start, --end]
Label:  minutes_to_arrival (default; known for every snapshot) or delay_minutes (only snapshots
        with a broadcast ETA; the live job would add it to the crew's ETA)
Split:  by arrival time (eta_dataset.time_split): the last 20% of arrivals validate
Model:  StringIndexer for the text features, Imputer (median) for the numbers, VectorAssembler,
        GBTRegressor. A FIRST VERSION to have the whole path working: tune it (TODO(F7)).
Output: <model root>/v=<UTC timestamp>/model       the fitted PipelineModel
        <model root>/v=<UTC timestamp>/metadata/   one JSON line: label, features, the 70%
                                                   residual window, split cutoff, and the
                                                   validation errors of the model and both
                                                   baselines
The folder is written under a temporary name and renamed when complete, so the live job never
loads half a model (common.model_paths picks the newest complete v=... folder).
"""

from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timezone

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import Imputer, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import eta_dataset as eta
from common.config import lake_path, load_thresholds, model_root
from common.model_paths import version_dir_name

log = logging.getLogger("train_eta")

PREDICTION = "prediction"


def load_training_data(
    spark: SparkSession, start: str, end: str, label: str, path: str | None = None
) -> DataFrame:
    """Snapshots of arrivals between start and end (inclusive days), with a non-null label."""
    if label not in eta.LABELS:
        raise ValueError(f"label must be one of {eta.LABELS}")
    df = spark.read.parquet(path or lake_path("curated", "eta_training"))
    day = F.to_date("arrival")
    return df.where(
        (day >= F.lit(start).cast("date"))
        & (day <= F.lit(end).cast("date"))
        & F.col(label).isNotNull()
    )


def usable_numeric_features(train: DataFrame) -> list[str]:
    """Numeric features with at least one value in `train` (Imputer fails on an all-null column)."""
    counts = train.agg(*[F.count(c).alias(c) for c in eta.NUMERIC_FEATURES]).first().asDict()
    dropped = [c for c, n in counts.items() if n == 0]
    if dropped:
        log.warning("no values in %s: left out of this model", dropped)
    return [c for c in eta.NUMERIC_FEATURES if counts[c] > 0]


def fit_model(train: DataFrame, label: str, numeric: list[str] | None = None) -> PipelineModel:
    """Index the text features, impute the numbers, assemble, and fit a GBTRegressor.

    TODO(F7): tune maxDepth and maxIter on the validation set, and try weighting by lead time.
    """
    numeric = numeric if numeric is not None else usable_numeric_features(train)
    indexed = [f"{c}_idx" for c in eta.CATEGORICAL_FEATURES]
    imputed = [f"{c}_imp" for c in numeric]
    stages = [
        StringIndexer(inputCols=eta.CATEGORICAL_FEATURES, outputCols=indexed, handleInvalid="keep"),
        Imputer(inputCols=numeric, outputCols=imputed, strategy="median"),
        VectorAssembler(inputCols=imputed + indexed, outputCol="features"),
        GBTRegressor(
            featuresCol="features",
            labelCol=label,
            predictionCol=PREDICTION,
            maxDepth=5,
            maxIter=50,
            maxBins=64,
            seed=42,
        ),
    ]
    # Imputer needs double columns; the categorical ones may be null and become "unknown"
    prepared = train.fillna("unknown", subset=eta.CATEGORICAL_FEATURES)
    for c in numeric:
        prepared = prepared.withColumn(c, F.col(c).cast("double"))
    return Pipeline(stages=stages).fit(prepared)


def predict(model: PipelineModel, df: DataFrame) -> DataFrame:
    prepared = df.fillna("unknown", subset=eta.CATEGORICAL_FEATURES)
    for c in eta.NUMERIC_FEATURES:
        prepared = prepared.withColumn(c, F.col(c).cast("double"))
    return model.transform(prepared)


def residual_window(scored: DataFrame, label: str, coverage: float) -> tuple[float, float]:
    """Lower and upper quantiles of (label - prediction) that contain `coverage` of the errors.

    The live job adds them to a prediction to give the range the true value falls in that often.
    """
    tail = (1 - coverage) / 2
    residual = scored.select((F.col(label) - F.col(PREDICTION)).alias("r"))
    lower, upper = residual.approxQuantile("r", [tail, 1 - tail], 0.001)
    return lower, upper


def validation_errors(scored: DataFrame, label: str) -> list[dict]:
    """The model and both baselines on the same validation rows, in minutes to arrival."""
    if label == "delay_minutes":
        # A predicted delay becomes a time to arrival by adding it to the crew's ETA.
        scored = scored.withColumn(
            "model_minutes_to_arrival",
            F.col("broadcast_minutes_to_arrival") + F.col(PREDICTION),
        )
    else:
        scored = scored.withColumn("model_minutes_to_arrival", F.col(PREDICTION))
    table = eta.baseline_errors(
        scored,
        predictions=(
            "model_minutes_to_arrival",
            "broadcast_minutes_to_arrival",
            "distance_speed_minutes",
        ),
    )
    return [row.asDict() for row in table.collect()]


def _hadoop_fs(spark: SparkSession, path: str):
    jvm = spark.sparkContext._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    return hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), hpath


def save_model(
    spark: SparkSession, model: PipelineModel, metadata: dict, root: str, moment: datetime
) -> str:
    """Write model and metadata under a temporary name, then rename to <root>/v=<timestamp>."""
    final = f"{root.rstrip('/')}/{version_dir_name(moment)}"
    tmp = f"{root.rstrip('/')}/_tmp-{version_dir_name(moment)}"
    model.write().overwrite().save(f"{tmp}/model")
    spark.createDataFrame([(json.dumps(metadata, default=str),)], "value string").coalesce(
        1
    ).write.mode("overwrite").text(f"{tmp}/metadata")
    fs, src = _hadoop_fs(spark, tmp)
    _, dst = _hadoop_fs(spark, final)
    if not fs.rename(src, dst):
        raise RuntimeError(f"could not rename {tmp} to {final}")
    return final


def main() -> None:
    parser = argparse.ArgumentParser(description="Train the ETA model")
    parser.add_argument("--start", required=True, help="first arrival day, yyyy-MM-dd")
    parser.add_argument("--end", required=True, help="last arrival day, yyyy-MM-dd")
    parser.add_argument("--label", choices=eta.LABELS, default="minutes_to_arrival")
    parser.add_argument("--validation-fraction", type=float, default=0.2)
    parser.add_argument("--input", default=lake_path("curated", "eta_training"))
    parser.add_argument("--model-root", default=model_root())
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO)
    spark = SparkSession.builder.appName("train-eta").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    coverage = load_thresholds().window_coverage

    data = load_training_data(spark, args.start, args.end, args.label, args.input)
    train, validation, cutoff = eta.time_split(data, args.validation_fraction)
    log.info(
        "train %d rows, validation %d rows (arrivals from %s)",
        train.count(),
        validation.count(),
        cutoff,
    )

    numeric = usable_numeric_features(train)
    model = fit_model(train, args.label, numeric)
    scored = predict(model, validation)
    window = residual_window(scored, args.label, coverage)
    errors = validation_errors(scored, args.label)
    for row in errors:
        log.info("validation %s", row)

    metadata = {
        "label": args.label,
        "numeric_features": numeric,
        "categorical_features": eta.CATEGORICAL_FEATURES,
        "coverage": coverage,
        "residual_window_min": window,
        "train_days": [args.start, args.end],
        "validation_from": cutoff,
        "validation_errors": errors,
    }
    path = save_model(spark, model, metadata, args.model_root, datetime.now(timezone.utc))
    log.info("saved model to %s", path)
    spark.stop()


if __name__ == "__main__":
    main()
