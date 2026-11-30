"""Paired ETA backtests with and without forecast weather features."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from math import floor

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import Imputer, OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

BASE_NUMERIC_FEATURES = (
    "distance_to_port_nm",
    "sog_mean_30min",
    "hours_to_broadcast_eta",
    "length_m",
    "draught_m",
    "hour_of_day",
    "day_of_week",
    "horizon_hours",
)
CATEGORICAL_FEATURES = ("ship_type",)
WEATHER_FEATURES = ("wind_speed_kn", "wave_height_m")
WEATHER_VALID_TIME_TOLERANCE_SECONDS = 60 * 60

TIMESTAMP_COLUMNS = (
    "prediction_time",
    "actual_arrival",
    "broadcast_eta",
    "weather_issue_time",
    "weather_valid_time",
)
REQUIRED_COLUMNS = (
    "mmsi",
    "horizon_hours",
    *TIMESTAMP_COLUMNS,
    *BASE_NUMERIC_FEATURES[:-1],
    *CATEGORICAL_FEATURES,
    *WEATHER_FEATURES,
)


@dataclass(frozen=True)
class EtaComparison:
    metrics: DataFrame
    predictions: DataFrame
    cutoff_day: date
    input_rows: int
    eligible_rows: int


def prepare_paired_samples(samples: DataFrame) -> DataFrame:
    """Derive delay labels and keep only rows usable by both model variants.

    The weather must be a forecast valid near the broadcast ETA, issued no later than
    `prediction_time`. Rows without usable weather are excluded from both models so their
    accuracy is measured on the same ships and dates.
    """
    missing = sorted(set(REQUIRED_COLUMNS) - set(samples.columns))
    if missing:
        raise ValueError(f"ETA comparison input is missing columns: {', '.join(missing)}")

    for column in TIMESTAMP_COLUMNS:
        if not isinstance(samples.schema[column].dataType, TimestampType):
            raise TypeError(f"ETA comparison column {column!r} must be a timestamp")

    eta_gap_seconds = F.abs(
        F.unix_micros("weather_valid_time") - F.unix_micros("broadcast_eta")
    ) / F.lit(1_000_000)
    eligible = samples.where(
        F.col("prediction_time").isNotNull()
        & F.col("actual_arrival").isNotNull()
        & F.col("broadcast_eta").isNotNull()
        & F.col("weather_issue_time").isNotNull()
        & F.col("weather_valid_time").isNotNull()
        & (F.col("actual_arrival") > F.col("prediction_time"))
        & (F.col("broadcast_eta") > F.col("prediction_time"))
        & (F.col("weather_issue_time") <= F.col("prediction_time"))
        & (eta_gap_seconds <= WEATHER_VALID_TIME_TOLERANCE_SECONDS)
        & F.col("wind_speed_kn").isNotNull()
        & F.col("wave_height_m").isNotNull()
    )
    return eligible.withColumn(
        "delay_minutes",
        (F.unix_micros("actual_arrival") - F.unix_micros("broadcast_eta")).cast("double")
        / F.lit(60_000_000),
    )


def chronological_split(
    samples: DataFrame, test_fraction: float
) -> tuple[DataFrame, DataFrame, date]:
    """Split on whole arrival dates; later dates are held out as if they were future data."""
    if not 0 < test_fraction < 1:
        raise ValueError("test_fraction must be between 0 and 1")

    arrival_days = [
        row["arrival_day"]
        for row in samples.select(F.to_date("actual_arrival").alias("arrival_day"))
        .distinct()
        .orderBy("arrival_day")
        .collect()
    ]
    if len(arrival_days) < 2:
        raise ValueError("ETA comparison needs arrivals on at least two distinct dates")

    split_at = max(1, min(len(arrival_days) - 1, floor(len(arrival_days) * (1 - test_fraction))))
    cutoff_day = arrival_days[split_at]
    arrival_day = F.to_date("actual_arrival")
    train = samples.where(arrival_day < F.lit(cutoff_day))
    test = samples.where(arrival_day >= F.lit(cutoff_day))
    if train.limit(2).count() < 2 or test.limit(1).count() == 0:
        raise ValueError(
            "chronological split must contain at least two training rows and one test row"
        )
    return train, test, cutoff_day


def _pipeline(features: tuple[str, ...], *, seed: int, max_iter: int, max_depth: int) -> Pipeline:
    numeric_features = [*BASE_NUMERIC_FEATURES, *features]
    imputed_features = [f"{column}_imputed" for column in numeric_features]
    stages = [
        Imputer(
            inputCols=numeric_features,
            outputCols=imputed_features,
            strategy="median",
        ),
        StringIndexer(
            inputCol="ship_type",
            outputCol="ship_type_index",
            handleInvalid="keep",
        ),
        OneHotEncoder(
            inputCols=["ship_type_index"],
            outputCols=["ship_type_vector"],
            handleInvalid="keep",
        ),
        VectorAssembler(
            inputCols=[*imputed_features, "ship_type_vector"],
            outputCol="features",
            handleInvalid="error",
        ),
        GBTRegressor(
            labelCol="delay_minutes",
            featuresCol="features",
            predictionCol="predicted_delay_minutes",
            seed=seed,
            maxIter=max_iter,
            maxDepth=max_depth,
        ),
    ]
    return Pipeline(stages=stages)


def _score(
    model: PipelineModel,
    train: DataFrame,
    test: DataFrame,
    *,
    variant: str,
    cutoff_day: date,
    input_rows: int,
    eligible_rows: int,
) -> tuple[DataFrame, DataFrame]:
    scored = (
        model.transform(test)
        .withColumn(
            "error_minutes",
            F.col("delay_minutes") - F.col("predicted_delay_minutes"),
        )
        .withColumn("absolute_error_minutes", F.abs("error_minutes"))
    )
    train_counts = train.groupBy("horizon_hours").count().withColumnRenamed("count", "n_train")
    aggregates = scored.groupBy("horizon_hours").agg(
        F.count("*").alias("n_test"),
        F.avg("absolute_error_minutes").alias("mae_minutes"),
        F.sqrt(F.avg(F.pow("error_minutes", 2))).alias("rmse_minutes"),
        F.avg(F.abs("delay_minutes")).alias("broadcast_mae_minutes"),
    )
    metrics = (
        aggregates.join(train_counts, "horizon_hours", "left")
        .withColumn("model_variant", F.lit(variant))
        .withColumn("cutoff_day", F.lit(cutoff_day.isoformat()))
        .withColumn("input_rows", F.lit(input_rows))
        .withColumn("eligible_rows", F.lit(eligible_rows))
        .withColumn("excluded_rows", F.lit(input_rows - eligible_rows))
        .withColumn(
            "improvement_vs_broadcast_pct",
            F.when(
                F.col("broadcast_mae_minutes") > 0,
                100
                * (F.col("broadcast_mae_minutes") - F.col("mae_minutes"))
                / F.col("broadcast_mae_minutes"),
            ),
        )
        .select(
            "model_variant",
            "horizon_hours",
            "cutoff_day",
            "n_train",
            "n_test",
            "mae_minutes",
            "rmse_minutes",
            "broadcast_mae_minutes",
            "improvement_vs_broadcast_pct",
            "input_rows",
            "eligible_rows",
            "excluded_rows",
        )
    )
    predictions = scored.select(
        "mmsi",
        "horizon_hours",
        "prediction_time",
        "actual_arrival",
        "broadcast_eta",
        "delay_minutes",
        "predicted_delay_minutes",
        "error_minutes",
        "absolute_error_minutes",
    ).withColumn("model_variant", F.lit(variant))
    return metrics, predictions


def compare_eta_models(
    samples: DataFrame,
    *,
    test_fraction: float = 0.2,
    seed: int = 42,
    max_iter: int = 50,
    max_depth: int = 5,
) -> EtaComparison:
    """Train and compare otherwise-identical ETA models on the same paired cohort.

    `delay_minutes` is actual port-zone entry minus the broadcast ETA. Each model predicts that
    delay, so the broadcast ETA is also reported as a zero-delay baseline.
    """
    if max_iter < 1 or max_depth < 1:
        raise ValueError("max_iter and max_depth must be positive")

    input_rows = samples.count()
    paired = prepare_paired_samples(samples)
    eligible_rows = paired.count()
    if eligible_rows == 0:
        raise ValueError(
            "No paired rows remain: provide valid arrival/ETA labels and forecasts "
            "available at prediction time"
        )

    train, test, cutoff_day = chronological_split(paired, test_fraction)
    results: list[DataFrame] = []
    predictions: list[DataFrame] = []
    variants = (
        ("no_weather", ()),
        ("with_weather", WEATHER_FEATURES),
    )
    for variant, weather_features in variants:
        model = _pipeline(
            weather_features,
            seed=seed,
            max_iter=max_iter,
            max_depth=max_depth,
        ).fit(train)
        metric_rows, prediction_rows = _score(
            model,
            train,
            test,
            variant=variant,
            cutoff_day=cutoff_day,
            input_rows=input_rows,
            eligible_rows=eligible_rows,
        )
        results.append(metric_rows)
        predictions.append(prediction_rows)

    return EtaComparison(
        metrics=results[0].unionByName(results[1]).orderBy("horizon_hours", "model_variant"),
        predictions=predictions[0].unionByName(predictions[1]),
        cutoff_day=cutoff_day,
        input_rows=input_rows,
        eligible_rows=eligible_rows,
    )
