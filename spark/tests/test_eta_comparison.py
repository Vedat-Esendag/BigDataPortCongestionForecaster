from __future__ import annotations

from datetime import datetime, timedelta

import pytest
from pyspark.sql import Row, Window
from pyspark.sql import functions as F

from training.eta_comparison import (
    chronological_split,
    compare_eta_models,
    prepare_paired_samples,
)


def _samples(spark, days: int = 10):
    rows = []
    start = datetime(2026, 1, 1, 8)
    for day in range(days):
        for index, horizon in enumerate((24, 48, 24, 48, 24, 48)):
            prediction_time = start + timedelta(days=day, minutes=index)
            actual_arrival = prediction_time + timedelta(hours=horizon)
            broadcast_eta = actual_arrival + timedelta(minutes=(index - 2) * 20)
            rows.append(
                Row(
                    mmsi=219000000 + day * 10 + index,
                    horizon_hours=horizon,
                    prediction_time=prediction_time,
                    actual_arrival=actual_arrival,
                    broadcast_eta=broadcast_eta,
                    weather_issue_time=prediction_time - timedelta(minutes=30),
                    weather_valid_time=broadcast_eta.replace(minute=0, second=0, microsecond=0),
                    distance_to_port_nm=float(20 - index),
                    sog_mean_30min=float(6 + index),
                    hours_to_broadcast_eta=float(horizon),
                    length_m=float(100 + index),
                    draught_m=float(8 + index / 10),
                    hour_of_day=float(prediction_time.hour),
                    day_of_week=float(prediction_time.weekday()),
                    ship_type="Cargo" if index % 2 == 0 else "Tanker",
                    wind_speed_kn=float(5 + day + index),
                    wave_height_m=float(0.5 + day / 10 + index / 10),
                )
            )
    return spark.createDataFrame(rows)


def test_paired_samples_reject_future_forecasts_and_misaligned_valid_times(spark):
    samples = _samples(spark).withColumn(
        "_row",
        F.row_number().over(Window.orderBy("mmsi")),
    )
    samples = samples.withColumn(
        "weather_issue_time",
        F.when(
            F.col("_row") == 1,
            F.col("prediction_time") + F.expr("INTERVAL 1 HOUR"),
        ).otherwise(F.col("weather_issue_time")),
    ).withColumn(
        "weather_valid_time",
        F.when(
            F.col("_row") == 2,
            F.col("broadcast_eta") + F.expr("INTERVAL 2 HOURS"),
        ).otherwise(F.col("weather_valid_time")),
    )

    paired = prepare_paired_samples(samples)

    assert paired.count() == samples.count() - 2
    assert paired.where(F.col("delay_minutes").isNull()).count() == 0


def test_chronological_split_holds_out_later_arrival_dates(spark):
    paired = prepare_paired_samples(_samples(spark))

    train, test, cutoff_day = chronological_split(paired, test_fraction=0.2)

    assert train.select(F.max(F.to_date("actual_arrival"))).first()[0] < cutoff_day
    assert test.select(F.min(F.to_date("actual_arrival"))).first()[0] == cutoff_day


def test_paired_models_score_the_same_test_cohort_and_report_broadcast_baseline(spark):
    result = compare_eta_models(_samples(spark), max_iter=3, max_depth=2)
    metrics = result.metrics.collect()
    predictions = result.predictions

    assert {row.model_variant for row in metrics} == {"no_weather", "with_weather"}
    assert {row.horizon_hours for row in metrics} == {24, 48}
    for horizon in (24, 48):
        variants = [row for row in metrics if row.horizon_hours == horizon]
        assert len(variants) == 2
        assert variants[0].n_test == variants[1].n_test
        assert variants[0].broadcast_mae_minutes == pytest.approx(variants[1].broadcast_mae_minutes)
        assert variants[0].mae_minutes >= 0
        assert variants[1].mae_minutes >= 0
    no_weather_test_rows = sum(row.n_test for row in metrics if row.model_variant == "no_weather")
    assert predictions.count() == 2 * no_weather_test_rows
