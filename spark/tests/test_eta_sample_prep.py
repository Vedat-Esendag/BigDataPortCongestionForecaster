from __future__ import annotations

from pyspark.sql import functions as F

from training.eta_comparison import compare_eta_models
from training.eta_sample_prep import make_synthetic_eta_sources, prepare_eta_samples


def test_synthetic_preparation_is_point_in_time_and_comparison_ready(spark):
    sources = make_synthetic_eta_sources(spark, arrival_count=12)

    samples = prepare_eta_samples(
        sources.positions,
        sources.static,
        sources.arrivals,
        sources.weather,
    ).cache()
    try:
        assert samples.count() == 24
        assert samples.groupBy("actual_arrival").count().count() == 12
        assert (
            samples.groupBy("mmsi", "port", "actual_arrival", "horizon_hours")
            .count()
            .where(F.col("count") != 1)
            .count()
            == 0
        )
        assert samples.where(F.col("sog_mean_30min") >= 99).count() == 0
        assert samples.where(F.col("ship_type") == "FutureType").count() == 0
        assert samples.where(F.col("weather_issue_time") > F.col("prediction_time")).count() == 0
        assert samples.where(F.col("wind_speed_kn") >= 90).count() == 0
        assert (
            samples.where(
                F.abs(F.unix_micros("weather_valid_time") - F.unix_micros("broadcast_eta"))
                > 3_600_000_000
            ).count()
            == 0
        )
        assert samples.where(F.col("actual_arrival") <= F.col("prediction_time")).count() == 0

        result = compare_eta_models(samples, max_iter=3, max_depth=2)

        assert {row.model_variant for row in result.metrics.collect()} == {
            "no_weather",
            "with_weather",
        }
    finally:
        samples.unpersist()
