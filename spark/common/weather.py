"""Hourly weather at a port from Open-Meteo JSON files, and the buckets the analysis uses.

Open-Meteo answers with one JSON object per request: `hourly.time` plus one array per variable.
The wind file comes from the archive API (archive-api.open-meteo.com) and the waves file from
the marine API (marine-api.open-meteo.com); see scripts/download_weather.sh. Both are asked for
in GMT, so `time` is UTC like the AIS data.

Attribution: weather data by Open-Meteo.com (CC BY 4.0).
"""

from __future__ import annotations

from itertools import pairwise

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

# Open-Meteo variable -> our column name
WIND_VARS = {
    "wind_speed_10m": "wind_speed_kn",
    "wind_direction_10m": "wind_dir_deg",
    "wind_gusts_10m": "wind_gust_kn",
}
WAVE_VARS = {
    "wave_height": "wave_height_m",
    "wave_direction": "wave_dir_deg",
    "wave_period": "wave_period_s",
}

# Bucket edges. Waves: below 1 m is calm for ships of this size; crew transfer vessels to the
# wind farms usually stop near 1.5 m. Wind in knots, close to the Beaufort steps 4, 5-6, 7, 8+.
WAVE_EDGES = (0.0, 0.5, 1.0, 1.5, 2.0, 3.0)
WIND_EDGES = (0.0, 10.0, 16.0, 22.0, 28.0, 34.0)


def _hourly(spark: SparkSession, path: str, variables: dict[str, str]) -> DataFrame:
    raw = spark.read.option("multiLine", "true").json(path)
    arrays = [F.col("hourly.time").alias("time")] + [
        F.col(f"hourly.{src}").alias(dst) for src, dst in variables.items()
    ]
    zipped = raw.select(F.explode(F.arrays_zip(*arrays)).alias("h"))
    return zipped.select(
        F.to_timestamp(F.col("h.time"), "yyyy-MM-dd'T'HH:mm").alias("hour"),
        *(F.col(f"h.{dst}").cast("double").alias(dst) for dst in variables.values()),
    ).dropDuplicates(["hour"])


def read_open_meteo(spark: SparkSession, wind_path: str, waves_path: str, port: str) -> DataFrame:
    """One row per UTC hour: wind and waves side by side, plus `port`."""
    wind = _hourly(spark, wind_path, WIND_VARS)
    waves = _hourly(spark, waves_path, WAVE_VARS)
    return wind.join(waves, "hour", "full").withColumn("port", F.lit(port))


def bucket(value: Column, edges: tuple[float, ...], unit: str) -> Column:
    """Label like '1.0-1.5 m' or '28+ kn'. Labels sort in the right order as text up to 9."""
    label = F.lit(None).cast("string")
    for lo, hi in pairwise(edges):
        label = F.when((value >= lo) & (value < hi), f"{lo:g}-{hi:g} {unit}").otherwise(label)
    return F.when(value >= edges[-1], f"{edges[-1]:g}+ {unit}").otherwise(label)
