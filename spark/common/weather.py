"""Hourly weather at a port from Open-Meteo history files, joined to the ETA snapshots.

The two files are what the Open-Meteo APIs answer, asked for in GMT so `time` is UTC like AIS:

    wind.json   archive-api.open-meteo.com/v1/archive  wind_speed_10m, wind_direction_10m,
                wind_gusts_10m (wind_speed_unit=kn)
    waves.json  marine-api.open-meteo.com/v1/marine     wave_height, wave_direction, wave_period

Each is one JSON object with `hourly.time` and one array per variable. The point is the
`weather.open_meteo` entry of config/ports.yaml.

A snapshot gets the hour that started at or before it (date_trunc), so it never sees a later
hour. This is weather that happened (reanalysis), not a forecast the live system would have had,
so a model that uses it shows whether weather explains delays; it is not yet proof that a live
prediction from forecasts improves. docs/eta-model.md.

Weather data by Open-Meteo.com, CC BY 4.0.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

# Open-Meteo variable -> our column name
WIND_VARS = {
    "wind_speed_10m": "wind_speed_kn",
    "wind_gusts_10m": "wind_gust_kn",
    "wind_direction_10m": "wind_dir_deg",
}
WAVE_VARS = {
    "wave_height": "wave_height_m",
    "wave_period": "wave_period_s",
    "wave_direction": "wave_dir_deg",
}
# What the model gets. Directions are left out: a degree value is circular (359 is next to 1)
# and the trees would need it split into sine and cosine first. TODO(F7): try that.
WEATHER_FEATURES: list[str] = ["wind_speed_kn", "wind_gust_kn", "wave_height_m", "wave_period_s"]

# Wave buckets for the delay table. Below 1 m is calm for ships of this size; crew transfer
# vessels to the wind farms usually stop near 1.5 m.
WAVE_EDGES = (0.0, 1.0, 1.5, 2.0, 3.0)


def _hourly(spark: SparkSession, path: str, variables: dict[str, str]) -> DataFrame:
    raw = spark.read.option("multiLine", "true").json(path)
    names = ["time", *variables]
    zipped = F.arrays_zip(*(F.col(f"hourly.{n}").alias(n) for n in names))
    rows = raw.select(F.explode(zipped).alias("h"))
    return rows.select(
        F.to_timestamp(F.col("h.time"), "yyyy-MM-dd'T'HH:mm").alias("hour"),
        *(F.col(f"h.{src}").cast("double").alias(dst) for src, dst in variables.items()),
    )


def read_open_meteo(spark: SparkSession, wind_path: str, waves_path: str) -> DataFrame:
    """One row per UTC hour: `hour` plus the wind and wave columns."""
    wind = _hourly(spark, wind_path, WIND_VARS)
    waves = _hourly(spark, waves_path, WAVE_VARS)
    return wind.join(waves, "hour", "full_outer")


def with_weather(df: DataFrame, weather: DataFrame, ts: str = "snapshot_ts") -> DataFrame:
    """Add WEATHER_FEATURES from the hour that started at or before `ts` (null when missing)."""
    hourly = weather.select(F.col("hour").alias("_hour"), *WEATHER_FEATURES)
    out = df.withColumn("_hour", F.date_trunc("hour", F.col(ts))).join(
        F.broadcast(hourly), "_hour", "left"
    )
    return out.drop("_hour")


def without_weather(df: DataFrame) -> DataFrame:
    """The same columns as with_weather, all null, so the table keeps one schema."""
    for c in WEATHER_FEATURES:
        df = df.withColumn(c, F.lit(None).cast("double"))
    return df


def wave_bucket(height: Column) -> Column:
    """'0-1 m', '1-1.5 m', ... '3+ m' (null stays null)."""
    edges = WAVE_EDGES
    expr = F.when(height >= edges[-1], F.lit(f"{edges[-1]:g}+ m"))
    for lo, hi in zip(reversed(edges[:-1]), reversed(edges[1:]), strict=True):
        expr = expr.when(height >= lo, F.lit(f"{lo:g}-{hi:g} m"))
    return expr


def delay_by_waves(df: DataFrame) -> DataFrame:
    """How arrivals compare with the two simple guesses, per wave bucket at the snapshot.

    `crew_eta_late_min` is arrival minus the crew's ETA (positive = later than the crew said).
    `slower_than_distance_speed_min` is how much longer the ship took than distance / speed.
    Medians, so a few extreme ETAs don't decide the picture.
    """

    def med(c: Column, name: str) -> Column:
        return F.percentile_approx(c, 0.5, 10000).alias(name)

    return (
        df.where(F.col("wave_height_m").isNotNull())
        .withColumn("waves", wave_bucket(F.col("wave_height_m")))
        .groupBy("waves")
        .agg(
            F.count("*").alias("snapshots"),
            F.count_distinct("mmsi", "arrival").alias("arrivals"),
            med(F.col("delay_minutes"), "crew_eta_late_min"),
            med(
                F.col("minutes_to_arrival") - F.col("distance_speed_minutes"),
                "slower_than_distance_speed_min",
            ),
        )
        .orderBy("waves")
    )
