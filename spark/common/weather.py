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

import itertools
from collections.abc import Sequence

from pyspark.sql import Column, DataFrame, SparkSession, Window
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
# Wind buckets, in knots, on the Beaufort steps: under 11 kn is at most a gentle breeze (force 0
# to 3), then force 4, 5, 6 and 7 one by one, and 34 kn and up is a gale (force 8+).
WIND_EDGES = (0.0, 11.0, 17.0, 22.0, 28.0, 34.0)
# A bucket with fewer arrivals than this is marked small_n: its numbers are a hint, not a finding.
SMALL_N = 30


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


def bucket_labels(edges: Sequence[float], unit: str) -> list[str]:
    """['0-1 m', '1-1.5 m', ..., '3+ m'] for the lower edges (0, 1, 1.5, 2, 3) and unit 'm'."""
    labels = [f"{lo:g}-{hi:g} {unit}" for lo, hi in itertools.pairwise(edges)]
    return [*labels, f"{edges[-1]:g}+ {unit}"]


def bucket(value: Column, edges: Sequence[float], unit: str) -> Column:
    """The bucket_labels label `value` falls in (null stays null, below the first edge is null)."""
    labels = bucket_labels(edges, unit)
    expr = F.when(value >= edges[-1], F.lit(labels[-1]))
    for lo, label in zip(reversed(edges[:-1]), reversed(labels[:-1]), strict=True):
        expr = expr.when(value >= lo, F.lit(label))
    return expr


def wave_bucket(height: Column) -> Column:
    """'0-1 m', '1-1.5 m', ... '3+ m' (null stays null)."""
    return bucket(height, WAVE_EDGES, "m")


def wind_bucket(speed: Column) -> Column:
    """'0-11 kn', '11-17 kn', ... '34+ kn' (null stays null)."""
    return bucket(speed, WIND_EDGES, "kn")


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


def delay_per_arrival(
    df: DataFrame,
    *,
    lead_min: float = 0.0,
    within_min: float = 60.0,
    eta_window_min: float = 4320.0,
) -> DataFrame:
    """One row per arrival: the snapshot that says what the crew expected, with its weather.

    df is the ETA training table (common.eta_dataset.OUTPUT_COLUMNS), which has many snapshots
    per arrival. Counting snapshots would count a long approach 90 times, so each arrival gives
    one row: the snapshot nearest the arrival that
      - is at least `lead_min` and less than `lead_min + within_min` minutes before the arrival
        (lead_min 0: at harbour entry, as the dashboard's crew ETA figures),
      - has a crew ETA at most `eta_window_min` away from the snapshot time, before or after.
        Further away it is left over from another voyage or mistyped (DMA dates some into the
        next year). An ETA that has just passed stays in: that ship is late, which is the point.
      - has all the weather features.
    `delay_minutes` is arrival minus crew ETA: positive, the ship reached the harbour after the
    time the crew sent; negative, before it. The weather is that snapshot's (with_weather).
    """
    usable = (
        F.col("delay_minutes").isNotNull()
        & (F.abs(F.col("broadcast_minutes_to_arrival")) <= F.lit(float(eta_window_min)))
        & (F.col("minutes_to_arrival") >= F.lit(float(lead_min)))
        & (F.col("minutes_to_arrival") < F.lit(float(lead_min + within_min)))
    )
    for c in WEATHER_FEATURES:
        usable = usable & F.col(c).isNotNull()
    nearest = Window.partitionBy("mmsi", "arrival").orderBy(
        F.col("minutes_to_arrival").asc(), F.col("snapshot_ts").desc()
    )
    return (
        df.where(usable).withColumn("_k", F.row_number().over(nearest)).where("_k = 1").drop("_k")
    )


def delay_by_bucket(
    arrivals: DataFrame, column: str, edges: Sequence[float], unit: str
) -> list[dict]:
    """delay_minutes per bucket of `column`: n, ships, mean, median and p90, in bucket order.

    arrivals: delay_per_arrival's rows (one per arrival). Every bucket is listed; an empty one
    has n 0 and null figures. small_n marks a bucket with fewer than SMALL_N arrivals. The mean
    moves a lot with a few very late ships, so read it next to the median.
    """
    found = {
        r["bucket"]: r
        for r in arrivals.withColumn("bucket", bucket(F.col(column), edges, unit))
        .where(F.col("bucket").isNotNull())
        .groupBy("bucket")
        .agg(
            F.count("*").alias("n"),
            F.count_distinct("mmsi").alias("ships"),
            F.avg("delay_minutes").alias("mean_delay_min"),
            F.percentile("delay_minutes", F.lit(0.5)).alias("median_delay_min"),
            F.percentile("delay_minutes", F.lit(0.9)).alias("p90_delay_min"),
        )
        .collect()
    }
    rows = []
    for label in bucket_labels(edges, unit):
        r = found.get(label)
        n = r["n"] if r else 0
        rows.append(
            {
                "bucket": label,
                "n": n,
                "ships": r["ships"] if r else 0,
                "mean_delay_min": round(r["mean_delay_min"], 1) if r else None,
                "median_delay_min": round(r["median_delay_min"], 1) if r else None,
                "p90_delay_min": round(r["p90_delay_min"], 1) if r else None,
                "small_n": n < SMALL_N,
            }
        )
    return rows
