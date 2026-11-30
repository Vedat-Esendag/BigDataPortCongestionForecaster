"""Port calls + weather -> the insight tables the analysis page and the report use.

    in   /lake/curated/port_calls/port=<port>/            jobs/port_calls.py
         /lake/standardized/weather/port=<port>/          jobs/load_weather.py
    out  /lake/curated/insights/<name>/port=<port>/       Parquet, one folder per insight

Insights (each one answers a planner's question):

    eta_trust        "Can I trust the ETA the ship sends?" Error of the ship's own ETA against a
                     plain distance / speed estimate made at the same moment, per wave bucket.
    arrival_weather  "Do ships take longer to come in, or wait, in bad weather?" Time from
                     entering the port area to the quay, share that waited at anchor, per bucket.
    service_days     "Will the wind farm boats go out tomorrow?" Per day: how many offshore
                     service vessels were in port and how many sailed, with that day's waves.
    service_window   The same per wave bucket: the share of service vessels that sail. With the
                     48-hour wave forecast this turns into a forecast of busy and quiet days.

Only finished, uncut calls are used: a call cut by the start or end of the data has a wrong
entry or berthing time.
"""

from __future__ import annotations

import argparse

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from common.config import lake_path
from common.visits import MAX_APPROACH_MIN
from common.weather import WAVE_EDGES, WIND_EDGES, bucket

DAY_HOURS = (6, 18)  # crew transfer vessels work in daylight; weather outside it matters less


def finished_arrivals(calls: DataFrame, group: str = "merchant") -> DataFrame:
    return calls.where(
        (F.col("ship_group") == group)
        & (F.col("outcome") == "berthed")
        & ~F.col("cut_at_start")
        & F.col("approach_min").between(0, MAX_APPROACH_MIN)
    )


def _stats(value: str, prefix: str) -> list[Column]:
    v = F.col(value)
    return [
        F.round(F.avg(v), 1).alias(f"{prefix}_mean"),
        F.round(F.percentile_approx(v, 0.5, 1000), 1).alias(f"{prefix}_median"),
        F.round(F.percentile_approx(v, 0.9, 1000), 1).alias(f"{prefix}_p90"),
    ]


def eta_trust(calls: DataFrame) -> DataFrame:
    """Absolute error in minutes: the ship's ETA versus distance / speed, per wave bucket."""
    a = (
        finished_arrivals(calls)
        .where(F.col("eta_broadcast").isNotNull() & F.col("baseline_eta").isNotNull())
        .withColumn("ship_abs_min", F.abs("eta_error_min"))
        .withColumn("baseline_abs_min", F.abs("baseline_error_min"))
        .withColumn("wave_bucket", bucket(F.col("enter_wave_height_m"), WAVE_EDGES, "m"))
    )
    by_bucket = a.groupBy("wave_bucket")
    total = a.groupBy(F.lit("all").alias("wave_bucket"))
    cols = [
        F.count("*").alias("n_arrivals"),
        *_stats("ship_abs_min", "ship_eta_abs_err_min"),
        *_stats("baseline_abs_min", "baseline_abs_err_min"),
        F.round(F.avg(F.when(F.col("ship_abs_min") <= 60, 1).otherwise(0)) * 100, 1).alias(
            "ship_eta_within_1h_pct"
        ),
        F.round(F.avg(F.when(F.col("baseline_abs_min") <= 60, 1).otherwise(0)) * 100, 1).alias(
            "baseline_within_1h_pct"
        ),
    ]
    return by_bucket.agg(*cols).unionByName(total.agg(*cols))


def arrival_weather(calls: DataFrame) -> DataFrame:
    """Per weather variable and bucket: approach time, share that waited, wait length."""
    a = finished_arrivals(calls).withColumn("waited", F.col("wait_min") > 0)
    parts = []
    for variable, col, edges, unit in (
        ("wave_height_m", "max_wave_height_m", WAVE_EDGES, "m"),
        ("wind_speed_kn", "max_wind_speed_kn", WIND_EDGES, "kn"),
    ):
        parts.append(
            a.withColumn("weather_variable", F.lit(variable))
            .withColumn("bucket", bucket(F.col(col), edges, unit))
            .groupBy("weather_variable", "bucket")
            .agg(
                F.count("*").alias("n_arrivals"),
                *_stats("approach_min", "approach_min"),
                F.round(F.avg(F.col("waited").cast("int")) * 100, 1).alias("waited_pct"),
                F.round(F.avg(F.when(F.col("waited"), F.col("wait_min"))), 1).alias(
                    "wait_min_mean_if_waited"
                ),
            )
        )
    return parts[0].unionByName(parts[1])


def service_days(calls: DataFrame, weather: DataFrame) -> DataFrame:
    """Per day: offshore service vessels in port, how many sailed out, and the day's weather.

    A vessel "sailed" on a day when one of its visits ended (it left the port area) that day,
    in daylight, and the visit was not cut by the end of the data.
    """
    s = calls.where(F.col("ship_group") == "offshore_service")
    present = s.select(
        "mmsi",
        F.explode(F.sequence(F.to_date("enter_time"), F.to_date("exit_time"))).alias("date"),
    ).distinct()
    sailed = (
        s.where(~F.col("cut_at_end") & F.hour("exit_time").between(*DAY_HOURS))
        .select("mmsi", F.to_date("exit_time").alias("date"))
        .distinct()
    )
    per_day = (
        present.groupBy("date")
        .agg(F.countDistinct("mmsi").alias("vessels_in_port"))
        .join(
            sailed.groupBy("date").agg(F.countDistinct("mmsi").alias("vessels_sailed")),
            "date",
            "left",
        )
    )
    daylight = (
        weather.where(F.hour("hour").between(*DAY_HOURS))
        .groupBy(F.to_date("hour").alias("date"))
        .agg(
            F.round(F.max("wave_height_m"), 2).alias("max_wave_height_m"),
            F.round(F.avg("wind_speed_kn"), 1).alias("mean_wind_speed_kn"),
            F.round(F.max("wind_gust_kn"), 1).alias("max_wind_gust_kn"),
        )
    )
    return (
        per_day.fillna(0, ["vessels_sailed"])
        .withColumn(
            "sailed_pct", F.round(F.col("vessels_sailed") / F.col("vessels_in_port") * 100, 1)
        )
        .join(daylight, "date", "left")
    )


def service_window(days: DataFrame, first_day: str, last_day: str) -> DataFrame:
    """Share of service vessels that sail, per daylight wave bucket. Edge days are left out:
    a day cut by the data start or end undercounts the vessels that sailed."""
    full = days.where((F.col("date") > F.lit(first_day)) & (F.col("date") < F.lit(last_day)))
    return (
        full.withColumn("wave_bucket", bucket(F.col("max_wave_height_m"), WAVE_EDGES, "m"))
        .groupBy("wave_bucket")
        .agg(
            F.count("*").alias("n_days"),
            F.round(F.avg("vessels_in_port"), 1).alias("vessels_in_port_mean"),
            F.round(F.avg("vessels_sailed"), 1).alias("vessels_sailed_mean"),
            F.round(F.sum("vessels_sailed") / F.sum("vessels_in_port") * 100, 1).alias(
                "sailed_pct"
            ),
        )
    )


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--port", default="dkebj")
    args = p.parse_args()

    spark = SparkSession.builder.appName("port-insights").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    calls = spark.read.parquet(lake_path("curated", f"port_calls/port={args.port}")).cache()
    weather = spark.read.parquet(lake_path("standardized", f"weather/port={args.port}"))
    first_day, last_day = calls.agg(
        F.min(F.to_date("enter_time")), F.max(F.to_date("exit_time"))
    ).first()
    days = service_days(calls, weather).cache()
    results = {
        "eta_trust": eta_trust(calls),
        "arrival_weather": arrival_weather(calls),
        "service_days": days,
        "service_window": service_window(days, str(first_day), str(last_day)),
    }
    for name, df in results.items():
        out = lake_path("curated", f"insights/{name}/port={args.port}")
        df.repartition(1).write.mode("overwrite").parquet(out)
        print(f"[port-insights] {name} -> {out}", flush=True)
        spark.read.parquet(out).orderBy(*df.columns[:2]).show(60, False)
    spark.stop()


if __name__ == "__main__":
    main()
