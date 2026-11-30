"""Standardized AIS positions + hourly weather -> one row per port call, with the weather it met.

    in   /lake/standardized/ais_positions/source=<source>/day=<day>/   clean_dma.py
         /lake/standardized/weather/port=<port>/                       load_weather.py
    out  /lake/curated/port_calls/port=<port>/                         Parquet, see below

The definitions (zones, stopped, stays, visits) are in common/visits.py. Each call gets the
weather at the hour it entered the port area (`enter_*`) and the worst weather while it was in
the area before berthing (`max_*`), because a ship waiting at anchor for 20 hours meets more than
the weather of its first hour.

Example:  spark-submit jobs/port_calls.py --from 2025-09-01 --to 2025-09-30
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.config import get_port, lake_path, load_ports
from common.visits import port_calls

MAX_EXPOSURE_HOURS = 72  # longer stays are capped when looking for the worst weather


def add_weather(calls: DataFrame, weather: DataFrame) -> DataFrame:
    w = weather.select("hour", "wind_speed_kn", "wind_gust_kn", "wave_height_m", "wave_period_s")
    at_entry = calls.join(
        w.select(*(F.col(c).alias(f"enter_{c}") if c != "hour" else F.col(c) for c in w.columns)),
        F.date_trunc("hour", calls["enter_time"]) == F.col("hour"),
        "left",
    ).drop("hour")
    end = F.coalesce("berth_time", "exit_time")
    hours = (
        calls.select(
            "mmsi",
            "visit",
            F.explode(
                F.sequence(
                    F.date_trunc("hour", "enter_time"),
                    F.least(
                        F.date_trunc("hour", end),
                        F.date_trunc("hour", "enter_time")
                        + F.expr(f"INTERVAL {MAX_EXPOSURE_HOURS} hours"),
                    ),
                    F.expr("INTERVAL 1 hour"),
                )
            ).alias("hour"),
        )
        .join(w, "hour")
        .groupBy("mmsi", "visit")
        .agg(
            F.max("wind_speed_kn").alias("max_wind_speed_kn"),
            F.max("wind_gust_kn").alias("max_wind_gust_kn"),
            F.max("wave_height_m").alias("max_wave_height_m"),
        )
    )
    return at_entry.join(hours, ["mmsi", "visit"], "left")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--from", dest="start", required=True, help="first day, yyyy-mm-dd")
    p.add_argument("--to", dest="end", help="last day, inclusive, default --from")
    p.add_argument("--port", default="dkebj")
    p.add_argument("--source", default="dma", help="ais_positions source partition")
    args = p.parse_args()
    end = args.end or args.start

    spark = SparkSession.builder.appName("port-calls").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    port = get_port(load_ports(), args.port)

    positions = spark.read.parquet(
        lake_path("standardized", f"ais_positions/source={args.source}")
    ).where(F.col("day").between(args.start, end))
    weather = spark.read.parquet(lake_path("standardized", f"weather/port={port.id}"))

    calls = add_weather(port_calls(positions, port), weather)
    out = lake_path("curated", f"port_calls/port={port.id}")
    calls.drop("port").repartition(1).sortWithinPartitions("enter_time").write.mode(
        "overwrite"
    ).parquet(out)

    got = spark.read.parquet(out)
    print(f"[port-calls] {args.start}..{end} {got.count()} visits -> {out}", flush=True)
    got.groupBy("ship_group", "outcome").count().orderBy("ship_group", "outcome").show(50, False)
    spark.stop()


if __name__ == "__main__":
    main()
