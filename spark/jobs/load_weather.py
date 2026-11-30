"""Open-Meteo JSON (landing) -> hourly weather table (standardized), one row per UTC hour.

    in   /lake/landing/weather/<port>/wind.json      archive API, see scripts/download_weather.sh
         /lake/landing/weather/<port>/waves.json     marine API
    out  /lake/standardized/weather/port=<port>/     Parquet: hour, wind_*, wave_*

Run again after a new download: the output for the port is replaced.
"""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession

from common.config import lake_path
from common.weather import read_open_meteo


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--port", default="dkebj")
    p.add_argument("--landing", default=lake_path("landing", "weather"))
    args = p.parse_args()

    spark = SparkSession.builder.appName("load-weather").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    base = f"{args.landing}/{args.port}"
    hourly = read_open_meteo(spark, f"{base}/wind.json", f"{base}/waves.json", args.port)
    out = lake_path("standardized", f"weather/port={args.port}")
    hourly.drop("port").repartition(1).sortWithinPartitions("hour").write.mode("overwrite").parquet(
        out
    )
    got = spark.read.parquet(out)
    first, last, n = got.selectExpr("min(hour)", "max(hour)", "count(*)").first()
    missing_waves = got.where("wave_height_m IS NULL").count()
    print(
        f"[load-weather] {args.port} {n} hours {first} .. {last}, "
        f"{missing_waves} hours without waves -> {out}",
        flush=True,
    )
    spark.stop()


if __name__ == "__main__":
    main()
