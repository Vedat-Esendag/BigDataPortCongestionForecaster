"""F6/F7 groundwork: build the ETA training table from the standardized lake zone.

Reads  /lake/standardized/ais_positions/source=<source>  (and its quarantine, for ETAs only)
Writes /lake/curated/eta_training/month=<yyyy-MM>/  Parquet, common.eta_dataset.OUTPUT_COLUMNS

Arrivals are the visits of common.visits (the same visits the dashboard shows), so a ship that
comes back counts again; eta_dataset.arrivals_from_visits says which visits are left out. The
visits read only the days given, so a ship already inside on the first day is left out, and a
stay is not joined across a gap in the days. The days come either from the
October day list (--days-file, source portarea) or from a range (--from/--to, source dma, or
dma_history for the wider history box).
Months that are written are replaced completely; other months stay.

At the end it prints how far the two baselines are off, per lead bucket: the numbers a model has
to beat. Details: docs/eta-model.md.
"""

from __future__ import annotations

import argparse
from datetime import date, timedelta

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common import esbjerg_r1 as r1
from common import eta_dataset as eta
from common import visits as V
from common import weather as wx
from common.config import get_port, lake_path, load_ports


def days_between(start: str, end: str) -> list[str]:
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if last < first:
        raise ValueError(f"--to {end} is before --from {start}")
    return [(first + timedelta(days=n)).isoformat() for n in range((last - first).days + 1)]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--source", choices=("portarea", "dma", "dma_history"), default="portarea")
    p.add_argument("--days-file", help="year_comparison.json (source portarea)")
    p.add_argument("--blocks", type=int, nargs="*", help="only these blocks of the day list")
    p.add_argument("--from", dest="start", help="first day, yyyy-MM-dd (instead of --days-file)")
    p.add_argument("--to", dest="end", help="last day, yyyy-MM-dd")
    p.add_argument("--port", default="dkebj")
    p.add_argument("--every-minutes", type=int, default=eta.DEFAULT_EVERY_MINUTES)
    p.add_argument("--max-lead-hours", type=int, default=eta.DEFAULT_MAX_LEAD_HOURS)
    p.add_argument("--output", default=lake_path("curated", "eta_training"))
    p.add_argument(
        "--weather-dir",
        help="folder with Open-Meteo wind.json and waves.json (common/weather.py); "
        "without it the weather columns are null",
    )
    args = p.parse_args()

    if args.start and args.end:
        days = days_between(args.start, args.end)
    elif args.days_file:
        days = r1.select_days(args.days_file, args.blocks)
    else:
        p.error("give --from and --to, or --days-file")

    spark = SparkSession.builder.appName("build-eta-dataset").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    port = get_port(load_ports(), args.port)
    print(f"[eta] source {args.source}, {len(days)} days {days[0]}..{days[-1]}, port {port.id}")

    std = r1.read_lake(spark, r1.standardized_path(args.source)).where(F.col("day").isin(days))
    quar = r1.read_lake(spark, r1.quarantine_path(args.source), r1.QUARANTINE_SCHEMA).where(
        F.col("day").isin(days)
    )
    positions = r1.class_a_thinned(std, days).persist(StorageLevel.MEMORY_AND_DISK)
    visits = V.find_visits(std, days).persist(StorageLevel.MEMORY_AND_DISK)
    arrivals = eta.arrivals_from_visits(visits).persist()
    print(f"[eta] visits {visits.count():,}, used as arrivals {arrivals.count():,}")
    etas = r1.eta_messages(std.unionByName(quar.drop("reject_reason")), days)
    weather = None
    if args.weather_dir:
        base = args.weather_dir.rstrip("/")
        weather = wx.read_open_meteo(spark, f"{base}/wind.json", f"{base}/waves.json")

    table = eta.build(
        positions,
        arrivals,
        etas,
        port,
        every_minutes=args.every_minutes,
        max_lead_hours=args.max_lead_hours,
        weather=weather,
    ).persist(StorageLevel.MEMORY_AND_DISK)

    n_arrivals = arrivals.count()
    n_rows = table.count()
    with_eta = table.where(F.col("eta_broadcast").isNotNull()).count()
    print(f"[eta] arrivals {n_arrivals:,}, snapshots {n_rows:,}, with a broadcast ETA {with_eta:,}")
    if n_rows == 0:
        print("[eta] nothing to write")
        return

    table.write.mode("overwrite").partitionBy("month").parquet(args.output)
    print(f"[eta] wrote {args.output}")

    print("[eta] baseline errors in minutes (lead_bucket null = all snapshots):")
    for row in eta.baseline_errors(table).collect():
        bucket = "all" if row["lead_bucket"] is None else row["lead_bucket"]
        print(
            f"[eta]   {row['prediction']:<30} bucket {bucket!s:>4}  n {row['n']:>8,}"
            f"  MAE {row['mae_min']:>9.1f}  median {row['median_ae_min']:>9.1f}"
        )
    if weather is not None:
        with_wx = table.where(F.col("wave_height_m").isNotNull()).count()
        print(f"[eta] snapshots with weather {with_wx:,} of {n_rows:,}")
        print("[eta] medians per wave height at the snapshot, minutes:")
        for row in wx.delay_by_waves(table).collect():
            print(
                f"[eta]   {row['waves']:<9} arrivals {row['arrivals']:>6,}"
                f"  crew ETA late by {row['crew_eta_late_min']!s:>7}"
                f"  slower than distance/speed by {row['slower_than_distance_speed_min']!s:>7}"
            )
    spark.stop()


if __name__ == "__main__":
    main()
