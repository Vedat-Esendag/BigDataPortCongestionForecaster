"""F6/F7 groundwork: build the ETA training table from the standardized lake zone.

Reads  /lake/standardized/ais_positions/source=<source>  (and its quarantine, for ETAs only)
Writes /lake/curated/eta_training/month=<yyyy-MM>/  Parquet, common.eta_dataset.OUTPUT_COLUMNS

Arrivals are the visits of common.visits (the same visits the dashboard shows), so a ship that
comes back counts again; eta_dataset.arrivals_from_visits says which visits are left out. The
visits read only the days given, so a ship already inside on the first day is left out, and a
stay is not joined across a gap in the days. The days come either from the
October day list (--days-file, source portarea) or from a range (--from/--to, source dma, or
dma_history for the wider history box, or the name of a rebuilt copy of either, #77).
--visits-source dma takes the visits from the port box while the positions come from the
history box: the same arrivals as the dashboard, seen earlier.
Positions, visits and ETAs are also read from the days just before (days_with_margin), so an
arrival early on the first day still gets its snapshots up to --max-lead-hours out and the ETAs
sent before them; only arrivals on the given days go into the table.
Every month the given days touch is replaced completely, also when it gets no rows any more;
other months stay.

At the end it prints how far the two baselines are off, per lead bucket: the numbers a model has
to beat. Details: docs/eta-model.md.
"""

from __future__ import annotations

import argparse
import math
from datetime import date, timedelta

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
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


def days_with_margin(days: list[str], max_lead_hours: int) -> list[str]:
    """The days plus the ones before each that a snapshot or its ETA can reach back to."""
    reach_s = max_lead_hours * 3600 + eta.ETA_LOOKBACK_S
    margin = math.ceil(reach_s / 86400)
    out = {
        (date.fromisoformat(d) - timedelta(days=k)).isoformat()
        for d in days
        for k in range(margin + 1)
    }
    return sorted(out)


def only_ships(rows: DataFrame, arrivals: DataFrame) -> DataFrame:
    """The rows of the ships that have an arrival (a semi join on mmsi, which is a string)."""
    ships = arrivals.select(F.col("mmsi").cast("string").alias("mmsi")).distinct()
    return rows.join(F.broadcast(ships), "mmsi", "left_semi")


def format_error_row(row) -> str:
    """One baseline_errors row; a prediction with no rows (no ETA sent at all) says so."""
    bucket = "all" if row["lead_bucket"] is None else row["lead_bucket"]
    head = f"{row['prediction']:<30} bucket {bucket!s:>4}  n {row['n'] or 0:>8,}"
    if row["mae_min"] is None:
        return f"{head}  no errors"
    return f"{head}  MAE {row['mae_min']:>9.1f}  median {row['median_ae_min']:>9.1f}"


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument(
        "--source",
        type=r1.source_name,
        default="portarea",
        help="portarea, dma, dma_history, or another source=<name> folder (a rebuild, #77)",
    )
    p.add_argument(
        "--visits-source",
        type=r1.source_name,
        help="source of the visits (the arrivals); default --source. With --source dma_history, "
        "dma gives the arrivals the dashboard shows and the port-box table was built on",
    )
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
    port = get_port(load_ports(), args.port)
    print(f"[eta] source {args.source}, {len(days)} days {days[0]}..{days[-1]}, port {port.id}")

    read_days = days_with_margin(days, args.max_lead_hours)
    visits_source = args.visits_source or args.source
    on_read_days = F.col("day").isin(read_days)
    std = r1.read_lake(spark, r1.standardized_path(args.source)).where(on_read_days)
    quar = r1.read_lake(spark, r1.quarantine_path(args.source), r1.QUARANTINE_SCHEMA).where(
        on_read_days
    )
    if visits_source == args.source:
        visit_rows = std
    else:
        visit_rows = r1.read_lake(spark, r1.standardized_path(visits_source)).where(on_read_days)
        print(f"[eta] visits from source {visits_source}")
    visits = V.find_visits(visit_rows, read_days).persist(StorageLevel.MEMORY_AND_DISK)
    # All arrivals go into build, so each knows the previous one; the table keeps only `days`.
    arrivals = eta.arrivals_from_visits(visits).persist()
    on_days = F.to_date("arrival").isin(days)
    n_arrivals = arrivals.where(on_days).count()
    print(f"[eta] read {len(read_days)} days; visits {visits.count():,}, arrivals {n_arrivals:,}")
    # Snapshots, types and ETAs are all per ship, so only the ships that arrive are needed. In
    # the history box that leaves out the through traffic, most of the rows.
    std, quar = only_ships(std, arrivals), only_ships(quar, arrivals)
    positions = r1.class_a_thinned(std, read_days).persist(StorageLevel.MEMORY_AND_DISK)
    etas = r1.eta_messages(std.unionByName(quar.drop("reject_reason")), read_days)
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
    )
    table = table.where(on_days).persist(StorageLevel.MEMORY_AND_DISK)

    n_rows = table.count()
    with_eta = table.where(F.col("eta_broadcast").isNotNull()).count()
    print(f"[eta] arrivals {n_arrivals:,}, snapshots {n_rows:,}, with a broadcast ETA {with_eta:,}")
    months = sorted({d[:7] for d in days})
    if n_rows == 0:
        r1.replace_partitions(spark, None, args.output, "month", months)
        print(f"[eta] nothing to write; cleared months {', '.join(months)}")
        return

    r1.replace_partitions(spark, table, args.output, "month", months)
    print(f"[eta] wrote {args.output}, months {', '.join(months)}")

    print("[eta] baseline errors in minutes (lead_bucket null = all snapshots):")
    for row in eta.baseline_errors(table).collect():
        print(f"[eta]   {format_error_row(row)}")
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
