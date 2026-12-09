"""Build the congestion forecast tables (common/congestion.py) from the standardized lake zone.

Reads  /lake/standardized/ais_positions/source=<source>
Writes /lake/curated/congestion_ships/month=<yyyy-MM>/   one row per ship in view per hour
       /lake/curated/congestion_counts/month=<yyyy-MM>/  arrivals in the next 6/12/24 h per hour
Every month the given days touch is replaced completely; other months stay.

The days must be consecutive (--from/--to): a forecast hour needs the next 24 h of arrivals.
--source dma_history --visits-source dma: ships in view from the wider history box, arrivals
counted from the port box, so the counts are the same as with --source dma.
"""

from __future__ import annotations

import argparse

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common import congestion as C
from common import esbjerg_r1 as r1
from common import occupancy as O
from common import visits as V
from common.config import get_port, lake_path, load_ports
from jobs.build_eta_dataset import days_between


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--source", choices=("dma", "dma_history"), default="dma")
    p.add_argument(
        "--visits-source",
        choices=("dma", "dma_history"),
        help="source of the visits (the arrivals counted); default --source. With --source "
        "dma_history, dma counts the arrivals the dashboard shows",
    )
    p.add_argument("--from", dest="start", required=True, help="first day, yyyy-MM-dd")
    p.add_argument("--to", dest="end", required=True, help="last day, yyyy-MM-dd")
    p.add_argument("--port", default="dkebj")
    p.add_argument("--ships-output", default=lake_path("curated", "congestion_ships"))
    p.add_argument("--counts-output", default=lake_path("curated", "congestion_counts"))
    p.add_argument(
        "--stays-output",
        default=lake_path("curated", "congestion_stays"),
        help="the stays in port (common.occupancy.port_stays), for the ships-in-port forecast",
    )
    args = p.parse_args()

    days = days_between(args.start, args.end)
    spark = SparkSession.builder.appName("build-congestion-dataset").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    port = get_port(load_ports(), args.port)
    print(f"[congestion] source {args.source}, {len(days)} days {days[0]}..{days[-1]}")

    on_days = F.col("day").isin(days)
    std = r1.read_lake(spark, r1.standardized_path(args.source)).where(on_days)
    positions = r1.class_a_thinned(std, days).persist(StorageLevel.MEMORY_AND_DISK)
    visits_source = args.visits_source or args.source
    if visits_source != args.source:
        std = r1.read_lake(spark, r1.standardized_path(visits_source)).where(on_days)
        print(f"[congestion] visits from source {visits_source}")
    visits = V.find_visits(std, days).persist(StorageLevel.MEMORY_AND_DISK)
    hours, counts = C.build(spark, positions, visits, port, days)
    month = F.date_format("forecast_ts", "yyyy-MM")
    hours = hours.withColumn("month", month).persist(StorageLevel.MEMORY_AND_DISK)
    counts = counts.withColumn("month", month).persist()

    n_hours, n_rows = counts.count(), hours.count()
    print(f"[congestion] forecast hours {n_hours:,}, ships in view {n_rows:,}")
    months = sorted({d[:7] for d in days})
    r1.replace_partitions(spark, hours if n_rows else None, args.ships_output, "month", months)
    r1.replace_partitions(spark, counts if n_hours else None, args.counts_output, "month", months)
    stays = O.port_stays(visits).withColumn("month", F.date_format("arrival", "yyyy-MM"))
    n_stays = stays.count()
    print(f"[congestion] stays in port {n_stays:,}")
    r1.replace_partitions(spark, stays if n_stays else None, args.stays_output, "month", months)
    for h in C.HORIZONS_H:
        r = counts.agg(
            F.avg(C.count_column(h)).alias("all"), F.avg(C.count_column(h, True)).alias("large")
        ).first()
        seen = hours.agg(F.sum(C.label(h)).alias("s")).first()["s"] or 0
        total = counts.agg(F.sum(C.count_column(h)).alias("t")).first()["t"] or 0
        share = seen / total if total else 0
        print(
            f"[congestion] next {h:>2} h: {r['all']:.1f} arrivals on average "
            f"({r['large']:.1f} large); {share:.0%} by ships already in view"
        )
    spark.stop()


if __name__ == "__main__":
    main()
