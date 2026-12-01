"""Line up one month of visits with the arrivals of the old analysis (R1) on the same rows.

The old rules (`esbjerg_r1.detect`) count one first entry per ship and block and skip a ship
whose first row of the block is already inside the port. The visits job counts every visit. This
script runs both on the same standardized rows and puts every visit of the month in one class:

    a. same as an old arrival (the ship's first entry in the month)
    b. ship first seen inside the harbour (quality_reason "already inside at window start")
    c. a later visit of a ship whose first row of the month is inside (the old rules skip it)
    d. a repeat visit (the old rules count only the first entry)
    e. none of these: not explained

It also counts old arrivals without a visit at the same time, the visits without the 30-min merge,
and the old analysis' week (days 8-14) on its own. docs/spark-milestones.md (V1) has the October
2026 result.

Runs with local Spark from spark/, which puts `common` and `jobs` on the path:

    cd spark && PYTHONPATH=. uv run python ../scripts/reconcile_visits_r1.py \
        ../data/oct-std ../data/visits-check/run2 --month 2026-10

`standardized` is a copy of /lake/standardized/ais_positions/source=dma with every day=... folder
the job read (it reads them all); `visits` is a copy of /lake/curated/visits.
Exit status: 0 when every visit is explained and every old arrival has its visit, 1 if not.
"""

from __future__ import annotations

import argparse
import sys
from datetime import timedelta

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from common import esbjerg_r1 as r1
from common import visits as V
from jobs import esbjerg_visits as job

CLASSES = (
    "a. same as an old arrival",
    "b. ship first seen inside the harbour",
    "c. later visit of a ship inside at its first row of the month",
    "d. repeat visit",
    "e. not explained",
)


def days_of(month: str) -> list[str]:
    first, last = job.month_days(month)
    return [(first + timedelta(days=i)).isoformat() for i in range((last - first).days + 1)]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("standardized", help="copy of ais_positions/source=dma (day=... folders)")
    p.add_argument("visits", help="copy of /lake/curated/visits (month=... folders)")
    p.add_argument("--month", required=True, help="YYYY-MM")
    p.add_argument("--master", default="local[4]")
    p.add_argument("--driver-memory", default="6g")
    args = p.parse_args()

    spark = (
        SparkSession.builder.master(args.master)
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", args.driver_memory)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    std = r1.read_lake(spark, args.standardized)
    days = days_of(args.month)
    lake = job.read_visits(spark, args.visits)
    v = lake.where(F.col("month") == args.month).cache()

    # 0. the copy of the rows gives the same visits as the lake
    again = job.visits_for_months(std, [args.month])
    differ = again.exceptAll(v).count() + v.exceptAll(again).count()
    print(f"0. visits from these rows {again.count()}, in the lake {v.count()}, differing {differ}")

    # 1. the old rules on the same month, as one block of consecutive days
    arrivals = r1.detect(r1.class_a_thinned(std, days))[0]
    arrivals = arrivals.withColumn("mmsi", F.col("mmsi").cast("long")).cache()
    rows = r1.flag_rows(
        r1.add_blocks(r1.class_a_thinned(std, days).withColumn("mmsi", F.col("mmsi").cast("long")))
    )
    by_ship = Window.partitionBy("mmsi").orderBy("ts")
    first_rows = rows.withColumn("_n", F.row_number().over(by_ship)).where("_n = 1")
    start_inside = first_rows.where("in_zone").select("mmsi").withColumn("starts_inside", F.lit(1))
    print(
        f"1. old rules: {arrivals.count()} arrivals, {arrivals.where('large').count()} large | "
        f"ships {rows.select('mmsi').distinct().count()}, first row inside "
        f"{start_inside.count()}"
    )

    # 2. every visit of the month in one class
    nth = F.row_number().over(Window.partitionBy("mmsi").orderBy("arrival"))
    old = arrivals.select("mmsi", F.col("arrival").alias("old_arrival"))
    classed = (
        v.withColumn("nth", nth)
        .join(old, "mmsi", "left")
        .join(start_inside, "mmsi", "left")
        .withColumn(
            "class",
            F.when(F.col("arrival") == F.col("old_arrival"), CLASSES[0])
            .when(F.col("quality_reason").contains(V.REASON_INSIDE_AT_START), CLASSES[1])
            .when(F.col("starts_inside").isNotNull(), CLASSES[2])
            .when(F.col("nth") > 1, CLASSES[3])
            .otherwise(CLASSES[4]),
        )
    )
    counts = {r["class"]: r["count"] for r in classed.groupBy("class").count().collect()}
    print(f"2. the {v.count()} visits of {args.month}")
    for c in CLASSES:
        print(f"   {counts.get(c, 0):5d}  {c}")
    unexplained = counts.get(CLASSES[4], 0)
    if unexplained:
        classed.where(F.col("class") == CLASSES[4]).select(
            "mmsi", "arrival", "old_arrival", "quality", "quality_reason"
        ).show(20, False)

    # 3. old arrivals with no visit at the same time
    missing = arrivals.alias("r").join(
        v.alias("v"),
        (F.col("r.mmsi") == F.col("v.mmsi")) & (F.col("r.arrival") == F.col("v.arrival")),
        "left_anti",
    )
    n_missing = missing.count()
    print(f"3. old arrivals with no visit at the same time: {n_missing}")
    if n_missing:
        missing.select("mmsi", "arrival").show(20, False)

    # 4. the 30-min merge: the same month with no merging
    merge = V.SHORT_EXIT_MIN
    V.SHORT_EXIT_MIN = 0
    unmerged = job.visits_for_months(std, [args.month]).count()
    V.SHORT_EXIT_MIN = merge
    print(f"4. visits without the {merge}-min merge: {unmerged}, with it: {v.count()}")

    # 5. the old analysis' week, days 8-14, on its own
    week = days[7:14]
    week_arrivals = r1.detect(r1.class_a_thinned(std, week))[0]
    week_visits = v.where(F.date_format("arrival", "yyyy-MM-dd").isin(week))
    print(
        f"5. {week[0]} to {week[-1]}: old rules {week_arrivals.count()} arrivals "
        f"({week_arrivals.where('large').count()} large) | visits arriving {week_visits.count()} "
        f"({week_visits.where('large').count()} large, "
        f"{week_visits.where(F.col('quality') == V.COMPLETE).count()} complete)"
    )
    spark.stop()
    ok = differ == 0 and unexplained == 0 and n_missing == 0
    print(f"RESULT: {'PASS' if ok else 'FAIL'}")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
