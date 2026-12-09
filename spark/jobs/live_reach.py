"""How long before arriving a source first sees a ship: the live feed against the DMA boxes.

The models only help a planner as far ahead as the feed sees ships. For every arrival (the
visits of that source, eta_dataset.arrivals_from_visits) this finds the start of the unbroken
track that leads into it (no gap over GAP_MIN, at most MAX_LEAD_H back) and prints, per ship
group, how many hours before the arrival that start was and how far out the ship then was.

    spark-submit jobs/live_reach.py FROM TO [live|dma|dma_history]   (default live)

live reads the raw zone (common.live.standardized); dma and dma_history the standardized lake.
"""

from __future__ import annotations

import sys

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from common import esbjerg_r1 as r1
from common import eta_dataset as eta
from common import eta_planning as plan
from common import visits as V
from common.config import get_port, load_ports
from jobs.build_eta_dataset import days_between
from jobs.score_live import live_rows

GAP_MIN = 30
MAX_LEAD_H = 48


def reach(std: DataFrame, days: list[str], port) -> DataFrame:
    """One row per arrival: group, lead_h (arrival - track start) and distance_nm at the start."""
    positions = r1.class_a_thinned(std, days).select("mmsi", "ts", "lat", "lon")
    arrivals = eta.arrivals_from_visits(V.find_visits(std, days)).select("mmsi", "type", "arrival")
    j = positions.join(arrivals, "mmsi").where(
        (F.col("ts") < F.col("arrival"))
        & (F.col("ts") >= F.col("arrival") - F.expr(f"INTERVAL {MAX_LEAD_H} HOURS"))
    )
    back = Window.partitionBy("mmsi", "arrival").orderBy(F.desc("ts"))
    # to the next later row; the latest row's next is the arrival itself, so a track that stops
    # well before the arrival counts as broken, and a single position before it is kept
    later = F.coalesce(F.lag("ts").over(back), F.col("arrival"))
    gap = eta._minutes_between(F.col("ts"), later)
    j = j.withColumn("_gap", gap).withColumn(
        "_broken", F.sum((F.col("_gap") > GAP_MIN).cast("int")).over(back)
    )
    track = j.where(F.col("_broken") == 0)  # the rows after the last big gap, up to arrival
    first = track.groupBy("mmsi", "arrival", "type").agg(
        F.min_by(F.struct("ts", "lat", "lon"), "ts").alias("s")
    )
    return first.select(
        plan.ship_group(F.col("type")).alias("group"),
        (eta._minutes_between(F.col("s.ts"), F.col("arrival")) / 60.0).alias("lead_h"),
        eta.distance_nm(F.col("s.lat"), F.col("s.lon"), port).alias("distance_nm"),
    )


def main() -> None:
    start, end = sys.argv[1:3]
    source = sys.argv[3] if len(sys.argv) > 3 else "live"
    days = days_between(start, end)
    spark = SparkSession.builder.appName("live-reach").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    port = get_port(load_ports(), "dkebj")
    if source == "live":
        std = live_rows(spark, days)
    else:
        std = r1.read_lake(spark, r1.standardized_path(source)).where(F.col("day").isin(days))
    r = reach(std, days, port).cache()
    rows = (
        r.unionByName(r.withColumn("group", F.lit("all")))
        .groupBy("group")
        .agg(
            F.count("*").alias("n"),
            F.percentile("lead_h", F.array(*[F.lit(q) for q in (0.25, 0.5, 0.75)])).alias("h"),
            F.percentile("distance_nm", F.lit(0.5)).alias("nm"),
        )
        .orderBy("group")
        .collect()
    )
    print(f"[reach] {source} {start}..{end}: first seen before arrival (unbroken track)")
    for row in rows:
        q25, q50, q75 = row["h"]
        print(
            f"[reach]   {row['group']:<13} arrivals {row['n']:>5}  hours before: median "
            f"{q50:5.1f} (quartiles {q25:4.1f}-{q75:4.1f})  median distance {row['nm']:5.1f} nm"
        )
    spark.stop()


if __name__ == "__main__":
    main()
