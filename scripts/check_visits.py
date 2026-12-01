"""Check a copy of the visits table (/lake/curated/visits) against the rules of the contract.

A separate script from jobs/esbjerg_visits.py: it reads the written Parquet back and tests what
must hold for every row (docs/spark-milestones.md, V1). With --against it also compares the
table with an earlier copy, month by month and row by row (the rerun check).

The job reads every standardized day, so "the window" of the rules is all the data. Two rules
follow from that and catch a stay counted twice, or a table mixed from runs over different days:
a visit "already inside at window start" is the ship's first visit, and a visit with no
departure is the ship's last. Two visits can only share messages if the later one starts without
a seen entry from outside, which is exactly what flags it "already inside at window start".

Runs with local Spark from spark/, which puts `common` on the path:

    cd spark && PYTHONPATH=. uv run python ../scripts/check_visits.py ../data/visits-check/run2 \
        --against ../data/visits-check/run1

Copy the table from the school lake first, one file per month, for example:

    kubectl exec -n bd-gr-05 hdfs-namenode-0 -- hdfs dfs -cat <file> > data/visits-check/run2/...

Exit status: 0 when every check passes (and, with --against, every month is identical), 1 if not.
"""

from __future__ import annotations

import argparse
import sys

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from common import visits as V

REQUIRED = (
    "port",
    "visit_id",
    "mmsi",
    "ship_type",
    "large",
    "arrival",
    "quality",
    "messages",
    "max_gap_min",
    "block",
    "month",
)


def read(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.schema(V.VISITS_SCHEMA).parquet(path)


def rule_violations(v: DataFrame) -> dict[str, int]:
    """Rows breaking each rule; every count must be 0."""
    rule_hit = (F.col("max_gap_min") > V.AMBIGUOUS_GAP_MIN) | (F.col("stay_min") < V.MIN_STAY_MIN)
    expected_id = F.concat_ws(
        "-", F.col("mmsi").cast("string"), F.date_format("arrival", V.ARRIVAL_ID_FORMAT)
    )
    stay = (F.unix_timestamp("departure") - F.unix_timestamp("arrival")) / 60
    overlaps = open_pairs(v)
    order = Window.partitionBy("mmsi").orderBy("arrival")
    nth = v.withColumn("_k", F.row_number().over(order)).withColumn(
        "_later", F.lead("arrival").over(order)
    )
    return {
        "duplicate visit_id": v.count() - v.select("visit_id").distinct().count(),
        "month is not the month of arrival": v.where(
            F.col("month") != F.date_format("arrival", "yyyy-MM")
        ).count(),
        "visit_id is not <mmsi>-<arrival>": v.where(F.col("visit_id") != expected_id).count(),
        "departure before arrival": v.where(F.col("departure") < F.col("arrival")).count(),
        "stay_min is not departure - arrival": v.where(
            F.abs(F.col("stay_min") - stay) > 1e-6
        ).count(),
        "empty departure but not incomplete": v.where(
            F.col("departure").isNull() & (F.col("quality") != V.INCOMPLETE)
        ).count(),
        "unknown quality": v.where(~F.col("quality").isin(*V.QUALITIES)).count(),
        "complete with a reason": v.where(
            (F.col("quality") == V.COMPLETE) & F.col("quality_reason").isNotNull()
        ).count(),
        "not complete without a reason": v.where(
            (F.col("quality") != V.COMPLETE) & F.col("quality_reason").isNull()
        ).count(),
        "ambiguous but no ambiguous rule hit": v.where(
            (F.col("quality") == V.AMBIGUOUS) & ~F.coalesce(rule_hit, F.lit(False))
        ).count(),
        "complete but an ambiguous rule hit": v.where(
            (F.col("quality") == V.COMPLETE) & F.coalesce(rule_hit, F.lit(False))
        ).count(),
        "a required column is empty": v.where(
            F.greatest(*[F.col(c).isNull().cast("int") for c in REQUIRED]) == 1
        ).count(),
        "no message inside the harbour": v.where(F.col("messages") < 1).count(),
        "two visits of one ship overlap, both departures known": overlaps.where(
            F.col("a_departure").isNotNull() & F.col("b_departure").isNotNull()
        ).count(),
        "already inside at window start, but not the ship's first visit": nth.where(
            F.col("quality_reason").contains(V.REASON_INSIDE_AT_START) & (F.col("_k") > 1)
        ).count(),
        "no departure, but not the ship's last visit": nth.where(
            F.col("departure").isNull() & F.col("_later").isNotNull()
        ).count(),
    }


def open_pairs(v: DataFrame) -> DataFrame:
    """Pairs of visits of one ship whose times overlap; an empty departure is open-ended."""
    open_end = F.lit("2100-01-01").cast("timestamp")
    a, b = v.alias("a"), v.alias("b")
    return a.join(
        b,
        (F.col("a.mmsi") == F.col("b.mmsi"))
        & (F.col("a.visit_id") < F.col("b.visit_id"))
        & (F.col("a.arrival") <= F.coalesce(F.col("b.departure"), open_end))
        & (F.col("b.arrival") <= F.coalesce(F.col("a.departure"), open_end)),
    ).select(
        F.col("a.month").alias("a_month"),
        F.col("a.departure").alias("a_departure"),
        F.col("b.month").alias("b_month"),
        F.col("b.departure").alias("b_departure"),
    )


def summary(v: DataFrame) -> None:
    v.groupBy("month").pivot("quality", list(V.QUALITIES)).count().orderBy("month").show()
    v.where(F.col("quality") != V.COMPLETE).groupBy(
        "month", "quality", "quality_reason"
    ).count().orderBy("month", "quality", "quality_reason").show(30, truncate=False)
    v.where(F.col("quality") == V.COMPLETE).select(
        (F.col("stay_min") / 60).alias("stay_h")
    ).summary("min", "50%", "max").show()
    v.groupBy("ship_type").count().orderBy(F.desc("count")).show(10)
    v.groupBy("block").count().show()


def compare(v: DataFrame, earlier: DataFrame) -> bool:
    """Month by month: rows only in one copy. True when every month is identical."""
    months = sorted(
        r["month"] for r in v.select("month").union(earlier.select("month")).distinct().collect()
    )
    same = True
    for m in months:
        x, y = earlier.where(F.col("month") == m), v.where(F.col("month") == m)
        only_earlier, only_this = x.exceptAll(y).count(), y.exceptAll(x).count()
        same = same and only_earlier == only_this == 0
        print(
            f"{m}: earlier {x.count()} this {y.count()} "
            f"only in earlier {only_earlier} only in this {only_this}"
        )
    return same


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("visits", help="folder holding month=YYYY-MM/ Parquet folders")
    p.add_argument("--against", help="an earlier copy of the table to compare with")
    p.add_argument("--master", default="local[2]")
    args = p.parse_args()

    spark = (
        SparkSession.builder.master(args.master)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    v = read(spark, args.visits).cache()
    print(f"rows {v.count()}")
    failed = 0
    for rule, n in rule_violations(v).items():
        print(f"{'OK ' if n == 0 else 'BAD'} {rule}: {n}")
        failed += n > 0
    summary(v)
    same = True
    if args.against:
        same = compare(v, read(spark, args.against))
    spark.stop()
    print(f"RESULT: {'PASS' if failed == 0 and same else 'FAIL'}")
    sys.exit(0 if failed == 0 and same else 1)


if __name__ == "__main__":
    main()
