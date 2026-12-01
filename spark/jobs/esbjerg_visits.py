"""Standardized DMA positions -> one row per visit to the harbour, per month (#20).

    in   /lake/standardized/ais_positions/source=dma/day=<day>/   clean_dma.py
    out  /lake/curated/visits/month=<YYYY-MM>/                    Parquet, VISITS_SCHEMA

The rules are in common/visits.py, the contract in docs/spark-milestones.md (V1). Every month
that --from..--to touches is done whole: its days plus PAD_DAYS on each side are read, and the
visits whose arrival is in the month are written. Writing uses dynamic partition overwrite, so
running a month again replaces only that month.

Example:  spark-submit jobs/esbjerg_visits.py --from 2026-08-01 --to 2026-11-30
Exit codes: 0 all months written, 1 failed (a month with no standardized days fails).
"""

from __future__ import annotations

import argparse
import calendar
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import esbjerg_r1 as r1
from common import visits as V


def months_between(start: date, end: date) -> list[str]:
    """Every month from start to end, both included, as YYYY-MM."""
    out, y, m = [], start.year, start.month
    while (y, m) <= (end.year, end.month):
        out.append(f"{y:04d}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def month_days(month: str) -> tuple[date, date]:
    y, m = (int(p) for p in month.split("-"))
    return date(y, m, 1), date(y, m, calendar.monthrange(y, m)[1])


def read_window(month: str, pad_days: int = V.PAD_DAYS) -> tuple[str, str]:
    """First and last day to read for a month: the month plus pad_days on each side."""
    first, last = month_days(month)
    pad = timedelta(days=pad_days)
    return (first - pad).isoformat(), (last + pad).isoformat()


def visits_for_month(std: DataFrame, month: str, pad_days: int = V.PAD_DAYS) -> DataFrame:
    """The visits that arrive in `month`, found in the month's rows and the padding around it."""
    lo, hi = read_window(month, pad_days)
    first, last = (d.isoformat() for d in month_days(month))
    days = [
        r["day"] for r in std.where(F.col("day").between(lo, hi)).select("day").distinct().collect()
    ]
    if not any(first <= d <= last for d in days):
        raise ValueError(f"no standardized days in {month}")
    found = V.find_visits(std.where(F.col("day").between(lo, hi)), days)
    return found.where(F.col("month") == month)


def write_month(visits: DataFrame, out: str) -> None:
    """Replace the month partition(s) in `visits`, leave every other month alone."""
    (
        visits.repartition(1)
        .sortWithinPartitions("arrival", "mmsi")
        .write.mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy("month")
        .parquet(out)
    )


def read_visits(spark: SparkSession, out: str) -> DataFrame:
    """The visits table with its explicit schema (`month` stays a string)."""
    return spark.read.schema(V.VISITS_SCHEMA).parquet(out)


def run_months(spark: SparkSession, std: DataFrame, months: list[str], out: str) -> None:
    for month in months:
        write_month(visits_for_month(std, month), out)
        got = read_visits(spark, out).where(F.col("month") == month)
        counts = {r["quality"]: r["count"] for r in got.groupBy("quality").count().collect()}
        total = sum(counts.values())
        print(
            f"[visits] {month} {total} visits "
            + " ".join(f"{q} {counts.get(q, 0)}" for q in V.QUALITIES)
            + f" -> {out}/month={month}",
            flush=True,
        )


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--from", dest="start", type=date.fromisoformat, required=True)
    p.add_argument("--to", dest="end", type=date.fromisoformat, help="inclusive, default --from")
    p.add_argument("--source", default="dma", help="ais_positions source partition")
    p.add_argument("--out", default=r1.curated_path("visits"))
    args = p.parse_args()
    end = args.end or args.start
    if end < args.start:
        p.error("--to is before --from")

    spark = SparkSession.builder.appName("visits").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")  # visit_id and month are UTC
    std = r1.read_lake(spark, r1.standardized_path(args.source))
    months = months_between(args.start, end)
    print(f"[visits] months {months} from {r1.standardized_path(args.source)}", flush=True)
    run_months(spark, std, months, args.out)
    spark.stop()


if __name__ == "__main__":
    main()
