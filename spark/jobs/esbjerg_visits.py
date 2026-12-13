"""Standardized DMA positions -> one row per visit to the harbour, per month (#20).

    in   /lake/standardized/ais_positions/source=dma/day=<day>/   clean_dma.py
    out  /lake/curated/visits/month=<YYYY-MM>/                    Parquet, VISITS_SCHEMA

The rules are in common/visits.py, the contract in docs/spark-milestones.md (V1). Visits are
found once over every day in the standardized table, so a stay is one visit however many months
it spans, and "the window" of the rules is all the data: a visit is cut only at the first and
last day there is. Then the visits arriving in the months that --from..--to touches are written,
with dynamic partition overwrite, so running a month again replaces only that month. Its rows
depend on the whole table: after loading new days, run every month again.

Example:  spark-submit jobs/esbjerg_visits.py --from 2026-08-01 --to 2026-11-30
          spark-submit jobs/esbjerg_visits.py --all-months    (after new days, #82)
Exit codes: 0 all months written, 1 failed (a month with no standardized days fails).
"""

from __future__ import annotations

import argparse
import calendar
from datetime import date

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


def lake_days(std: DataFrame) -> list[str]:
    """Every day the standardized table has, in order."""
    return sorted(r["day"] for r in std.select("day").distinct().collect())


def lake_months(std: DataFrame) -> list[str]:
    """Every month from the lake's first day to its last: what --all-months runs (#82)."""
    days = lake_days(std)
    if not days:
        raise ValueError("the standardized table has no days")
    return months_between(date.fromisoformat(days[0]), date.fromisoformat(days[-1]))


def visits_for_months(std: DataFrame, months: list[str]) -> DataFrame:
    """The visits that arrive in `months`, found over every day of `std`.

    Reading every day, not just the months and a margin around them, is what keeps a stay from
    being counted twice: with a margin, a ship silent at the start of a month's margin and still
    inside became a new "already inside" visit in that month, while the month before counted the
    same messages as its own open visit. docs/decisions.md has the trade-off.
    """
    days = lake_days(std)
    for month in months:
        first, last = (d.isoformat() for d in month_days(month))
        if not any(first <= d <= last for d in days):
            raise ValueError(f"no standardized days in {month}")
    return V.find_visits(std, days).where(F.col("month").isin(months))


def write_months(visits: DataFrame, out: str) -> None:
    """Replace the month partitions in `visits` (one file each), leave every other month alone."""
    (
        visits.repartition("month")
        .sortWithinPartitions("month", "arrival", "mmsi")
        .write.mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy("month")
        .parquet(out)
    )


def read_visits(spark: SparkSession, out: str) -> DataFrame:
    """The visits table with its explicit schema (`month` stays a string)."""
    return spark.read.schema(V.VISITS_SCHEMA).parquet(out)


def run_months(spark: SparkSession, std: DataFrame, months: list[str], out: str) -> None:
    write_months(visits_for_months(std, months), out)
    for month in months:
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
    p.add_argument("--from", dest="start", type=date.fromisoformat)
    p.add_argument("--to", dest="end", type=date.fromisoformat, help="inclusive, default --from")
    p.add_argument(
        "--all-months",
        action="store_true",
        help="instead of --from/--to: every month from the lake's first day to its last, the run "
        "to make after new days are cleaned (#82)",
    )
    p.add_argument("--source", default="dma", help="ais_positions source partition")
    p.add_argument("--out", default=r1.curated_path("visits"))
    args = p.parse_args()
    if args.all_months == bool(args.start or args.end):
        p.error("give --from (and --to), or --all-months")
    if not args.all_months:
        end = args.end or args.start
        if end < args.start:
            p.error("--to is before --from")

    spark = SparkSession.builder.appName("visits").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")  # visit_id and month are UTC
    std = r1.read_lake(spark, r1.standardized_path(args.source))
    months = lake_months(std) if args.all_months else months_between(args.start, end)
    print(f"[visits] months {months} from {r1.standardized_path(args.source)}", flush=True)
    run_months(spark, std, months, args.out)
    spark.stop()


if __name__ == "__main__":
    main()
