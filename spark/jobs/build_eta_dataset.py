"""F6/F7 groundwork: build the ETA training table from the standardized lake zone.

Reads  /lake/standardized/ais_positions/source=<source>  (and its quarantine, for ETAs only);
       with --source-range, each day from the one source whose day range covers it (#96)
Writes /lake/curated/eta_training/month=<yyyy-MM>/  Parquet, common.eta_dataset.OUTPUT_COLUMNS

Arrivals are the visits of common.visits (the same visits the dashboard shows), so a ship that
comes back counts again; eta_dataset.arrivals_from_visits says which visits are left out. The
visits read only the days given, so a ship already inside on the first day is left out, and a
stay is not joined across a gap in the days. The days come either from the
October day list (--days-file, source portarea) or from a range (--from/--to, source dma, or
dma_history for the wider history box, or the name of a rebuilt copy of either, #77).
--visits-source dma takes the visits from the port box while the positions come from the
history box: the same arrivals as the dashboard, seen earlier.
A year spread over two sources (#96) gives each source its days, for example
  --source-range dma_history:2025-12-01:2026-07-31
  --source-range dma_history_main:2026-08-01:2026-11-27
so the old Aug-Nov extract that source=dma_history still holds is never read.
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
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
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


@dataclass(frozen=True)
class SourceRange:
    """The days [first, last] that are read from source=<source> (#96)."""

    source: str
    first: str
    last: str

    def covers(self, day: str) -> bool:
        return self.first <= day <= self.last


_DAY = re.compile(r"\d{4}-\d{2}-\d{2}")


def source_range(value: str) -> SourceRange:
    """NAME:FROM:TO from the command line, e.g. dma_history:2025-12-01:2026-07-31."""
    parts = value.split(":")
    if len(parts) != 3:
        raise argparse.ArgumentTypeError(f"not NAME:FROM:TO: {value!r}")
    name, first, last = parts
    r1.source_name(name)
    for d in (first, last):
        if not _DAY.fullmatch(d):
            raise argparse.ArgumentTypeError(f"not a yyyy-MM-dd day: {d!r} in {value!r}")
        try:
            date.fromisoformat(d)
        except ValueError as e:
            raise argparse.ArgumentTypeError(f"not a day: {d!r} in {value!r}") from e
    if last < first:
        raise argparse.ArgumentTypeError(f"{last} is before {first} in {value!r}")
    return SourceRange(name, first, last)


def days_by_source(
    ranges: Sequence[SourceRange], days: Sequence[str]
) -> dict[str | None, list[str]]:
    """Each day to the one source whose range covers it; days no range covers go to None.

    Ranges may not share a day, so no day is read twice and nothing has to say which source wins.
    """
    for i, a in enumerate(ranges):
        for b in ranges[i + 1 :]:
            if a.first <= b.last and b.first <= a.last:
                shared = f"{max(a.first, b.first)}..{min(a.last, b.last)}"
                raise ValueError(f"source ranges {a.source} and {b.source} share {shared}")
    plan: dict[str | None, list[str]] = {}
    for d in sorted(set(days)):
        owner = next((r.source for r in ranges if r.covers(d)), None)
        plan.setdefault(owner, []).append(d)
    return plan


def read_sources(
    spark: SparkSession,
    plan: dict[str | None, list[str]],
    path_of: Callable[[str], str],
    schema=r1.STANDARDIZED_SCHEMA,
) -> DataFrame:
    """The rows of each source's own days, as one DataFrame (days with no source give none)."""
    parts = [
        r1.read_lake(spark, path_of(source), schema).where(F.col("day").isin(days))
        for source, days in sorted(plan.items(), key=lambda kv: str(kv[0]))
        if source is not None
    ]
    if not parts:
        raise SystemExit("[eta] no source covers any of the days")
    out = parts[0]
    for part in parts[1:]:
        out = out.unionByName(part)
    return out


def missing_days(
    spark: SparkSession, plan: dict[str | None, list[str]], path_of: Callable[[str], str]
) -> list[str]:
    """The days no range covers, and the days whose day=<d> folder their source lacks."""
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    gaps = list(plan.get(None, []))
    for source, days in plan.items():
        if source is None:
            continue
        base = jvm.org.apache.hadoop.fs.Path(path_of(source))
        fs = base.getFileSystem(conf)
        gaps += [d for d in days if not fs.exists(jvm.org.apache.hadoop.fs.Path(base, f"day={d}"))]
    return sorted(gaps)


def check_days(gaps: Sequence[str], asked: Sequence[str], what: str) -> None:
    """Stop if a day asked for has no data; only report the margin days before them."""
    wanted = set(asked)
    hard = [d for d in gaps if d in wanted]
    soft = [d for d in gaps if d not in wanted]
    if soft:
        print(f"[eta] {what}: no data for margin days {', '.join(soft)}; read as empty")
    if hard:
        raise SystemExit(f"[eta] {what}: no source has these days: {', '.join(hard)}")


def describe_plan(plan: dict[str | None, list[str]]) -> str:
    return "; ".join(
        f"{s}: {len(d)} days {d[0]}..{d[-1]}"
        for s, d in sorted(plan.items(), key=lambda kv: str(kv[0]))
        if s is not None
    )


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
        help="portarea (default), dma, dma_history, or another source=<name> folder (a rebuild, "
        "#77), for every day read",
    )
    p.add_argument(
        "--source-range",
        type=source_range,
        action="append",
        metavar="NAME:FROM:TO",
        help="instead of --source: read the days FROM..TO (inclusive) from source=NAME; repeat "
        "for more sources (#96). Ranges may not share a day; a day asked for that no range "
        "covers, or whose folder is missing, stops the job",
    )
    p.add_argument(
        "--visits-source",
        type=r1.source_name,
        help="source of the visits (the arrivals); default the positions' source(s). With "
        "--source dma_history, dma gives the arrivals the dashboard shows and the port-box "
        "table was built on",
    )
    p.add_argument(
        "--visits-source-range",
        type=source_range,
        action="append",
        metavar="NAME:FROM:TO",
        help="instead of --visits-source: the visits' sources per day range, like --source-range",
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

    if args.source and args.source_range:
        p.error("give --source or --source-range, not both")
    if args.visits_source and args.visits_source_range:
        p.error("give --visits-source or --visits-source-range, not both")

    read_days = days_with_margin(days, args.max_lead_hours)
    every_day = (read_days[0], read_days[-1])
    position_ranges = args.source_range or [SourceRange(args.source or "portarea", *every_day)]
    if args.visits_source_range:
        visit_ranges = args.visits_source_range
    elif args.visits_source:
        visit_ranges = [SourceRange(args.visits_source, *every_day)]
    else:
        visit_ranges = position_ranges
    try:
        position_plan = days_by_source(position_ranges, read_days)
        visit_plan = days_by_source(visit_ranges, read_days)
    except ValueError as e:
        p.error(str(e))

    spark = SparkSession.builder.appName("build-eta-dataset").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    port = get_port(load_ports(), args.port)
    print(f"[eta] {len(days)} days {days[0]}..{days[-1]}, port {port.id}")
    print(f"[eta] positions from {describe_plan(position_plan)}")
    print(f"[eta] visits from {describe_plan(visit_plan)}")
    # With day ranges (#96), every day asked for must be in its source; the margin days before
    # them may be missing (the day before the first DMA day, say). One --source reads as before.
    if args.source_range:
        check_days(missing_days(spark, position_plan, r1.standardized_path), days, "positions")
    if args.visits_source_range:
        check_days(missing_days(spark, visit_plan, r1.standardized_path), days, "visits")

    std = read_sources(spark, position_plan, r1.standardized_path)
    quar = read_sources(spark, position_plan, r1.quarantine_path, r1.QUARANTINE_SCHEMA)
    if visit_plan == position_plan:
        visit_rows = std
    else:
        visit_rows = read_sources(spark, visit_plan, r1.standardized_path)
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

    # Keep each build's read plan with its partitions, including the lookback.
    # Separate builds may replace different months in the same training table.
    table = table.withColumn("position_sources", F.lit(describe_plan(position_plan)))
    table = table.withColumn("visit_sources", F.lit(describe_plan(visit_plan)))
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
