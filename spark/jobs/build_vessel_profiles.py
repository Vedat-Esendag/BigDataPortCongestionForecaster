"""M2: one profile per vessel seen in the port box, written to Cassandra for the dashboard.

    in   /lake/standardized/ais_positions/source=dma   clean_dma.py: DMA's rows, static data on
                                                       every row (only the static columns read)
         /lake/raw/ais_static                          kafka_to_lake.py: the live static messages,
                                                       for the days after the last DMA day
         config/itu_mid.json                           MID -> flag country
    out  vessel_profiles ((port), mmsi)                cassandra/schema.cql; read by the API
                                                       (/vessels, /vessels/{mmsi}, and the group
                                                       on /live, /visits and /forecast)

The fold and the rules are in common/vessel_profiles.py, the group rule in
common/vessel_groups.py. Every run rewrites every vessel's row (an upsert); a vessel's row is
never deleted, because the lake only grows.

Example:  spark-submit --py-files dist/common.zip jobs/build_vessel_profiles.py --dry-run
Exit codes: 0 written (or dry run), 1 failed.
"""

from __future__ import annotations

import argparse
import os
import sys
from collections import Counter
from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import esbjerg_r1 as r1
from common import live
from common import vessel_profiles as P
from common.config import lake_path

TABLE = "vessel_profiles"
CONCURRENCY = 50
LIVE_DAYS = 14  # at most this many days of live static after the last DMA day
DAY_FOLDER = "day="


def day_folders(spark: SparkSession, path: str) -> list[str]:
    """The yyyy-mm-dd of every day=<d> folder under path (none if the path does not exist)."""
    jvm = spark.sparkContext._jvm
    folder = jvm.org.apache.hadoop.fs.Path(path)
    fs = folder.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not fs.exists(folder):
        return []
    names = [s.getPath().getName() for s in fs.listStatus(folder) if s.isDirectory()]
    return sorted(n[len(DAY_FOLDER) :] for n in names if n.startswith(DAY_FOLDER))


def live_days(last_dma_day: str | None, today: date, limit: int = LIVE_DAYS) -> list[str]:
    """The days after the last DMA day, up to and including today, at most `limit` of them."""
    first = date.fromisoformat(last_dma_day) + timedelta(days=1) if last_dma_day else today
    first = max(first, today - timedelta(days=limit - 1))
    return [(first + timedelta(days=i)).isoformat() for i in range((today - first).days + 1)]


def live_static_rows(static: DataFrame) -> DataFrame:
    """Raw live static messages -> the static columns of the standardized layout."""
    return static.select(
        F.col("mmsi").cast("string").alias("mmsi"),
        F.col("event_time").alias("ts"),
        F.col("imo").cast("string").alias("imo"),
        "name",
        live.ship_type_name(F.col("ship_type")).alias("shiptype"),
        F.col("beam_m").alias("width"),
        F.col("length_m").alias("length"),
        F.col("draught_m").alias("draught"),
        F.col("destination").alias("dest"),
    )


def insert_cql() -> str:
    columns = ["port", *P.COLUMNS, "updated_at"]
    return f"INSERT INTO {TABLE} ({', '.join(columns)}) VALUES ({', '.join('?' * len(columns))})"


TIMESTAMPS = ("first_seen", "last_seen")


def to_rows(profiles: DataFrame) -> list[dict]:
    """Collect the profiles as dicts, timestamps as UTC datetimes.

    Timestamps leave Spark as epoch microseconds, as in load_cassandra.to_rows: collected as
    timestamps they would be naive datetimes in the driver's local time zone.
    """
    columns = [F.unix_micros(F.col(c)).alias(c) if c in TIMESTAMPS else F.col(c) for c in P.COLUMNS]
    out = []
    for row in profiles.select(columns).collect():
        d = row.asDict()
        for c in TIMESTAMPS:
            d[c] = _utc(d[c])
        d["destinations"] = list(d["destinations"] or [])
        out.append(d)
    return out


def _utc(micros: int | None) -> datetime | None:
    return None if micros is None else datetime.fromtimestamp(micros / 1_000_000, tz=timezone.utc)


def write(
    session: Any,
    port: str,
    rows: list[dict],
    updated_at: datetime,
    execute_concurrent: Callable[..., Any],
) -> int:
    """Upsert every profile, then return how many rows the port's partition holds."""
    statement = session.prepare(insert_cql())
    params = [(statement, (port, *(r[c] for c in P.COLUMNS), updated_at)) for r in rows]
    results = execute_concurrent(session, params, concurrency=CONCURRENCY)
    failed = [result for success, result in results if not success]
    if failed:
        raise RuntimeError(f"{len(failed)} profiles failed to write: {failed[0]}")
    stored = session.execute(f"SELECT count(*) FROM {TABLE} WHERE port = %s", (port,)).one()[0]
    if stored < len(rows):
        raise RuntimeError(f"Expected at least {len(rows)} rows in {TABLE}, found {stored}")
    return stored


def summary(rows: list[dict]) -> list[str]:
    """Lines for the job log: counts, groups, fill rates, and MMSIs that are not ships."""
    groups = Counter(r["vessel_group"] for r in rows)
    sources = Counter(r["sources"] for r in rows)
    rates = P.fill_rates(rows)
    aircraft = sum(1 for r in rows if str(r["mmsi"]).startswith("111"))
    return [
        f"profiles {len(rows)}, merchant {groups.get('merchant', 0)}",
        "groups " + ", ".join(f"{g} {n}" for g, n in groups.most_common()),
        "sources " + ", ".join(f"{s} {n}" for s, n in sources.most_common()),
        "filled % " + ", ".join(f"{f} {v}" for f, v in rates.items()),
        f"SAR aircraft MMSIs (111...) {aircraft}",
    ]


def connect(contact_points: list[str], port: int, keyspace: str) -> tuple[Any, Any]:
    """A cluster and a session on the keyspace. Imported here so tests need no driver."""
    from cassandra.cluster import Cluster

    cluster = Cluster(contact_points, port=port, connect_timeout=10)
    return cluster, cluster.connect(keyspace)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--port", default="dkebj")
    p.add_argument("--source", type=r1.source_name, default="dma")
    p.add_argument("--live-days", type=int, default=LIVE_DAYS, help="0: DMA only")
    p.add_argument("--dry-run", action="store_true", help="fold and print, write nothing")
    p.add_argument("--cassandra", default=os.environ.get("CASSANDRA_CONTACT_POINTS", "cassandra"))
    p.add_argument(
        "--cassandra-port", type=int, default=int(os.environ.get("CASSANDRA_PORT", "9042"))
    )
    p.add_argument("--keyspace", default=os.environ.get("CASSANDRA_KEYSPACE", "portcongestion"))
    args = p.parse_args(argv)

    spark = SparkSession.builder.appName("build-vessel-profiles").getOrCreate()
    dma_path = r1.standardized_path(args.source)
    dma_days = day_folders(spark, dma_path)
    if not dma_days:
        print(f"[vessel-profiles] FAILED: no days in {dma_path}", flush=True)
        return 1
    dma_rows = r1.read_lake(spark, dma_path).select("mmsi", "ts", *P.STATIC_COLUMNS)

    live_rows = None
    if args.live_days > 0:
        static_path = lake_path("raw", "ais_static")
        days = [
            d
            for d in live_days(dma_days[-1], datetime.now(timezone.utc).date(), args.live_days)
            if d in set(day_folders(spark, static_path))
        ]
        if days:
            static = spark.read.parquet(static_path).where(F.col("day").isin(days))
            live_rows = live_static_rows(static)
        print(
            f"[vessel-profiles] live static days {days[0] if days else '-'} to "
            f"{days[-1] if days else '-'} ({len(days)})",
            flush=True,
        )
    print(
        f"[vessel-profiles] DMA days {dma_days[0]} to {dma_days[-1]} ({len(dma_days)})", flush=True
    )

    rows = to_rows(P.build(dma_rows, live_rows, P.load_mid_table()))
    for line in summary(rows):
        print(f"[vessel-profiles] {line}", flush=True)
    if args.dry_run:
        print("[vessel-profiles] dry run: nothing written", flush=True)
        return 0

    from cassandra.concurrent import execute_concurrent

    cluster, session = connect(args.cassandra.split(","), args.cassandra_port, args.keyspace)
    try:
        stored = write(session, args.port, rows, datetime.now(timezone.utc), execute_concurrent)
    finally:
        cluster.shutdown()
    print(
        f"[vessel-profiles] wrote {len(rows)} rows; {TABLE} holds {stored} for {args.port}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
