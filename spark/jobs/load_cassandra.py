"""The curated visits -> the two visits tables in Cassandra, without emptying them (#21, #82).

    in   /lake/curated/visits/month=<YYYY-MM>/   Parquet, VISITS_SCHEMA   jobs/esbjerg_visits.py
    out  visits_by_port_month, stays_by_vessel   cassandra/schema.cql     read by the API (#12)

Why not the Spark Cassandra connector: it has no release for Spark 4, and this image runs 4.2.
The visits are a few thousand rows, so the driver collects them and writes them with the Python
cassandra-driver (prepared statements, run concurrently).

The API reads both tables while this runs, so they are never truncated (#82). Every visit of the
loaded months is written over the row with its key, which updates a visit that was still open
(it gets its departure); then the visits of those months that the lake no longer has (a key that
changed when new days joined two stays, say) are deleted from both tables. Months not loaded keep
their rows. Running it twice gives the same rows. Afterwards the loaded months are counted, and
both tables in full; a count that doesn't match fails the job.

Example:  spark-submit jobs/load_cassandra.py                  (every month in the lake)
          spark-submit jobs/load_cassandra.py --months 2026-11,2026-12
          (CASSANDRA_CONTACT_POINTS, default "cassandra"; CASSANDRA_PORT, default 9042;
          CASSANDRA_KEYSPACE, default "portcongestion")
Exit codes: 0 loaded and counted, 1 failed.
"""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Callable, Sequence
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import esbjerg_r1 as r1
from common import visits as V

TABLES = ("visits_by_port_month", "stays_by_vessel")
TIMESTAMPS = ("arrival", "departure")
# Both tables hold every contract column; only the keys differ (cassandra/schema.cql).
INSERT_CQL = {
    table: f"INSERT INTO {table} ({', '.join(V.VISITS_COLUMNS)}) "
    f"VALUES ({', '.join('?' for _ in V.VISITS_COLUMNS)})"
    for table in TABLES
}
# Each table's primary key (cassandra/schema.cql), the columns a DELETE names.
KEYS = {
    "visits_by_port_month": ("port", "month", "arrival", "mmsi"),
    "stays_by_vessel": ("mmsi", "arrival", "port"),
}
DELETE_CQL = {
    table: f"DELETE FROM {table} WHERE " + " AND ".join(f"{c} = ?" for c in KEYS[table])
    for table in TABLES
}
CONCURRENCY = 50
_COL = {c: i for i, c in enumerate(V.VISITS_COLUMNS)}


def read_visits(spark: SparkSession, path: str) -> DataFrame:
    """The visits table with its explicit schema (`month` stays a string)."""
    return spark.read.schema(V.VISITS_SCHEMA).parquet(path)


def to_rows(visits: DataFrame) -> list[tuple[Any, ...]]:
    """Collect the visits as tuples in VISITS_COLUMNS order, timestamps as UTC datetimes.

    Timestamps leave Spark as epoch microseconds. Collecting them as timestamps would hand
    Python naive datetimes in the driver's local time zone, which the Cassandra driver would
    then store shifted unless that zone happens to be UTC.
    """
    columns = [
        F.unix_micros(F.col(c)).alias(c) if c in TIMESTAMPS else F.col(c) for c in V.VISITS_COLUMNS
    ]
    return [
        tuple(_utc(row[c]) if c in TIMESTAMPS else row[c] for c in V.VISITS_COLUMNS)
        for row in visits.select(columns).collect()
    ]


def _utc(micros: int | None) -> datetime | None:
    if micros is None:
        return None
    return datetime.fromtimestamp(micros / 1_000_000, tz=timezone.utc)


def _ms(t: datetime) -> int:
    """A timestamp as Cassandra keys it: milliseconds since the epoch (naive means UTC)."""
    aware = t if t.tzinfo is not None else t.replace(tzinfo=timezone.utc)
    return round(aware.timestamp() * 1000)


def _write(session: Any, execute_concurrent: Callable[..., Any], cql: str, params: list) -> None:
    statement = session.prepare(cql)
    results = execute_concurrent(session, [(statement, p) for p in params], concurrency=CONCURRENCY)
    failed = [result for success, result in results if not success]
    if failed:
        raise RuntimeError(f"{len(failed)} rows failed: {cql.split(' (')[0]}: {failed[0]}")


def stored_keys(session: Any, months: Sequence[str]) -> list[tuple[str, str, datetime, int]]:
    """(port, month, arrival, mmsi) of every visit visits_by_port_month holds in `months`."""
    partitions = session.execute("SELECT DISTINCT port, month FROM visits_by_port_month")
    wanted = set(months)
    out = []
    for port, month in partitions:
        if month in wanted:
            rows = session.execute(
                "SELECT arrival, mmsi FROM visits_by_port_month WHERE port = %s AND month = %s",
                (port, month),
            )
            out += [(port, month, arrival, mmsi) for arrival, mmsi in rows]
    return out


def load(
    session: Any,
    rows: Sequence[tuple[Any, ...]],
    execute_concurrent: Callable[..., Any],
    months: Sequence[str] | None = None,
) -> dict[str, int]:
    """Make both tables hold exactly `rows` in `months` (default: the rows' months), never empty.

    1. write every row to both tables (a row with the same key is replaced),
    2. delete from both tables the visits of `months` that are not in `rows`.
    Returns loaded (visits now in those months), deleted, and each table's total count.
    """
    months = sorted(set(months) if months is not None else {r[_COL["month"]] for r in rows})
    outside = sorted({r[_COL["month"]] for r in rows} - set(months))
    if outside:
        raise ValueError(f"rows of months not being loaded: {', '.join(outside)}")
    for table in TABLES:
        _write(session, execute_concurrent, INSERT_CQL[table], list(rows))

    new = {
        (r[_COL["port"]], r[_COL["month"]], _ms(r[_COL["arrival"]]), r[_COL["mmsi"]]) for r in rows
    }
    stale = [
        (port, month, arrival, mmsi)
        for port, month, arrival, mmsi in stored_keys(session, months)
        if (port, month, _ms(arrival), mmsi) not in new
    ]
    if stale:
        _write(session, execute_concurrent, DELETE_CQL["visits_by_port_month"], stale)
        _write(
            session,
            execute_concurrent,
            DELETE_CQL["stays_by_vessel"],
            [(mmsi, arrival, port) for port, _, arrival, mmsi in stale],
        )
    counts = {"loaded": len(stored_keys(session, months)), "deleted": len(stale)}
    for table in TABLES:
        counts[table] = session.execute(f"SELECT count(*) FROM {table}").one()[0]
    return counts


def connect(contact_points: list[str], port: int, keyspace: str) -> tuple[Any, Any]:
    """A cluster and a session on the keyspace. Imported here so tests need no driver."""
    from cassandra.cluster import Cluster

    cluster = Cluster(contact_points, port=port, connect_timeout=10)
    return cluster, cluster.connect(keyspace)


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--visits", default=r1.curated_path("visits"))
    p.add_argument(
        "--months",
        help="YYYY-MM,... to load (default: every month in the lake); other months keep their rows",
    )
    p.add_argument(
        "--cassandra",
        default=os.environ.get("CASSANDRA_CONTACT_POINTS", "cassandra"),
        help="contact points, comma-separated",
    )
    p.add_argument("--port", type=int, default=int(os.environ.get("CASSANDRA_PORT", "9042")))
    p.add_argument("--keyspace", default=os.environ.get("CASSANDRA_KEYSPACE", "portcongestion"))
    args = p.parse_args()

    spark = SparkSession.builder.appName("load-cassandra").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    visits = read_visits(spark, args.visits)
    if args.months:
        months = sorted(m.strip() for m in args.months.split(","))
        visits = visits.where(F.col("month").isin(months))
    else:
        months = sorted(r["month"] for r in visits.select("month").distinct().collect())
    rows = to_rows(visits)
    spark.stop()
    print(
        f"[load-cassandra] {len(rows)} visits of {', '.join(months)} from {args.visits}",
        flush=True,
    )

    from cassandra.concurrent import execute_concurrent

    cluster, session = connect(args.cassandra.split(","), args.port, args.keyspace)
    try:
        counts = load(session, rows, execute_concurrent, months)
    finally:
        cluster.shutdown()
    print(
        "[load-cassandra] " + " ".join(f"{t} {n}" for t, n in counts.items()),
        flush=True,
    )
    if counts["loaded"] != len(rows):
        print(f"[load-cassandra] FAILED: expected {len(rows)} visits in those months", flush=True)
        return 1
    if counts["visits_by_port_month"] != counts["stays_by_vessel"]:
        print(
            "[load-cassandra] FAILED: the two tables hold different numbers of visits", flush=True
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
