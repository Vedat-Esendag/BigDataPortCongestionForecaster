"""The curated visits -> the two visits tables in Cassandra, as a full reload (#21).

    in   /lake/curated/visits/month=<YYYY-MM>/   Parquet, VISITS_SCHEMA   jobs/esbjerg_visits.py
    out  visits_by_port_month, stays_by_vessel   cassandra/schema.cql     read by the API (#12)

Why not the Spark Cassandra connector: it has no release for Spark 4, and this image runs 4.2.
The visits are a few thousand rows, so the driver collects them and writes them with the Python
cassandra-driver (prepared statements, run concurrently).

Full reload: both tables are truncated, then every visit is written to both. Running it twice
gives the same rows. Afterwards both tables are counted; a count that doesn't match the lake
fails the job.

Example:  spark-submit jobs/load_cassandra.py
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
CONCURRENCY = 50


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


def load(
    session: Any,
    rows: Sequence[tuple[Any, ...]],
    execute_concurrent: Callable[..., Any],
) -> dict[str, int]:
    """Truncate both tables, write every row to both, and return each table's count."""
    for table in TABLES:
        session.execute(f"TRUNCATE {table}")
    for table in TABLES:
        statement = session.prepare(INSERT_CQL[table])
        results = execute_concurrent(
            session, [(statement, row) for row in rows], concurrency=CONCURRENCY
        )
        failed = [result for success, result in results if not success]
        if failed:
            raise RuntimeError(f"{len(failed)} rows failed to write to {table}: {failed[0]}")
    return {table: session.execute(f"SELECT count(*) FROM {table}").one()[0] for table in TABLES}


def connect(contact_points: list[str], port: int, keyspace: str) -> tuple[Any, Any]:
    """A cluster and a session on the keyspace. Imported here so tests need no driver."""
    from cassandra.cluster import Cluster

    cluster = Cluster(contact_points, port=port, connect_timeout=10)
    return cluster, cluster.connect(keyspace)


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--visits", default=r1.curated_path("visits"))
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
    rows = to_rows(read_visits(spark, args.visits))
    spark.stop()
    print(f"[load-cassandra] {len(rows)} visits from {args.visits}", flush=True)

    from cassandra.concurrent import execute_concurrent

    cluster, session = connect(args.cassandra.split(","), args.port, args.keyspace)
    try:
        counts = load(session, rows, execute_concurrent)
    finally:
        cluster.shutdown()
    print(
        "[load-cassandra] " + " ".join(f"{t} {n}" for t, n in counts.items()),
        flush=True,
    )
    if any(n != len(rows) for n in counts.values()):
        print(f"[load-cassandra] FAILED: expected {len(rows)} rows in each table", flush=True)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
