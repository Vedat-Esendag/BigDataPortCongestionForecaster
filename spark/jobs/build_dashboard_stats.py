"""M2: the figures of the dashboard's "Data and accuracy" page, as JSON documents in Cassandra.

    out  dashboard_stats ((name))   cassandra/schema.cql; GET /stats/{name} serves one

    name      from                                          what
    eta_test  <--model>/evaluation, <--model>/metadata       the test-split accuracy of the model
                                                            score-eta uses, by lead, with the 95 %
                                                            range of each median
    crew_eta  /lake/curated/eta_training_history_wx         arrival against the crew's own ETA,
                                                            at harbour entry, Aug to Nov
    eta_live  eta_runs_by_port, eta_ships_by_run,           every live heading_in ETA with its
              live_positions_by_run                         arrival (common/eta_live_check.py)
    pipeline  Kafka offsets, HDFS sizes, Cassandra counts   the numbers behind each pipeline step
    quality   vessel_profiles                               how full the vessel profiles are

Every Cassandra read names a partition key. Each document is built and written on its own: one
that fails is logged and left as it was, the others are still written, and the job exits 1.

Example:  spark-submit --py-files dist/common.zip jobs/build_dashboard_stats.py \
              --model hdfs://.../models/eta-vedat/v=20261212T045908Z --dry-run
Exit codes: 0 all written (or dry run), 1 any document failed.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import traceback
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable
from datetime import datetime, timedelta, timezone
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common import esbjerg_r1 as r1
from common import eta_live_check as C
from common import vessel_groups as G
from common import vessel_profiles as P
from common.config import lake_path
from common.dashboard_config import load_eta_range

TABLE = "dashboard_stats"
NAMES = ("eta_test", "crew_eta", "eta_live", "pipeline", "quality")
CREW_TABLE = "eta_training_history_wx"
TOPICS = ("ais.position", "ais.static", "weather.forecast", "weather.observation")
LAKE_ZONES = ("landing", "raw", "standardized", "curated", "quarantine")
LAKE_DATASETS = (
    ("landing", "dma"),
    ("raw", "ais_position"),
    ("raw", "ais_static"),
    ("standardized", "ais_positions/source=dma"),
    ("standardized", "ais_positions/source=dma_history"),
    ("curated", "visits"),
    ("curated", CREW_TABLE),
)
HOUR = 60.0


# ------------------------------------------------------------------ eta_test
def eta_test(evaluation: dict, metadata: dict, model: str) -> dict:
    """The evaluation record of the model in use, cut to what the page shows."""
    return {
        "model": model.rstrip("/").rsplit("/", 1)[-1],
        "created": evaluation.get("created"),
        "trained_on": evaluation.get("trained_on"),
        "test": evaluation.get("test"),
        "hybrid": metadata.get("hybrid", {}).get("rule"),
        "cutoff_min": metadata.get("hybrid", {}).get("cutoff_min"),
        "methods": ["distance_speed", "model", "hybrid", "crew_eta"],
        "bands": evaluation["all_rows"],
        "crew_bands": evaluation.get("crew_rows", []),
        "note": "absolute error in minutes; median with its 95 % range (median_lo, median_hi)",
    }


# ------------------------------------------------------------------ crew_eta
def crew_eta(entries: list[dict]) -> dict:
    """At harbour entry: arrival - crew ETA, per merchant, group, AIS type and month.

    entries: one dict per arrival (the snapshot nearest the arrival that had a crew ETA) with
    mmsi, arrival, type, length, delay_minutes (= arrival - crew ETA, minutes) and eta_passed.
    Negative: the vessel reached the harbour zone before the crew's ETA.
    """

    def figures(rows: list[dict]) -> dict:
        d = [r["delay_minutes"] for r in rows]
        n = len(d)
        share = lambda k: round(100.0 * k / n, 1) if n else None  # noqa: E731
        return {
            "arrivals": n,
            "median_min": C.median(d),
            "p25_min": C.percentile(d, 25),
            "p75_min": C.percentile(d, 75),
            "within_1h": sum(1 for x in d if abs(x) <= HOUR),
            "before_over_1h": sum(1 for x in d if x < -HOUR),
            "after_over_1h": sum(1 for x in d if x > HOUR),
            "within_1h_pct": share(sum(1 for x in d if abs(x) <= HOUR)),
            "crew_eta_already_past": sum(1 for r in rows if r["eta_passed"]),
        }

    def by(key: Callable[[dict], str]) -> list[dict]:
        groups: dict[str, list[dict]] = defaultdict(list)
        for r in entries:
            groups[key(r)].append(r)
        out = [{"key": k, **figures(v)} for k, v in groups.items()]
        return sorted(out, key=lambda x: (-x["arrivals"], x["key"]))

    group = lambda r: G.group_of(r["type"], r["length"], r.get("mmsi"))  # noqa: E731
    arrivals = [r["arrival"] for r in entries]
    return {
        "source": f"/lake/curated/{CREW_TABLE}",
        "first_arrival": min(arrivals, default=None),
        "last_arrival": max(arrivals, default=None),
        "meaning": "minutes from the crew ETA to reaching the harbour zone; negative: before it",
        "all": figures(entries),
        "by_merchant": by(lambda r: "merchant" if group(r) == G.MERCHANT else "other"),
        "by_group": by(group),
        "by_type": by(lambda r: r["type"] or "Undefined"),
        "by_month": sorted(by(lambda r: r["arrival"].strftime("%Y-%m")), key=lambda x: x["key"]),
    }


def crew_entries(spark: SparkSession, path: str) -> list[dict]:
    """Per arrival, the snapshot nearest the arrival that has a crew ETA."""
    from pyspark.sql import Window

    rows = spark.read.parquet(path).where(F.col("eta_broadcast").isNotNull())
    nearest = Window.partitionBy("block", "mmsi", "arrival").orderBy("minutes_to_arrival")
    entry = rows.withColumn("_k", F.row_number().over(nearest)).where(F.col("_k") == 1)
    out = entry.select(
        "mmsi",
        F.unix_micros("arrival").alias("arrival"),
        "type",
        "length",
        "delay_minutes",
        (F.col("eta_broadcast") < F.col("snapshot_ts")).alias("eta_passed"),
    ).collect()
    return [r.asDict() | {"arrival": _utc(r["arrival"])} for r in out]


# ------------------------------------------------------------------ eta_live
def eta_live(runs: list[dict], ships: list[dict], live: list[dict], eta_range: Any) -> dict:
    rows = C.predictions(runs, ships, live, eta_range)
    return {"summary": C.summarize(rows, eta_range), "rows": rows}


# ------------------------------------------------------------------ pipeline and quality
def kafka_last_24h(bootstrap: str, topics: Iterable[str], now: datetime) -> dict:
    """Messages per topic in the last 24 h: end offsets minus the offsets of 24 h ago."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "dashboard-stats-readonly",
                         "enable.auto.commit": False})  # fmt: skip
    since_ms = int((now - timedelta(hours=24)).timestamp() * 1000)
    out = {}
    try:
        meta = consumer.list_topics(timeout=10)
        for topic in topics:
            if topic not in meta.topics:
                out[topic] = None
                continue
            parts = [TopicPartition(topic, p, since_ms) for p in meta.topics[topic].partitions]
            starts = consumer.offsets_for_times(parts, timeout=10)
            total = 0
            for tp in starts:
                low, high = consumer.get_watermark_offsets(TopicPartition(topic, tp.partition),
                                                           timeout=10)  # fmt: skip
                start = tp.offset if tp.offset >= 0 else high  # -1: nothing that recent
                total += max(0, high - max(start, low))
            out[topic] = total
    finally:
        consumer.close()
    return out


def hdfs_sizes(spark: SparkSession) -> dict:
    """Bytes and files of each lake zone, some datasets, and the models (metadata only)."""
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()

    def summary(uri: str) -> dict | None:
        path = jvm.org.apache.hadoop.fs.Path(uri)
        fs = path.getFileSystem(conf)
        if not fs.exists(path):
            return None
        s = fs.getContentSummary(path)
        return {"bytes": int(s.getLength()), "files": int(s.getFileCount())}

    base = os.environ.get("HDFS_URI", "hdfs://namenode:8020").rstrip("/")
    return {
        "zones": {z: summary(lake_path(z)) for z in LAKE_ZONES},
        "datasets": {f"{z}/{d}": summary(lake_path(z, d)) for z, d in LAKE_DATASETS},
        "models": summary(f"{base}/models"),
    }


def pipeline(
    kafka: dict | str,
    hdfs: dict,
    runs: list[dict],
    live_rows: int,
    visits_rows: int,
    profiles: int,
) -> dict:
    return {
        "kafka_last_24h": kafka,
        "lake": hdfs,
        "cassandra": {
            "eta_runs": len(runs),
            "first_run": min((r["scored_at"] for r in runs), default=None),
            "last_run": max((r["scored_at"] for r in runs), default=None),
            "live_positions": live_rows,
            "eta_predictions": sum(r.get("heading_in") or 0 for r in runs),
            "visits": visits_rows,
            "vessel_profiles": profiles,
        },
    }


def quality(profiles: list[dict]) -> dict:
    """Profile fill rates and groups, and the vessels classified by hand (config overrides)."""
    seen = {int(p["mmsi"]) for p in profiles}
    hand = [
        {"mmsi": o.mmsi, "name": o.name, "group": o.group, "reason": o.reason}
        for o in G.OVERRIDE_LIST
        if o.mmsi in seen
    ]
    return {
        "profiles": len(profiles),
        "fill_pct": P.fill_rates(profiles),
        "by_group": dict(Counter(p["vessel_group"] for p in profiles).most_common()),
        "by_source": dict(Counter(p["sources"] for p in profiles).most_common()),
        "sar_aircraft": sum(1 for p in profiles if str(p["mmsi"]).startswith("111")),
        "classified_by_hand": hand,
    }


# ------------------------------------------------------------------ Cassandra
def read_runs(session: Any, port: str) -> tuple[list[dict], list[dict], list[dict]]:
    """Every run of the port, and every ship and live row of those runs (by partition key)."""
    from cassandra.concurrent import execute_concurrent_with_args

    runs = list(session.execute("SELECT * FROM eta_runs_by_port WHERE port = %s", (port,)))
    keys = [(port, r["scored_at"]) for r in runs]
    out = []
    for table in ("eta_ships_by_run", "live_positions_by_run"):
        statement = session.prepare(f"SELECT * FROM {table} WHERE port = ? AND scored_at = ?")
        rows: list[dict] = []
        for ok, result in execute_concurrent_with_args(session, statement, keys, concurrency=20):
            if not ok:
                raise RuntimeError(f"{table}: {result}")
            rows += list(result)
        out.append(rows)
    return runs, out[0], out[1]


def visit_count(session: Any, port: str) -> int:
    months = [
        r["month"]
        for r in session.execute("SELECT DISTINCT port, month FROM visits_by_port_month")
        if r["port"] == port
    ]
    statement = "SELECT count(*) AS n FROM visits_by_port_month WHERE port = %s AND month = %s"
    return sum(session.execute(statement, (port, m)).one()["n"] for m in months)


def write(session: Any, name: str, document: dict, updated_at: datetime) -> None:
    text = json.dumps(C.jsonable(document), separators=(",", ":"), allow_nan=False)
    session.execute(
        f"INSERT INTO {TABLE} (name, json, updated_at) VALUES (%s, %s, %s)",
        (name, text, updated_at),
    )


def _utc(micros: int | None) -> datetime | None:
    return None if micros is None else datetime.fromtimestamp(micros / 1_000_000, tz=timezone.utc)


def _read_json(spark: SparkSession, path: str) -> dict:
    """A JSON object written by Spark as text (one or more part files of lines)."""
    return json.loads("".join(r.value for r in spark.read.text(path).collect()))


def connect(contact_points: list[str], port: int, keyspace: str) -> tuple[Any, Any]:
    """A cluster and a session on the keyspace, rows as dicts. Imported here so tests need no
    driver."""
    from cassandra.cluster import Cluster
    from cassandra.query import dict_factory

    cluster = Cluster(contact_points, port=port, connect_timeout=10)
    session = cluster.connect(keyspace)
    session.row_factory = dict_factory
    return cluster, session


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--model", required=True, help="the v=... folder score-eta uses")
    p.add_argument("--port", default="dkebj")
    p.add_argument("--only", help="comma-separated names to build (default: all)")
    p.add_argument("--dry-run", action="store_true", help="build and print sizes, write nothing")
    p.add_argument("--kafka", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"))
    p.add_argument("--cassandra", default=os.environ.get("CASSANDRA_CONTACT_POINTS", "cassandra"))
    p.add_argument(
        "--cassandra-port", type=int, default=int(os.environ.get("CASSANDRA_PORT", "9042"))
    )
    p.add_argument("--keyspace", default=os.environ.get("CASSANDRA_KEYSPACE", "portcongestion"))
    args = p.parse_args(argv)
    names = args.only.split(",") if args.only else list(NAMES)
    unknown = set(names) - set(NAMES)
    if unknown:
        p.error(f"unknown names: {', '.join(sorted(unknown))}")

    spark = SparkSession.builder.appName("build-dashboard-stats").getOrCreate()
    now = datetime.now(timezone.utc)
    eta_range = load_eta_range()
    cluster, session = connect(args.cassandra.split(","), args.cassandra_port, args.keyspace)
    failed = []
    try:
        cache: dict[str, Any] = {}

        def runs() -> tuple[list[dict], list[dict], list[dict]]:
            if "runs" not in cache:
                cache["runs"] = read_runs(session, args.port)
            return cache["runs"]

        def profiles() -> list[dict]:
            if "profiles" not in cache:
                cache["profiles"] = list(session.execute(
                    "SELECT * FROM vessel_profiles WHERE port = %s", (args.port,)))  # fmt: skip
            return cache["profiles"]

        def kafka() -> dict | str:
            try:
                return kafka_last_24h(args.kafka, TOPICS, now)
            except Exception as error:  # Kafka down must not hide the other numbers
                return f"not available: {error}"

        build: dict[str, Callable[[], dict]] = {
            "eta_test": lambda: eta_test(
                _read_json(spark, f"{args.model}/evaluation"),
                _read_json(spark, f"{args.model}/metadata"),
                args.model,
            ),
            "crew_eta": lambda: crew_eta(crew_entries(spark, r1.curated_path(CREW_TABLE))),
            "eta_live": lambda: eta_live(*runs(), eta_range),
            "pipeline": lambda: pipeline(
                kafka(),
                hdfs_sizes(spark),
                runs()[0],
                len(runs()[2]),
                visit_count(session, args.port),
                len(profiles()),
            ),
            "quality": lambda: quality(profiles()),
        }
        for name in names:
            try:
                document = build[name]()
                size = len(json.dumps(C.jsonable(document), separators=(",", ":")))
                if args.dry_run:
                    print(f"[dashboard-stats] {name}: {size} bytes (dry run)", flush=True)
                else:
                    write(session, name, document, now)
                    print(f"[dashboard-stats] {name}: wrote {size} bytes", flush=True)
            except Exception:
                failed.append(name)
                print(f"[dashboard-stats] {name}: FAILED", flush=True)
                traceback.print_exc()
    finally:
        cluster.shutdown()
    if failed:
        print(f"[dashboard-stats] failed: {', '.join(failed)}", flush=True)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
