"""#78: score the ships near Esbjerg once, from the live feed, and write the forecast to Cassandra.

    in   /lake/raw/ais_position, ais_static   the live feed (kafka_to_lake.py), --lookback-days
         --model (a v=... folder)             training/evaluate_eta.py test: the model and its
                                              metadata, with the committed hybrid and selection
    out  eta_ships_by_run       one row per ship near port at --at: status, ETA and typical error
         live_positions_by_run  one row per ship seen in the port box in the last 30 minutes:
                                its last position and status, for the map (#81)
         eta_runs_by_port       one row per run: when, how many ships, which model and code
         (cassandra/schema.cql; the API's /forecast and /live read the newest run, #79, #81)

Each ship near port (common.eta_live.ships_near_port: a position in the last 30 minutes, outside
the harbour) gets the features the model was trained on, computed by the training table's code
on the live rows put in the DMA layout (common.live, adapted from PR #65). Ships heading in get
the hybrid ETA (distance / speed under the cutoff, else the model) and its typical error; the
others get the status waiting_off_port or leaving and no ETA.

The ship rows and the live positions go in first, both are counted, and the run row goes in last,
so a reader that starts from the newest run always finds all its ships and positions.

Example:  spark-submit --py-files dist/common.zip,dist/training.zip jobs/score_eta.py \
              --model hdfs://.../models/eta-vedat/v=20261212T045908Z --dry-run
Exit codes: 0 scored (and written, unless --dry-run), 1 failed.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections import Counter
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import esbjerg_r1 as r1
from common import eta_live as L
from common import eta_planning as plan
from common import live
from common import visits as V
from common.config import get_port, load_ports
from common.model_paths import latest_version
from training import train_eta as TE

MODEL_ROOT = "/models/eta-vedat"  # #77's model folder; the Job passes --model explicitly
LOOKBACK_DAYS = 8  # visits for minutes_since_departure; ETAs up to 3 days old
CONCURRENCY = 50
SHIPS_TABLE = "eta_ships_by_run"
LIVE_TABLE = "live_positions_by_run"
RUNS_TABLE = "eta_runs_by_port"
RUN_COLUMNS = [
    "port",
    "scored_at",
    "data_until",
    "ships",
    "heading_in",
    "waiting_off_port",
    "leaving",
    "model_version",
    "model_git_sha",
    "scorer_git_sha",
    "scorer_image",
    "hybrid",
]


def insert_cql(table: str, columns: Sequence[str]) -> str:
    return f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)})"


# ------------------------------------------------------------------ model
def _list_dirs(spark: SparkSession, root: str) -> list[str]:
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(root)
    fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not fs.exists(path):
        return []
    return [s.getPath().getName() for s in fs.listStatus(path) if s.isDirectory()]


def model_folder(spark: SparkSession, model: str | None, root: str) -> str:
    """--model as given, else the newest complete v=... folder under --model-root."""
    if model:
        return model.rstrip("/")
    version = latest_version(_list_dirs(spark, root))
    if version is None:
        raise SystemExit(f"no model under {root}")
    return f"{root.rstrip('/')}/{version}"


def read_metadata(spark: SparkSession, folder: str) -> dict:
    return json.loads(spark.read.text(f"{folder}/metadata").first()[0])


def check_metadata(meta: dict) -> None:
    """The model must be one evaluate_eta.py saved: minutes to arrival, a hybrid, a selection."""
    if meta.get("label") != "minutes_to_arrival":
        raise SystemExit(f"model label is {meta.get('label')!r}, not minutes_to_arrival")
    for key in ("hybrid", "selection", "target"):
        if key not in meta:
            raise SystemExit(f"model metadata has no {key!r}: not saved by evaluate_eta.py test")


# ------------------------------------------------------------------ scoring
def days_back(t: datetime, n: int) -> list[str]:
    """The UTC days from n days before t up to t's own day."""
    last = t.date()
    return [(last - timedelta(days=k)).isoformat() for k in range(n, -1, -1)]


def scored(model: PipelineModel, meta: dict, ships: DataFrame) -> DataFrame:
    """The model's minutes and the hybrid's (evaluate_eta.final_answer), and which part answered.

    predicted_minutes: the hybrid with any fallback cells; model_minutes: the model alone.
    """
    out = TE.in_minutes(TE.predict(model, ships, meta["target"], switch=False), meta["label"])
    out = out.withColumn("model_minutes", F.col(plan.PREDICTED))
    hybrid = meta["hybrid"]
    cutoff, kn = float(hybrid["cutoff_min"]), hybrid.get("min_closing_kn")
    out = TE.with_hybrid(out, cutoff, kn)
    out = TE.with_fallbacks(out, meta.get("fallbacks") or [])
    # the hybrid's gate (train_eta.hybrid_answer), or a fallback cell that replaced the model
    gate = (TE.baseline() < F.lit(cutoff)) if cutoff > 0 else F.lit(False)
    if kn is not None:
        gate = gate & F.coalesce(F.col("closing_speed_kn") >= F.lit(float(kn)), F.lit(False))
    by_distance = gate | (F.col(plan.PREDICTED) != F.col("model_minutes"))
    return out.withColumn(
        "method",
        F.when(F.coalesce(by_distance, F.lit(False)), F.lit(L.DISTANCE_SPEED)).otherwise(
            F.lit(L.MODEL)
        ),
    )


def ship_rows(rows: list, meta: dict) -> list[dict]:
    """The scored ships as dicts with eta_live.SHIP_COLUMNS: a status, and if heading in an ETA."""
    kn = float(meta["hybrid"]["min_closing_kn"])
    edges = meta["evaluation_config"]["bands_min"]
    errors = L.typical_errors(meta["selection"], edges)
    out = []
    for r in rows:
        state = L.status(r["closing_speed_kn"], kn)
        eta = error = minutes = how = None
        if state == L.HEADING_IN and r[plan.PREDICTED] is not None:
            minutes = float(r[plan.PREDICTED])
            error = L.typical_error(minutes, edges, errors)
            eta = r["snapshot_ts"] + timedelta(minutes=minutes)
            how = r["method"]
        out.append(
            {
                "mmsi": int(r["mmsi"]),
                "name": r["name"],
                "ship_type": r["type"],
                "large": r["large"],
                "destination": r["destination"],
                "position_ts": r["snapshot_ts"],
                "lat": r["lat"],
                "lon": r["lon"],
                "sog": r["sog"],
                "cog": r["cog"],
                "distance_nm": r["distance_to_port_nm"],
                "closing_speed_kn": r["closing_speed_kn"],
                "status": state,
                "eta": eta,
                "typical_error_min": error,
                "minutes_to_arrival": minutes,
                "method": how,
                "crew_eta": r["eta_broadcast"],
            }
        )
    return sorted(out, key=lambda s: (L.STATUSES.index(s["status"]), s["distance_nm"]))


def run_row(
    port: str, t: datetime, data_until: datetime | None, ships: list[dict], folder: str, meta: dict
) -> dict:
    counts = Counter(s["status"] for s in ships)
    hybrid = meta["hybrid"]
    return {
        "port": port,
        "scored_at": t,
        "data_until": data_until,
        "ships": len(ships),
        "heading_in": counts[L.HEADING_IN],
        "waiting_off_port": counts[L.WAITING],
        "leaving": counts[L.LEAVING],
        "model_version": folder.rstrip("/").rsplit("/", 1)[-1],
        "model_git_sha": (meta.get("build") or {}).get("git_sha"),
        "scorer_git_sha": os.environ.get("GIT_SHA"),
        "scorer_image": os.environ.get("SPARK_IMAGE"),
        "hybrid": json.dumps(
            {k: hybrid.get(k) for k in ("gate", "cutoff_min", "min_closing_kn")}, sort_keys=True
        ),
    }


def live_rows(rows: list) -> list[dict]:
    """The live positions as dicts with eta_live.LIVE_COLUMNS, by status, then MMSI."""
    out = [
        {
            **{c: r[c] for c in L.LIVE_COLUMNS},
            "mmsi": int(r["mmsi"]),
            "position_ts": utc_naive(r["position_ts"]),
        }
        for r in rows
    ]
    return sorted(out, key=lambda p: (L.LIVE_STATUSES.index(p["status"]), p["mmsi"]))


def utc_naive(ts: datetime | None) -> datetime | None:
    """Spark hands back naive datetimes in the session zone (UTC here); mark them as UTC."""
    if ts is None:
        return None
    return ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)


# ------------------------------------------------------------------ Cassandra
def write(
    session: Any,
    port: str,
    ships: list[dict],
    positions: list[dict],
    run: dict,
    execute_concurrent: Callable[..., Any],
) -> tuple[int, int]:
    """Write the ships and the live positions, count both, then write the run row.

    Return how many ships and positions the run's partitions hold.
    """
    parts = ((SHIPS_TABLE, L.SHIP_COLUMNS, ships), (LIVE_TABLE, L.LIVE_COLUMNS, positions))
    for table, columns, rows in parts:
        _insert_all(session, table, columns, rows, port, run["scored_at"], execute_concurrent)
    # The API treats the run row as the publication marker. A retry can leave
    # extra rows in these partitions, even if every insert above succeeded.
    counts = []
    for table, _, rows in parts:
        count = session.execute(
            f"SELECT count(*) FROM {table} WHERE port = %s AND scored_at = %s",
            (port, run["scored_at"]),
        ).one()[0]
        if count != len(rows):
            raise RuntimeError(
                f"Expected {len(rows)} rows in {table}, found {count}. Run not published."
            )
        counts.append(count)
    session.execute(
        session.prepare(insert_cql(RUNS_TABLE, RUN_COLUMNS)), tuple(run[c] for c in RUN_COLUMNS)
    )
    return counts[0], counts[1]


def _insert_all(
    session: Any,
    table: str,
    columns: Sequence[str],
    rows: list[dict],
    port: str,
    scored_at: datetime,
    execute_concurrent: Callable[..., Any],
) -> None:
    statement = session.prepare(insert_cql(table, ["port", "scored_at", *columns]))
    params = [(statement, (port, scored_at, *(r[c] for c in columns))) for r in rows]
    results = execute_concurrent(session, params, concurrency=CONCURRENCY)
    failed = [result for success, result in results if not success]
    if failed:
        raise RuntimeError(f"{len(failed)} rows failed to write to {table}: {failed[0]}")


def connect(contact_points: list[str], port: int, keyspace: str) -> tuple[Any, Any]:
    """A cluster and a session on the keyspace. Imported here so tests need no driver."""
    from cassandra.cluster import Cluster

    cluster = Cluster(contact_points, port=port, connect_timeout=10)
    return cluster, cluster.connect(keyspace)


# ------------------------------------------------------------------ output
def _hm(ts: datetime | None) -> str:
    return ts.strftime("%d %H:%M") if ts else "-"


def _num(value: float | None) -> float:
    return float("nan") if value is None else value


def print_ships(ships: list[dict]) -> None:
    for s in ships:
        line = (
            f"[score-eta]   {s['mmsi']:>9} {str(s['name'] or '')[:20]:<20} "
            f"{str(s['ship_type'] or '')[:10]:<10} {s['distance_nm']:5.1f} nm "
            f"{_num(s['sog']):5.1f} kn closing {_num(s['closing_speed_kn']):6.1f} kn  "
            f"{s['status']:<16}"
        )
        if s["eta"]:
            error = f"typical error {s['typical_error_min']:.0f} min"
            line += f" eta {_hm(s['eta'])} ({error}) by {s['method']}"
        print(line, flush=True)


def parse_at(value: str | None) -> datetime:
    """--at as a UTC time (naive input is UTC); default now, to the minute."""
    if not value:
        return datetime.now(timezone.utc).replace(second=0, microsecond=0)
    t = datetime.fromisoformat(value)
    return t.replace(tzinfo=timezone.utc) if t.tzinfo is None else t.astimezone(timezone.utc)


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--at", help="score as of this UTC time, YYYY-MM-DDTHH:MM (default: now)")
    p.add_argument("--model", help="the model folder, .../v=<UTC time> (default: the newest)")
    p.add_argument(
        "--model-root",
        default=f"{os.environ.get('HDFS_URI', 'hdfs://namenode:8020').rstrip('/')}{MODEL_ROOT}",
        help="where to look for the newest model without --model",
    )
    p.add_argument("--port", default=V.PORT_ID)
    p.add_argument("--lookback-days", type=int, default=LOOKBACK_DAYS)
    p.add_argument("--dry-run", action="store_true", help="print only, write nothing")
    p.add_argument(
        "--cassandra",
        default=os.environ.get("CASSANDRA_CONTACT_POINTS", "cassandra"),
        help="contact points, comma-separated",
    )
    p.add_argument(
        "--cassandra-port", type=int, default=int(os.environ.get("CASSANDRA_PORT", "9042"))
    )
    p.add_argument("--keyspace", default=os.environ.get("CASSANDRA_KEYSPACE", "portcongestion"))
    args = p.parse_args()

    t = parse_at(args.at)
    t_naive = t.replace(tzinfo=None)  # Spark's session zone is UTC
    spark = SparkSession.builder.appName("score-eta").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    port = get_port(load_ports(), args.port)

    folder = model_folder(spark, args.model, args.model_root)
    meta = read_metadata(spark, folder)
    check_metadata(meta)
    model = PipelineModel.load(f"{folder}/model")
    print(f"[score-eta] at {t:%Y-%m-%d %H:%M} UTC, port {port.id}, model {folder}", flush=True)
    print(
        f"[score-eta] model built from {(meta.get('build') or {}).get('git_sha')}, "
        f"hybrid {meta['hybrid']['gate']} {meta['hybrid']['cutoff_min']:g} min "
        f"{meta['hybrid']['min_closing_kn']:g} kn",
        flush=True,
    )

    days = days_back(t, args.lookback_days)
    std = live.read_standardized(spark, days).where(F.col("ts") <= F.lit(t_naive)).cache()
    data_until = std.agg(F.max("ts")).first()[0]
    positions = r1.class_a_thinned(std, days)
    visits = V.find_visits(std, days)
    etas = r1.eta_messages(std, days)
    ships = L.features(positions, visits, etas, port, t_naive)
    rows = scored(model, meta, ships).collect()
    kn = float(meta["hybrid"]["min_closing_kn"])
    positions = live_rows(L.live_positions(std, t_naive, port, kn).collect())
    spark.stop()

    out = ship_rows(rows, meta)
    for s in out:
        for c in ("position_ts", "eta", "crew_eta"):
            s[c] = utc_naive(s[c])
    run = run_row(port.id, t, utc_naive(data_until), out, folder, meta)
    print(
        f"[score-eta] live data {days[0]}..{days[-1]}, newest position {_hm(run['data_until'])}; "
        f"ships near port {run['ships']}: heading in {run['heading_in']}, "
        f"waiting off port {run['waiting_off_port']}, leaving {run['leaving']}",
        flush=True,
    )
    print_ships(out)
    seen = Counter(p["status"] for p in positions)
    print(
        f"[score-eta] live positions in the port box {len(positions)}: "
        + ", ".join(f"{status} {seen[status]}" for status in L.LIVE_STATUSES),
        flush=True,
    )
    if args.dry_run:
        print("[score-eta] dry run: nothing written", flush=True)
        return 0

    from cassandra.concurrent import execute_concurrent

    cluster, session = connect(args.cassandra.split(","), args.cassandra_port, args.keyspace)
    try:
        n, m = write(session, port.id, out, positions, run, execute_concurrent)
    finally:
        cluster.shutdown()
    print(
        f"[score-eta] wrote {SHIPS_TABLE} {n} rows, {LIVE_TABLE} {m} rows and {RUNS_TABLE} 1 row",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
