"""Score the live feed once: ETA, arrivals and ships in port for the next 6, 12 and 24 hours,
and the weather outlook for the next 48.

Run it a few minutes after each whole hour t (a CronJob, infra/k8s/spark/school/live-score/).

    in   /lake/raw/ais_position, ais_static   the live feed (kafka_to_lake.py), last LOOKBACK_DAYS
         <models>/eta/v=<newest>               training/train_eta.py
         <models>/congestion/v=<newest>        training/train_congestion.py
         /lake/raw/weather_forecast            the Open-Meteo forecasts (kafka_to_lake.py)
    out  /lake/curated/live_ships/day=...      one row per ship in view at t
         /lake/curated/live_forecast/day=...   one row per horizon: arrivals and ships in port
         /lake/curated/live_weather/day=...    one row per hour ahead: wind, waves, over the limits
         Cassandra ship_forecast_by_port, port_forecast_by_port, weather_outlook_by_port
         (with --cassandra), for the API

Everything is computed with the training code: the live rows are put in the DMA layout
(common.live.standardized) and go through the same visits, ships in view, destination class,
classifier, calibrator and ETA model. Live differs from the backtest in two ways, both named in
docs/live-scoring.md: the live feed only covers the box it is subscribed to, and the recent
traffic level is counted from the live visits.

Pick the models that match the live box: --models-root hdfs://.../models for the port box
(the default subscription), .../models/history once the subscription covers the history box.

Example:  spark-submit jobs/score_live.py --at 2026-12-09T10:00 --dry-run
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timedelta, timezone

from pyspark.ml import PipelineModel
from pyspark.ml.regression import IsotonicRegressionModel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import congestion as C
from common import esbjerg_r1 as r1
from common import eta_dataset as eta
from common import eta_planning as plan
from common import live
from common import occupancy as O
from common import visits as V
from common import weather as wx
from common.config import get_port, lake_path, load_ports, load_thresholds
from common.model_paths import latest_version
from training import train_congestion as TC
from training import train_eta as TE

LOOKBACK_DAYS = 8  # visits for minutes_since_departure and the recent traffic level
SHIP_COLUMNS = [
    "forecast_ts",
    "mmsi",
    "name",
    "type",
    "large",
    "lat",
    "lon",
    "sog",
    "distance_to_port_nm",
    "destination",
    *[f"p_arrive_{h}h" for h in C.HORIZONS_H],
    "eta",
    "eta_lower",
    "eta_upper",
]
FORECAST_COLUMNS = [
    "forecast_ts",
    "horizon_h",
    "arrivals",
    "large_arrivals",
    "in_port",
    "large_in_port",
    "in_port_now",
    "large_in_port_now",
    "ships_in_view",
    "level",
    "eta_version",
    "congestion_version",
]


# ------------------------------------------------------------------ models
def _list_dirs(spark: SparkSession, root: str) -> list[str]:
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(root)
    fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not fs.exists(path):
        return []
    return [s.getPath().getName() for s in fs.listStatus(path) if s.isDirectory()]


def read_metadata(spark: SparkSession, folder: str) -> dict:
    return json.loads(spark.read.text(f"{folder}/metadata").first()[0])


def load_models(spark: SparkSession, root: str) -> dict:
    """The newest ETA and congestion versions under root (…/eta, …/congestion)."""
    out = {}
    for kind in ("eta", "congestion"):
        version = latest_version(_list_dirs(spark, f"{root}/{kind}"))
        if version is None:
            raise SystemExit(f"no {kind} model under {root}/{kind}")
        folder = f"{root}/{kind}/{version}"
        out[kind] = {"version": version, "meta": read_metadata(spark, folder), "folder": folder}
    out["eta"]["model"] = PipelineModel.load(f"{out['eta']['folder']}/model")
    for h in C.HORIZONS_H:
        folder = out["congestion"]["folder"]
        out["congestion"][h] = (
            PipelineModel.load(f"{folder}/model_{h}h"),
            IsotonicRegressionModel.load(f"{folder}/calibrator_{h}h"),
        )
    return out


# ------------------------------------------------------------------ features
def live_rows(spark: SparkSession, days: list[str]) -> DataFrame:
    """The live feed of `days` in the DMA layout (common.live.standardized)."""
    on_days = F.col("day").isin(days)
    positions = spark.read.parquet(lake_path("raw", "ais_position")).where(on_days)
    positions = positions.where(
        F.col("lat").between(-90, 90) & F.col("lon").between(-180, 180) & F.col("mmsi").isNotNull()
    ).withColumn("sog", F.when(F.col("sog") < 102.3, F.col("sog")))
    # AIS sends course 360 for "not available": without this it would read as due north
    positions = positions.withColumn(
        "cog", F.when((F.col("cog") >= 0) & (F.col("cog") < 360), F.col("cog"))
    )
    static = spark.read.parquet(lake_path("raw", "ais_static")).where(on_days)
    return live.standardized(positions, static)


def ships_at(std: DataFrame, days: list[str], t: datetime, port) -> tuple[DataFrame, DataFrame]:
    """(ships in view at t with the ETA and congestion features, the visits of `days`)."""
    spark = std.sparkSession
    positions = r1.class_a_thinned(std, days).where(F.col("ts") < F.lit(t))
    visits = V.find_visits(std.where(F.col("ts") < F.lit(t)), days)
    times = spark.createDataFrame([(t,)], "forecast_ts timestamp")
    ships = C.ship_hours(positions, port).join(F.broadcast(times), "forecast_ts")
    ships = C.with_departures(ships, visits)

    # the ETA features ship_hours does not have
    recent = positions.where(F.col("ts") >= F.lit(t - timedelta(minutes=30)))
    sog_mean = recent.groupBy("mmsi").agg(F.avg("sog").alias("sog_mean_30min"))
    etas = r1.eta_messages(std, days).where(
        (F.col("eta_ts") <= F.lit(t))
        & (F.col("eta_ts") >= F.lit(t - timedelta(seconds=eta.ETA_LOOKBACK_S)))
    )
    last_eta = etas.groupBy("mmsi").agg(F.max_by("eta_dt", "eta_ts").alias("eta_broadcast"))
    names = positions.groupBy("mmsi").agg(F.max_by("name", "ts").alias("name"))
    speed = F.greatest(F.coalesce(F.col("sog"), F.lit(0.0)), F.lit(eta.MIN_SPEED_KN))
    ships = (
        ships.join(sog_mean, "mmsi", "left")
        .join(last_eta, "mmsi", "left")
        .join(names, "mmsi", "left")
        .withColumn(
            "broadcast_minutes_to_arrival",
            eta._minutes_between(F.col("position_ts"), F.col("eta_broadcast")),
        )
        .withColumn("distance_speed_minutes", F.col("distance_to_port_nm") / speed * F.lit(60.0))
    )
    return ships, visits


def traffic_level(visits: DataFrame, t: datetime, train_mean_24h, days_back: int) -> tuple:
    """(level, large_level): arrivals per day over the `days_back` days before t against the
    training mean (train_congestion.recent_level, from the live visits).

    1.0 when unknown: no training mean, or no arrivals at all (no live data yet, rather than a
    week without ships). With arrivals, a count of 0 large ones is kept, as in training.
    """
    arrivals = eta.arrivals_from_visits(visits).where(
        (F.col("arrival") > F.lit(t - timedelta(days=days_back))) & (F.col("arrival") <= F.lit(t))
    )
    r = arrivals.agg(F.count("*").alias("n"), F.sum(F.col("large").cast("int")).alias("l")).first()
    if not r["n"]:
        return 1.0, 1.0
    mean_all, mean_large = train_mean_24h
    level = (r["n"] / days_back) / mean_all if mean_all else 1.0
    large = ((r["l"] or 0) / days_back) / mean_large if mean_large else 1.0
    return level, large


# ------------------------------------------------------------------ scoring
def eta_inputs(ships: DataFrame) -> DataFrame:
    """The ships with their time-related features taken at the position, as in ETA training.

    The ETA model learned minutes to arrival from each snapshot's own time (eta_dataset), but
    ship_hours takes the hour of day and the time since departure at the forecast hour t, up
    to IN_VIEW_MIN after the position. The arrival classifiers keep those: they were trained
    on ship_hours.
    """
    age = eta._minutes_between(F.col("position_ts"), F.col("forecast_ts"))
    since = F.col("minutes_since_departure") - age  # negative: it left after the position
    return (
        ships.withColumn("hour_of_day", F.hour("position_ts").cast("double"))
        .withColumn("day_of_week", F.dayofweek("position_ts").cast("double"))
        .withColumn("minutes_since_departure", F.when(since >= 0, since))
    )


def score(ships: DataFrame, visits: DataFrame, models: dict, t: datetime, level: tuple):
    """(ship rows with SHIP_COLUMNS, forecast rows with FORECAST_COLUMNS) for the hour t."""
    spark = ships.sparkSession
    em, cm = models["eta"], models["congestion"]
    meta = em["meta"]
    switch = meta.get("near_port_switch") is not None
    etas = TE.in_minutes(
        TE.predict(em["model"], eta_inputs(ships), meta["target"], switch), meta["label"]
    )
    etas = TE.with_fallbacks(etas, meta.get("fallbacks") or [])
    etas = plan.with_range(etas, meta["ranges"])

    def after(minutes: str):
        # the model's minutes count from the position, like the snapshots it learned from
        return F.timestamp_seconds(
            eta._seconds(F.col("position_ts")) + F.col(minutes) * F.lit(60.0)
        )

    etas = etas.select(
        "mmsi",
        after(plan.PREDICTED).alias("eta"),
        after("range_lower_min").alias("eta_lower"),
        after("range_upper_min").alias("eta_upper"),
    )
    scored = ships.join(etas, "mmsi", "left")
    keep = [*ships.columns, "eta", "eta_lower", "eta_upper"]
    scored = scored.select(*keep)
    for h in C.HORIZONS_H:
        model, calibrator = cm[h]
        p = TC.calibrated(calibrator, TC.probability(model, scored))
        # keep only the columns before, plus the chance (the pipeline adds *_idx and *_imp)
        scored = p.select(*keep, F.col(TC.P).alias(f"p_arrive_{h}h"))
        keep = [*keep, f"p_arrive_{h}h"]
    scored = scored.cache()

    times = spark.createDataFrame(
        [(t, *level)], "forecast_ts timestamp, level double, large_level double"
    )
    stays = O.port_stays(visits)
    now = O.in_port(times, stays).cache()
    in_port_now = now.agg(
        F.count("*").alias("a"), F.sum(F.col("large").cast("int")).alias("l")
    ).first()
    occupancy = (cm["meta"].get("occupancy") or {}).get("survival")
    rows = []
    for h in C.HORIZONS_H:
        rates = cm["meta"]["rates"][f"{h}h"]
        unseen = {k: {int(hr): v for hr, v in r.items()} for k, r in rates["unseen"].items()}
        weekday = rates.get("weekday")
        p = F.col(f"p_arrive_{h}h")
        seen = scored.agg(
            F.coalesce(F.sum(p), F.lit(0.0)).alias("a"),
            F.coalesce(F.sum(F.when(F.col("large"), p)), F.lit(0.0)).alias("l"),
        ).first()
        extra = times.select(
            TC.unseen_now(unseen, weekday, "all").alias("a"),
            TC.unseen_now(unseen, weekday, "large").alias("l"),
        ).first()
        in_port = large_in_port = None
        if occupancy:
            stay = O.still_there(now, occupancy, h).first() if in_port_now["a"] else None
            w = O.group_weight(occupancy, h, F.col("type"))
            new = scored.agg(
                F.coalesce(F.sum(p * w), F.lit(0.0)).alias("a"),
                F.coalesce(F.sum(F.when(F.col("large"), p * w)), F.lit(0.0)).alias("l"),
            ).first()
            in_port = (
                (stay["_stay"] if stay else 0.0)
                + new["a"]
                + extra["a"] * O.mean_survival(occupancy["all"], h)
            )
            large_in_port = (
                (stay["_stay_large"] if stay else 0.0)
                + new["l"]
                + extra["l"] * O.mean_survival(occupancy["cargo_tanker"], h)
            )
        rows.append(
            (
                t,
                h,
                seen["a"] + extra["a"],
                seen["l"] + extra["l"],
                in_port,
                large_in_port,
                int(in_port_now["a"]),
                int(in_port_now["l"] or 0),
                scored.count(),
                level[0],
                em["version"],
                cm["version"],
            )
        )
    forecast = spark.createDataFrame(
        rows,
        "forecast_ts timestamp, horizon_h int, arrivals double, large_arrivals double, "
        "in_port double, large_in_port double, in_port_now int, large_in_port_now int, "
        "ships_in_view long, level double, eta_version string, congestion_version string",
    )
    return scored.select(*SHIP_COLUMNS), forecast


OUTLOOK_SCHEMA = (
    "forecast_ts timestamp, port string, issued_at timestamp, hour timestamp, "
    "wind_speed_kn double, wind_gust_kn double, wind_dir_deg double, wave_height_m double, "
    "wave_period_s double, gust_over boolean, wave_over boolean"
)


def weather_outlook(spark: SparkSession, t: datetime, port_id: str, thresholds) -> DataFrame:
    """The next max(outlook.horizons_hours) hours from the newest forecast issued by t."""
    days = [(t - timedelta(days=k)).strftime("%Y-%m-%d") for k in (1, 0)]
    try:
        raw = spark.read.parquet(lake_path("raw", "weather_forecast"))
    except Exception:  # no forecast recorded yet: the outlook is empty, the rest still runs
        return spark.createDataFrame([], OUTLOOK_SCHEMA)
    raw = raw.where(F.col("day").isin(days) & (F.col("port") == port_id))
    hours = max(thresholds.horizons_hours)
    rows = wx.outlook(
        wx.parse_forecasts(raw), t, hours, thresholds.gust_limit_kn, thresholds.wave_limit_m
    )
    return rows.withColumn("forecast_ts", F.lit(t)).select("forecast_ts", *wx.OUTLOOK_COLUMNS)


def weather_summary(rows: list, block_h: int = 6) -> list[str]:
    """Printable lines: per block of hours the strongest gust and highest waves, and the flags."""
    lines = []
    for i in range(0, len(rows), block_h):
        block = rows[i : i + block_h]
        gust = max((r.wind_gust_kn for r in block if r.wind_gust_kn is not None), default=None)
        wave = max((r.wave_height_m for r in block if r.wave_height_m is not None), default=None)
        flags = [
            name
            for name, hit in (
                ("gusts over limit", any(r.gust_over for r in block)),
                ("waves over limit", any(r.wave_over for r in block)),
            )
            if hit
        ]
        gust_txt = "-" if gust is None else f"{gust:4.0f} kn"
        wave_txt = "-" if wave is None else f"{wave:3.1f} m"
        lines.append(
            f"{block[0].hour:%d %H:%M}  gusts {gust_txt}  waves {wave_txt}  {', '.join(flags)}"
        )
    return lines


# ------------------------------------------------------------------ output
def write_lake(df: DataFrame, name: str, t: datetime) -> None:
    """Append to /lake/curated/<name>/day=<day of t>; a rerun for the same t replaces it."""
    day = t.strftime("%Y-%m-%d")
    out = df.withColumn("day", F.lit(day))
    path = lake_path("curated", name)
    existing = None
    try:
        existing = df.sparkSession.read.parquet(f"{path}/day={day}")
    except Exception:  # the first run of the day: nothing there yet
        existing = None
    if existing is not None:
        keep = existing.where(F.col("forecast_ts") != F.lit(t)).withColumn("day", F.lit(day))
        out = keep.select(*out.columns).unionByName(out).cache()
        out.count()  # read the old rows before their folder is replaced
    r1.replace_partitions(df.sparkSession, out, path, "day", [day])


SHIP_CQL = (
    "INSERT INTO ship_forecast_by_port (port, forecast_ts, mmsi, name, ship_type, large, lat, "
    "lon, sog, distance_nm, destination, p_arrive_6h, p_arrive_12h, p_arrive_24h, eta, "
    "eta_lower, eta_upper) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
)
WEATHER_CQL = (
    "INSERT INTO weather_outlook_by_port (port, forecast_ts, hour, issued_at, wind_speed_kn, "
    "wind_gust_kn, wind_dir_deg, wave_height_m, wave_period_s, gust_over, wave_over, "
    "gust_limit_kn, wave_limit_m) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
)
FORECAST_CQL = (
    "INSERT INTO port_forecast_by_port (port, forecast_ts, horizon_h, arrivals, large_arrivals, "
    "in_port, large_in_port, in_port_now, large_in_port_now, ships_in_view, level, "
    "eta_version, congestion_version) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
)


def _utc(ts):
    return None if ts is None else ts.replace(tzinfo=timezone.utc)


def write_cassandra(port_id: str, ships: list, forecast: list, weather: list, thresholds) -> None:
    from cassandra.cluster import Cluster
    from cassandra.concurrent import execute_concurrent_with_args
    from cassandra.query import BatchStatement

    points = os.environ.get("CASSANDRA_CONTACT_POINTS", "cassandra").split(",")
    cluster = Cluster(points, port=int(os.environ.get("CASSANDRA_PORT", "9042")))
    try:
        session = cluster.connect(os.environ.get("CASSANDRA_KEYSPACE", "portcongestion"))
        ship_stmt, fc_stmt = session.prepare(SHIP_CQL), session.prepare(FORECAST_CQL)
        wx_stmt = session.prepare(WEATHER_CQL)
        ship_args = [
            (
                port_id,
                _utc(r.forecast_ts),
                int(r.mmsi),
                r.name,
                r.type,
                r.large,
                r.lat,
                r.lon,
                r.sog,
                r.distance_to_port_nm,
                r.destination,
                r.p_arrive_6h,
                r.p_arrive_12h,
                r.p_arrive_24h,
                _utc(r.eta),
                _utc(r.eta_lower),
                _utc(r.eta_upper),
            )
            for r in ships
        ]
        fc_args = [(port_id, _utc(r.forecast_ts), *list(r)[1:]) for r in forecast]
        wx_args = [
            (
                port_id,
                _utc(r.forecast_ts),
                _utc(r.hour),
                _utc(r.issued_at),
                r.wind_speed_kn,
                r.wind_gust_kn,
                r.wind_dir_deg,
                r.wave_height_m,
                r.wave_period_s,
                r.gust_over,
                r.wave_over,
                thresholds.gust_limit_kn,
                thresholds.wave_limit_m,
            )
            for r in weather
        ]
        # Ships and weather first. The API picks the newest hour from port_forecast_by_port, so
        # its rows go last and in one batch: one partition, so all of them appear at once, and
        # only after the rest is in. A failed run leaves the previous hour as the newest.
        for stmt, args in ((ship_stmt, ship_args), (wx_stmt, wx_args)):
            for ok, result in execute_concurrent_with_args(session, stmt, args, concurrency=32):
                if not ok:
                    raise result
        batch = BatchStatement()
        for row in fc_args:
            batch.add(fc_stmt, row)
        session.execute(batch)
    finally:
        cluster.shutdown()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument(
        "--at", help="the hour to score, yyyy-MM-ddTHH:mm (default: the last whole hour)"
    )
    p.add_argument("--port", default="dkebj")
    p.add_argument(
        "--models-root",
        default=os.environ.get("HDFS_URI", "hdfs://namenode:8020").rstrip("/") + "/models",
        help="folder with eta/ and congestion/ (port box: …/models, history box: …/models/history)",
    )
    p.add_argument("--cassandra", action="store_true", help="also write the Cassandra tables")
    p.add_argument("--dry-run", action="store_true", help="print, write nothing")
    args = p.parse_args()

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    t = (
        datetime.fromisoformat(args.at)
        if args.at
        else now.replace(minute=0, second=0, microsecond=0)
    )
    days = [(t - timedelta(days=k)).strftime("%Y-%m-%d") for k in range(LOOKBACK_DAYS, -1, -1)]
    spark = SparkSession.builder.appName("score-live").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    port = get_port(load_ports(), args.port)
    models = load_models(spark, args.models_root.rstrip("/"))
    print(
        f"[live] t {t:%Y-%m-%d %H:%M} UTC, eta {models['eta']['version']}, "
        f"congestion {models['congestion']['version']}"
    )

    std = live_rows(spark, days).cache()
    ships, visits = ships_at(std, days, t, port)
    visits = visits.cache()
    train_mean = models["congestion"]["meta"].get("train_mean_24h") or [None, None]
    level = traffic_level(visits, t, train_mean, TC.LEVEL_DAYS)
    ship_rows, forecast = score(ships, visits, models, t, level)
    ship_list, fc_list = ship_rows.collect(), forecast.collect()
    thresholds = load_thresholds()
    weather = weather_outlook(spark, t, port.id, thresholds).cache()
    wx_list = weather.collect()

    print(f"[live] ships in view {len(ship_list)}, traffic level {level[0]:.2f} / {level[1]:.2f}")
    for r in fc_list:
        print(
            f"[live] next {r.horizon_h:>2} h: arrivals {r.arrivals:.1f} (large "
            f"{r.large_arrivals:.1f}); in port then {r.in_port or 0:.1f} (large "
            f"{r.large_in_port or 0:.1f}); in port now {r.in_port_now}"
        )
    likely = sorted(ship_list, key=lambda r: -(r.p_arrive_24h or 0))[:15]
    for r in likely:
        eta_txt = f"{r.eta:%d %H:%M}" if r.eta else "-"
        print(
            f"[live]   {r.mmsi:>10} {str(r.name)[:18]:<18} {str(r.type)[:9]:<9} "
            f"{r.distance_to_port_nm:6.1f} nm  dest {r.destination:<9} "
            f"p6 {r.p_arrive_6h:.2f} p24 {r.p_arrive_24h:.2f}  eta {eta_txt}"
        )
    issued = f"issued {wx_list[0].issued_at:%d %H:%M} UTC" if wx_list else "no forecast found"
    print(
        f"[live] weather next {len(wx_list)} h ({issued}; limits gusts "
        f"{thresholds.gust_limit_kn:g} kn, waves {thresholds.wave_limit_m:g} m):"
    )
    for line in weather_summary(wx_list):
        print(f"[live]   {line}")
    if not args.dry_run:
        write_lake(ship_rows, "live_ships", t)
        write_lake(forecast, "live_forecast", t)
        if wx_list:
            write_lake(weather, "live_weather", t)
        if args.cassandra:
            write_cassandra(port.id, ship_list, fc_list, wx_list, thresholds)
        print("[live] written")
    spark.stop()


if __name__ == "__main__":
    main()
