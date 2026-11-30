"""Build point-in-time ETA training rows from normalized AIS and forecast tables."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

SAMPLE_KEY = ("mmsi", "port", "actual_arrival", "horizon_hours")

POSITION_COLUMNS = ("mmsi", "event_time", "received_time", "lat", "lon", "sog")
STATIC_COLUMNS = (
    "mmsi",
    "event_time",
    "received_time",
    "eta_broadcast",
    "ship_type",
    "length_m",
    "draught_m",
)
ARRIVAL_COLUMNS = ("mmsi", "port", "actual_arrival", "port_lat", "port_lon")
WEATHER_COLUMNS = (
    "port",
    "weather_issue_time",
    "weather_valid_time",
    "wind_speed_kn",
    "wave_height_m",
)


@dataclass(frozen=True)
class EtaSampleSources:
    positions: DataFrame
    static: DataFrame
    arrivals: DataFrame
    weather: DataFrame


def _require_columns(frame: DataFrame, label: str, required: tuple[str, ...]) -> None:
    missing = sorted(set(required) - set(frame.columns))
    if missing:
        raise ValueError(f"{label} input is missing columns: {', '.join(missing)}")


def _require_timestamps(frame: DataFrame, label: str, columns: tuple[str, ...]) -> None:
    for column in columns:
        if not isinstance(frame.schema[column].dataType, TimestampType):
            raise TypeError(f"{label} column {column!r} must be a timestamp")


def prepare_eta_samples(
    positions: DataFrame,
    static: DataFrame,
    arrivals: DataFrame,
    weather: DataFrame,
    *,
    horizons_hours: tuple[int, ...] = (24, 48),
    max_position_age_minutes: int = 30,
    max_static_age_days: int = 7,
    weather_valid_tolerance_minutes: int = 60,
) -> DataFrame:
    """Create one row per arrival/horizon using only inputs available at prediction time.

    The input tables use normalized columns: position and static rows retain their AIS event
    timestamps; arrivals contain a trusted first-entry label and port center; weather is flattened
    to one row per forecast issue and valid time. Forecast rows without a usable match are retained
    with null weather, so downstream evaluation can report the paired-cohort exclusion count.
    """
    if not horizons_hours or any(horizon <= 0 for horizon in horizons_hours):
        raise ValueError("horizons_hours must contain positive integers")
    if len(set(horizons_hours)) != len(horizons_hours):
        raise ValueError("horizons_hours must not contain duplicates")
    if max_position_age_minutes < 1 or max_static_age_days < 1:
        raise ValueError("maximum source ages must be positive")
    if weather_valid_tolerance_minutes < 0:
        raise ValueError("weather_valid_tolerance_minutes must not be negative")

    _require_columns(positions, "positions", POSITION_COLUMNS)
    _require_columns(static, "static", STATIC_COLUMNS)
    _require_columns(arrivals, "arrivals", ARRIVAL_COLUMNS)
    _require_columns(weather, "weather", WEATHER_COLUMNS)
    _require_timestamps(positions, "positions", ("event_time", "received_time"))
    _require_timestamps(static, "static", ("event_time", "received_time", "eta_broadcast"))
    _require_timestamps(arrivals, "arrivals", ("actual_arrival",))
    _require_timestamps(
        weather,
        "weather",
        ("weather_issue_time", "weather_valid_time"),
    )

    duplicate_arrival = (
        arrivals.groupBy("mmsi", "port", "actual_arrival")
        .count()
        .where(F.col("count") > 1)
        .limit(1)
        .count()
    )
    if duplicate_arrival:
        raise ValueError("arrivals must be unique by mmsi, port, and actual_arrival")

    candidates: DataFrame | None = None
    for horizon in horizons_hours:
        horizon_rows = (
            arrivals.select(*ARRIVAL_COLUMNS)
            .withColumn("horizon_hours", F.lit(horizon))
            .withColumn(
                "prediction_time",
                F.col("actual_arrival") - F.expr(f"INTERVAL {horizon} HOURS"),
            )
        )
        candidates = horizon_rows if candidates is None else candidates.unionByName(horizon_rows)
    if candidates is None:
        raise ValueError("at least one prediction horizon is required")

    key_columns = list(SAMPLE_KEY)
    position_condition = (
        (F.col("s.mmsi") == F.col("p.mmsi"))
        & (F.col("p.event_time") <= F.col("s.prediction_time"))
        & (
            F.col("p.event_time")
            >= F.col("s.prediction_time") - F.expr(f"INTERVAL {max_position_age_minutes} MINUTES")
        )
    )
    position_matches = (
        candidates.alias("s")
        .join(positions.alias("p"), position_condition, "inner")
        .withColumn(
            "_position_rank",
            F.row_number().over(
                Window.partitionBy(*(F.col(f"s.{column}") for column in key_columns)).orderBy(
                    F.col("p.event_time").desc(),
                    F.col("p.received_time").desc_nulls_last(),
                )
            ),
        )
        .where(F.col("_position_rank") == 1)
        .select(
            *(F.col(f"s.{column}").alias(column) for column in key_columns),
            F.col("s.prediction_time").alias("prediction_time"),
            F.col("s.port_lat").alias("port_lat"),
            F.col("s.port_lon").alias("port_lon"),
            F.col("p.lat").alias("last_lat"),
            F.col("p.lon").alias("last_lon"),
        )
    )

    speed_matches = (
        candidates.alias("s")
        .join(
            positions.alias("p"),
            (F.col("s.mmsi") == F.col("p.mmsi"))
            & (F.col("p.event_time") <= F.col("s.prediction_time"))
            & (F.col("p.event_time") >= F.col("s.prediction_time") - F.expr("INTERVAL 30 MINUTES")),
            "inner",
        )
        .select(
            *(F.col(f"s.{column}").alias(column) for column in key_columns),
            F.col("p.sog").alias("sog"),
        )
        .groupBy(*key_columns)
        .agg(F.avg("sog").alias("sog_mean_30min"))
    )
    positioned = position_matches.join(speed_matches, key_columns, "left")

    static_condition = (
        (F.col("s.mmsi") == F.col("v.mmsi"))
        & F.col("v.eta_broadcast").isNotNull()
        & (F.col("v.event_time") <= F.col("s.prediction_time"))
        & (
            F.col("v.event_time")
            >= F.col("s.prediction_time") - F.expr(f"INTERVAL {max_static_age_days} DAYS")
        )
    )
    static_matches = (
        candidates.alias("s")
        .join(static.alias("v"), static_condition, "inner")
        .withColumn(
            "_static_rank",
            F.row_number().over(
                Window.partitionBy(*(F.col(f"s.{column}") for column in key_columns)).orderBy(
                    F.col("v.event_time").desc(),
                    F.col("v.received_time").desc_nulls_last(),
                )
            ),
        )
        .where(F.col("_static_rank") == 1)
        .select(
            *(F.col(f"s.{column}").alias(column) for column in key_columns),
            F.col("v.eta_broadcast").alias("broadcast_eta"),
            F.col("v.ship_type").cast("string").alias("ship_type"),
            F.col("v.length_m").alias("length_m"),
            F.col("v.draught_m").alias("draught_m"),
        )
    )
    base = positioned.join(static_matches, key_columns, "inner").where(
        F.col("broadcast_eta") > F.col("prediction_time")
    )

    weather_gap_micros = F.abs(
        F.unix_micros("w.weather_valid_time") - F.unix_micros("s.broadcast_eta")
    )
    weather_condition = (
        (F.col("s.port") == F.col("w.port"))
        & (F.col("w.weather_issue_time") <= F.col("s.prediction_time"))
        & (weather_gap_micros <= F.lit(weather_valid_tolerance_minutes * 60 * 1_000_000))
    )
    weather_matches = (
        base.alias("s")
        .join(weather.alias("w"), weather_condition, "left")
        .withColumn(
            "_weather_rank",
            F.row_number().over(
                Window.partitionBy(*(F.col(f"s.{column}") for column in key_columns)).orderBy(
                    F.col("w.weather_issue_time").desc_nulls_last(),
                    weather_gap_micros.asc_nulls_last(),
                )
            ),
        )
        .where(F.col("_weather_rank") == 1)
        .select(
            *(F.col(f"s.{column}").alias(column) for column in key_columns),
            F.col("s.prediction_time").alias("prediction_time"),
            F.col("s.broadcast_eta").alias("broadcast_eta"),
            F.col("s.port_lat").alias("port_lat"),
            F.col("s.port_lon").alias("port_lon"),
            F.col("s.last_lat").alias("last_lat"),
            F.col("s.last_lon").alias("last_lon"),
            F.col("s.sog_mean_30min").alias("sog_mean_30min"),
            F.col("s.ship_type").alias("ship_type"),
            F.col("s.length_m").alias("length_m"),
            F.col("s.draught_m").alias("draught_m"),
            F.col("w.weather_issue_time").alias("weather_issue_time"),
            F.col("w.weather_valid_time").alias("weather_valid_time"),
            F.col("w.wind_speed_kn").alias("wind_speed_kn"),
            F.col("w.wave_height_m").alias("wave_height_m"),
        )
    )

    lat = F.radians("last_lat")
    port_lat = F.radians("port_lat")
    lon_delta = F.radians(F.col("port_lon") - F.col("last_lon"))
    cosine_distance = F.sin(lat) * F.sin(port_lat) + F.cos(lat) * F.cos(port_lat) * F.cos(lon_delta)
    return (
        weather_matches.withColumn(
            "distance_to_port_nm",
            F.acos(F.least(F.lit(1.0), F.greatest(F.lit(-1.0), cosine_distance))) * F.lit(3440.065),
        )
        .withColumn(
            "hours_to_broadcast_eta",
            (F.unix_micros("broadcast_eta") - F.unix_micros("prediction_time")).cast("double")
            / F.lit(3_600_000_000),
        )
        .withColumn("hour_of_day", F.hour("prediction_time").cast("double"))
        .withColumn("day_of_week", F.dayofweek("prediction_time").cast("double"))
        .select(
            "mmsi",
            "port",
            "horizon_hours",
            "prediction_time",
            "actual_arrival",
            "broadcast_eta",
            "distance_to_port_nm",
            "sog_mean_30min",
            "hours_to_broadcast_eta",
            "length_m",
            "draught_m",
            "hour_of_day",
            "day_of_week",
            "ship_type",
            "weather_issue_time",
            "weather_valid_time",
            "wind_speed_kn",
            "wave_height_m",
        )
    )


def make_synthetic_eta_sources(spark: SparkSession, *, arrival_count: int = 40) -> EtaSampleSources:
    """Create deterministic, explicitly synthetic AIS, arrival, and forecast source tables."""
    if arrival_count < 3:
        raise ValueError("arrival_count must be at least 3")

    positions: list[dict[str, object]] = []
    static: list[dict[str, object]] = []
    weather: list[dict[str, object]] = []
    center_lat, center_lon = 55.47, 8.43
    first_arrival = datetime(2026, 1, 1, 12)

    for index in range(arrival_count):
        mmsi = 219000000 + index
        actual_arrival = first_arrival + timedelta(days=index)
        port = "dkebj"
        wind = 5.0 + (index % 9) * 0.6
        wave = 0.4 + (index % 7) * 0.1
        ship_type = "Cargo" if index % 2 == 0 else "Tanker"
        seed_time = actual_arrival - timedelta(days=3)
        positions.append(
            {
                "mmsi": mmsi,
                "event_time": seed_time,
                "received_time": seed_time + timedelta(seconds=2),
                "lat": center_lat + 0.08,
                "lon": center_lon - 0.05,
                "sog": 8.0,
            }
        )

        for horizon in (24, 48):
            prediction_time = actual_arrival - timedelta(hours=horizon)
            delay_minutes = 20 + wind * 2.5 + wave * 12 + index % 4
            broadcast_eta = actual_arrival - timedelta(minutes=delay_minutes)
            position_lat = center_lat + 0.08 + (index % 5) * 0.002
            position_lon = center_lon - 0.05

            for minutes_before, sog in ((20, 7.0 + index % 4), (10, 9.0 + index % 4)):
                event_time = prediction_time - timedelta(minutes=minutes_before)
                positions.append(
                    {
                        "mmsi": mmsi,
                        "event_time": event_time,
                        "received_time": event_time + timedelta(seconds=2),
                        "lat": position_lat,
                        "lon": position_lon,
                        "sog": sog,
                    }
                )
            positions.append(
                {
                    "mmsi": mmsi,
                    "event_time": prediction_time + timedelta(minutes=1),
                    "received_time": prediction_time + timedelta(minutes=3),
                    "lat": position_lat + 0.1,
                    "lon": position_lon,
                    "sog": 99.0,
                }
            )

            static_time = prediction_time - timedelta(minutes=5)
            static.append(
                {
                    "mmsi": mmsi,
                    "event_time": static_time,
                    "received_time": static_time + timedelta(seconds=2),
                    "eta_broadcast": broadcast_eta,
                    "ship_type": ship_type,
                    "length_m": 150.0 + index,
                    "draught_m": 8.0 + (index % 5) * 0.2,
                }
            )
            static.append(
                {
                    "mmsi": mmsi,
                    "event_time": prediction_time + timedelta(minutes=2),
                    "received_time": prediction_time + timedelta(minutes=4),
                    "eta_broadcast": actual_arrival + timedelta(days=2),
                    "ship_type": "FutureType",
                    "length_m": 999.0,
                    "draught_m": 99.0,
                }
            )

            weather_valid_time = broadcast_eta.replace(minute=0, second=0, microsecond=0)
            issue_time = prediction_time - timedelta(hours=1)
            weather.append(
                {
                    "port": port,
                    "weather_issue_time": issue_time,
                    "weather_valid_time": weather_valid_time,
                    "wind_speed_kn": wind,
                    "wave_height_m": wave,
                }
            )
            weather.append(
                {
                    "port": port,
                    "weather_issue_time": prediction_time + timedelta(hours=1),
                    "weather_valid_time": weather_valid_time,
                    "wind_speed_kn": 100.0,
                    "wave_height_m": 20.0,
                }
            )
            weather.append(
                {
                    "port": port,
                    "weather_issue_time": prediction_time - timedelta(minutes=30),
                    "weather_valid_time": weather_valid_time + timedelta(hours=3),
                    "wind_speed_kn": 90.0,
                    "wave_height_m": 15.0,
                }
            )

        before_entry = actual_arrival - timedelta(minutes=5)
        positions.append(
            {
                "mmsi": mmsi,
                "event_time": before_entry,
                "received_time": before_entry + timedelta(seconds=2),
                "lat": center_lat + 0.08,
                "lon": center_lon - 0.05,
                "sog": 6.0,
            }
        )
        positions.append(
            {
                "mmsi": mmsi,
                "event_time": actual_arrival,
                "received_time": actual_arrival + timedelta(seconds=2),
                "lat": center_lat,
                "lon": center_lon,
                "sog": 0.5,
            }
        )

    position_frame = spark.createDataFrame(positions)
    ordered_positions = Window.partitionBy("mmsi").orderBy("event_time", "received_time")
    arrivals = (
        position_frame.withColumn(
            "_inside_synthetic_zone",
            F.col("lat").between(center_lat - 0.02, center_lat + 0.02)
            & F.col("lon").between(center_lon - 0.02, center_lon + 0.02),
        )
        .withColumn(
            "_previously_inside",
            F.lag("_inside_synthetic_zone").over(ordered_positions),
        )
        .where(F.col("_inside_synthetic_zone") & (F.col("_previously_inside") == F.lit(False)))
        .groupBy("mmsi")
        .agg(F.min("event_time").alias("actual_arrival"))
        .withColumn("port", F.lit("dkebj"))
        .withColumn("port_lat", F.lit(center_lat))
        .withColumn("port_lon", F.lit(center_lon))
        .select(*ARRIVAL_COLUMNS)
    )

    return EtaSampleSources(
        positions=position_frame,
        static=spark.createDataFrame(static),
        arrivals=arrivals,
        weather=spark.createDataFrame(weather),
    )
