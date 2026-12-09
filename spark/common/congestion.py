"""Congestion forecast: how many ships will arrive at the port in the next 6, 12 and 24 hours.

A planner asks "how many arrivals tomorrow morning", not "when does this one ship come". Totals
are easier to predict than single arrivals, because the errors of the ships partly cancel out.

The forecast at an hour t has two parts:
  - ships in view: every ship seen outside the harbour in the half hour before t gets a chance
    of arriving within each horizon (a classifier, training/train_congestion.py); their sum is the
    expected number of arrivals from ships already in view.
  - ships not in view yet: the usual number of arrivals from ships that were not in view at t,
    per hour of the day, from the training period.

The ETA table cannot give the first part on its own: it only holds ships that did arrive, so it
says when, not whether. Here every ship in view counts, also the ones that sail past.

Arrivals are the visits of common.visits, filtered as eta_dataset.arrivals_from_visits filters
them, so the counts match the ETA table and the dashboard.

Two tables, both written by jobs/build_congestion_dataset.py:
  ship_hours  one row per ship in view per forecast hour: position features and, per horizon,
              arrives_within_<h>h (1.0 or 0.0)
  counts      one row per forecast hour: arrivals_<h>h and large_arrivals_<h>h, all arrivals
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from datetime import date, datetime, timedelta

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from common import esbjerg_r1 as r1
from common import eta_dataset as eta
from common.config import Port

HORIZONS_H = (6, 12, 24)
IN_VIEW_MIN = 30  # a ship is in view at t when it sent a position in the half hour before t
NUMERIC_FEATURES = [
    "distance_to_port_nm",
    "sog",
    "cog",
    "closing_speed_kn",
    "closing_minutes",
    "length",
    "draught",
    "minutes_since_departure",
    "hour_of_day",
    "day_of_week",
]
# destination: common.destination's class of the last destination text sent (eta_dataset.known_at)
CATEGORICAL_FEATURES = ["type", "nav", "destination"]


def label(h: int) -> str:
    return f"arrives_within_{h}h"


def count_column(h: int, large: bool = False) -> str:
    return f"{'large_' if large else ''}arrivals_{h}h"


def forecast_hours(
    spark: SparkSession, days: Iterable[str], horizons: Sequence[int] = HORIZONS_H
) -> DataFrame:
    """forecast_ts: every whole hour whose positions and longest horizon lie inside the days.

    The first hour is 01:00 on the first day (it needs the half hour before it); the last is
    the longest horizon before the end of the last day.
    """
    ordered = sorted(days)
    first = datetime.combine(date.fromisoformat(ordered[0]), datetime.min.time())
    end = datetime.combine(date.fromisoformat(ordered[-1]), datetime.min.time()) + timedelta(1)
    t, out = first + timedelta(hours=1), []
    while t + timedelta(hours=max(horizons)) <= end:
        out.append((t,))
        t += timedelta(hours=1)
    return spark.createDataFrame(out, "forecast_ts timestamp")


def ship_hours(positions: DataFrame, port: Port) -> DataFrame:
    """One row per ship in view per whole hour t: its last position in the half hour before t.

    positions: the standardized columns (esbjerg_r1.class_a_thinned), with shiptype and length.
    A ship whose last position is inside the harbour zone is in port, not approaching, and is
    left out, as are harbour craft (eta_dataset.HARBOUR_CRAFT_TYPES), which never count as
    arrivals. Type, length and destination are what the ship had reported by then
    (eta_dataset.known_at).
    """
    p = positions.select("mmsi", "ts", "lat", "lon", "sog", "cog", "nav", "draught")
    p = p.join(eta.known_at(positions), ["mmsi", "ts"], "left")
    # the hour a position stands for: the next whole hour, if it is at most IN_VIEW_MIN before it
    t = F.date_trunc("hour", F.col("ts")) + F.expr("INTERVAL 1 HOUR")
    p = p.withColumn("forecast_ts", t).where(
        eta._seconds(F.col("forecast_ts")) - eta._seconds(F.col("ts")) <= IN_VIEW_MIN * 60
    )
    latest = Window.partitionBy("mmsi", "forecast_ts").orderBy(F.desc("ts"))
    p = p.withColumn("_k", F.row_number().over(latest)).where("_k = 1").drop("_k")
    outside = ~r1.in_box(F.col("lat"), F.col("lon"), r1.PORT_ZONE)
    p = p.where(outside & ~F.col("type").isin(*eta.HARBOUR_CRAFT_TYPES))
    bearing = eta.bearing_to_port_deg(F.col("lat"), F.col("lon"), port)
    return (
        p.withColumnRenamed("ts", "position_ts")
        .withColumn("distance_to_port_nm", eta.distance_nm(F.col("lat"), F.col("lon"), port))
        .withColumn("closing_speed_kn", eta.closing_speed_kn(F.col("sog"), F.col("cog"), bearing))
        .withColumn(
            "closing_minutes",
            eta.closing_minutes(F.col("distance_to_port_nm"), F.col("closing_speed_kn")),
        )
        .withColumn("large", r1.large_ship(F.col("type"), F.col("length")))
        .withColumn("hour_of_day", F.hour("forecast_ts").cast("double"))
        .withColumn("day_of_week", F.dayofweek("forecast_ts").cast("double"))
    )


def with_departures(hours: DataFrame, visits: DataFrame) -> DataFrame:
    """Add minutes_since_departure: since the ship last left the harbour, before t (else null)."""
    events = visits.where(F.col("departure").isNotNull()).select(
        F.col("mmsi").cast("string").alias("mmsi"),
        F.col("departure").alias("_t"),
        F.col("departure").alias("_dep"),
        F.lit(0).alias("_order"),  # a departure at exactly t counts as before t
    )
    rows = (
        hours.withColumn("_t", F.col("forecast_ts"))
        .withColumn("_dep", F.lit(None).cast("timestamp"))
        .withColumn("_order", F.lit(1))
    )
    so_far = (
        Window.partitionBy("mmsi")
        .orderBy("_t", "_order")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    both = rows.unionByName(events, allowMissingColumns=True)
    last_dep = F.last("_dep", ignorenulls=True).over(so_far)
    return (
        both.withColumn("_last_dep", last_dep)
        .where(F.col("_order") == 1)
        .withColumn(
            "minutes_since_departure",
            eta._minutes_between(F.col("_last_dep"), F.col("forecast_ts")),
        )
        .drop("_t", "_dep", "_order", "_last_dep")
    )


def with_labels(
    hours: DataFrame, arrivals: DataFrame, horizons: Sequence[int] = HORIZONS_H
) -> DataFrame:
    """Add minutes_to_next_arrival (after t, null if none) and arrives_within_<h>h (1.0/0.0)."""
    events = arrivals.select(
        F.col("mmsi").cast("string").alias("mmsi"),
        F.col("arrival").alias("_t"),
        F.col("arrival").alias("_arr"),
        F.lit(0).alias("_order"),  # an arrival at exactly t is not after t
    )
    rows = (
        hours.withColumn("_t", F.col("forecast_ts"))
        .withColumn("_arr", F.lit(None).cast("timestamp"))
        .withColumn("_order", F.lit(1))
    )
    after = (
        Window.partitionBy("mmsi")
        .orderBy("_t", "_order")
        .rowsBetween(Window.currentRow, Window.unboundedFollowing)
    )
    out = (
        rows.unionByName(events, allowMissingColumns=True)
        .withColumn("_next", F.first("_arr", ignorenulls=True).over(after))
        .where(F.col("_order") == 1)
        .withColumn(
            "minutes_to_next_arrival", eta._minutes_between(F.col("forecast_ts"), F.col("_next"))
        )
        .drop("_t", "_arr", "_order", "_next")
    )
    for h in horizons:
        within = F.coalesce(F.col("minutes_to_next_arrival") <= h * 60, F.lit(False))
        out = out.withColumn(label(h), within.cast("double"))
    return out


def arrival_counts(
    times: DataFrame, arrivals: DataFrame, horizons: Sequence[int] = HORIZONS_H
) -> DataFrame:
    """Per forecast_ts: arrivals_<h>h and large_arrivals_<h>h, all arrivals in (t, t + h]."""
    a = arrivals.select("arrival", F.col("large").cast("int").alias("_large"))
    longest = max(horizons)
    j = times.join(
        a,
        (F.col("arrival") > F.col("forecast_ts"))
        & (F.col("arrival") <= F.col("forecast_ts") + F.expr(f"INTERVAL {longest} HOURS")),
        "left",
    )
    aggs = []
    for h in horizons:
        inside = F.col("arrival") <= F.col("forecast_ts") + F.expr(f"INTERVAL {h} HOURS")
        aggs.append(F.count(F.when(inside, 1)).cast("double").alias(count_column(h)))
        aggs.append(
            F.coalesce(F.sum(F.when(inside, F.col("_large"))), F.lit(0))
            .cast("double")
            .alias(count_column(h, large=True))
        )
    return j.groupBy("forecast_ts").agg(*aggs)


def build(
    spark: SparkSession,
    positions: DataFrame,
    visits: DataFrame,
    port: Port,
    days: Iterable[str],
    horizons: Sequence[int] = HORIZONS_H,
) -> tuple[DataFrame, DataFrame]:
    """(ship_hours, counts) for the forecast hours inside `days` (forecast_hours)."""
    arrivals = eta.arrivals_from_visits(visits)
    times = forecast_hours(spark, days, horizons)
    hours = ship_hours(positions, port).join(F.broadcast(times), "forecast_ts")
    hours = with_labels(with_departures(hours, visits), arrivals, horizons)
    return hours, arrival_counts(times, arrivals, horizons)
