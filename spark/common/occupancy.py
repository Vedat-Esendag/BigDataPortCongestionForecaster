"""Ships in port: how many will be in the harbour 6, 12 and 24 hours from now.

Arrivals are half of the planner's question; the other half is who leaves. The forecast at an
hour t for t + h adds up two parts:

  still there   every ship in port at t, with the chance it is still there at t + h given how
                long it has stayed so far: S(elapsed + h) / S(elapsed), S being the share of
                stays (of its ship group) that last longer than a given time
  new arrivals  the expected arrivals within h (the congestion forecast: calibrated chances of
                the ships in view plus the unseen rate), each times the chance it is still in
                port at t + h. The arrival time inside (t, t + h] is taken as even, so that
                chance is the mean of S over 0..h (mean_survival)

S comes from the stays of the training period (survival). A stay is a visit of common.visits
without harbour craft and without stays under visits.MIN_STAY_MIN (eta_dataset.arrivals_from_
visits drops the same). A ship never seen leaving (the data ends first) counts as in port to the
end. Visits that were already inside when the data starts count for "in port", but not for S,
since their length is unknown.

The table jobs/build_congestion_dataset.py writes is `stays` (port_stays): one row per stay.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from common import eta_dataset as eta
from common import eta_planning as plan
from common import visits as V

STEP_MIN = 30  # the survival curve has one point per half hour
LONGEST_MIN = 14 * 24 * 60  # beyond two weeks S stays at its last value
STAY_COLUMNS = ["mmsi", "type", "large", "arrival", "departure", "arrival_known", "complete"]
FAR_FUTURE = "9999-01-01 00:00:00"


def port_stays(visits: DataFrame) -> DataFrame:
    """One row per stay (STAY_COLUMNS).

    arrival_known: the ship was seen coming in (not already inside when the data starts, where
    `arrival` is only its first position). complete: arrival and departure were both seen.
    """
    inside_at_start = F.coalesce(
        F.col("quality_reason").contains(V.REASON_INSIDE_AT_START), F.lit(False)
    )
    short_stay = F.coalesce(F.col("stay_min") < V.MIN_STAY_MIN, F.lit(False))
    return visits.where(~short_stay & ~F.col("ship_type").isin(*eta.HARBOUR_CRAFT_TYPES)).select(
        F.col("mmsi").cast("string").alias("mmsi"),
        F.col("ship_type").alias("type"),
        "large",
        "arrival",
        "departure",
        (~inside_at_start).alias("arrival_known"),
        (~inside_at_start & F.col("departure").isNotNull()).alias("complete"),
    )


def survival(stays: DataFrame, until: datetime | None = None) -> dict[str, list[float]]:
    """Per ship group (eta_planning.ship_group) and "all": S[k] = share of stays > k * STEP_MIN.

    Kaplan-Meier: a ship still in port at `until` (or never seen leaving) counts as "stayed at
    least this long", not as left out. With only the stays that ended, the long ones are missed
    (they are the ones still running) and S falls too fast. Only stays that arrived before
    `until`; stays already inside when the data starts are left out (their length is unknown).
    A group with no stays gets the curve of all ships.
    """
    # stays still running count as censored, but only with a known arrival: for a ship already
    # inside when the data starts, the time spent so far is unknown
    df = stays.where(F.col("arrival_known") & (F.col("complete") | F.col("departure").isNull()))
    end = F.col("departure")
    if until is not None:
        df = df.where(F.col("arrival") < F.lit(until))
        end = F.when(F.col("departure") < F.lit(until), F.col("departure"))
    last = stays.agg(F.max(F.coalesce("departure", "arrival"))).first()[0]
    censor_at = F.lit(until if until is not None else last)
    rows = df.select(
        plan.ship_group(F.col("type")).alias("group"),
        eta._minutes_between(F.col("arrival"), F.coalesce(end, censor_at)).alias("m"),
        end.isNotNull().alias("left"),
    ).collect()
    by_group: dict[str, list[tuple[float, bool]]] = {"all": []}
    for r in rows:
        by_group.setdefault(r.group, []).append((r.m, r.left))
        by_group["all"].append((r.m, r.left))
    out = {group: _kaplan_meier(items) for group, items in by_group.items() if items}
    for group in plan.SHIP_GROUPS:
        out.setdefault(group, out.get("all", [1.0] * (LONGEST_MIN // STEP_MIN + 1)))
    return out


def _kaplan_meier(items: list[tuple[float, bool]]) -> list[float]:
    """S on the STEP_MIN grid from (minutes, left) pairs; left False = still there then."""
    ordered = sorted(items)
    n, at_risk, s, i = len(ordered), len(ordered), 1.0, 0
    curve = []
    for k in range(LONGEST_MIN // STEP_MIN + 1):
        while i < n and ordered[i][0] <= k * STEP_MIN:
            t, left, gone = ordered[i][0], 0, 0
            while i < n and ordered[i][0] == t:
                left += ordered[i][1]
                gone += 1
                i += 1
            if at_risk:
                s *= 1 - left / at_risk
            at_risk -= gone
        # never exactly 0: a ship still in port after the longest stay seen stays on
        curve.append(max(s, 0.5 / n))
    return curve


def mean_survival(curve: Sequence[float], h: int) -> float:
    """The chance a ship arriving at an even time in (t, t + h] is still in port at t + h."""
    k = h * 60 // STEP_MIN
    return sum(curve[: k + 1]) / (k + 1)


def in_port(times: DataFrame, stays: DataFrame, at: Column | None = None) -> DataFrame:
    """forecast_ts, mmsi, type, large, elapsed_min: the ships in port at `at` (default t)."""
    at = F.col("forecast_ts") if at is None else at
    end = F.coalesce(F.col("departure"), F.lit(FAR_FUTURE).cast("timestamp"))
    j = times.select("forecast_ts").join(F.broadcast(stays), (F.col("arrival") <= at) & (end > at))
    return j.select(
        "forecast_ts",
        "mmsi",
        "type",
        "large",
        eta._minutes_between(F.col("arrival"), at).alias("elapsed_min"),
    )


def counts(times: DataFrame, stays: DataFrame, horizons: Sequence[int]) -> DataFrame:
    """Per forecast_ts: in_port_now (and large_), and in_port_<h>h at t + h (and large_)."""
    out = times.select("forecast_ts")
    for name, offset in [("now", 0), *[(f"{h}h", h) for h in horizons]]:
        at = F.col("forecast_ts") + F.expr(f"INTERVAL {offset} HOURS")
        c = (
            in_port(times, stays, at)
            .groupBy("forecast_ts")
            .agg(
                F.count("*").cast("double").alias(f"in_port_{name}"),
                F.sum(F.col("large").cast("double")).alias(f"large_in_port_{name}"),
            )
        )
        out = out.join(c, "forecast_ts", "left")
    return out.fillna(0.0)


def _k(minutes: Column) -> Column:
    return F.least(F.floor(minutes / F.lit(STEP_MIN)), F.lit(LONGEST_MIN // STEP_MIN)).cast("int")


def still_there(ships_in_port: DataFrame, curves: dict[str, list[float]], h: int) -> DataFrame:
    """Per forecast_ts: _stay and _stay_large, the expected number of them still in port at t+h."""
    spark = ships_in_port.sparkSession
    grid = spark.createDataFrame(
        [(g, k, v) for g, curve in curves.items() for k, v in enumerate(curve)],
        "_group string, _k int, _s double",
    )
    now = grid.withColumnRenamed("_k", "_k0").withColumnRenamed("_s", "_s0")
    later = grid.withColumnRenamed("_k", "_k1").withColumnRenamed("_s", "_s1")
    df = (
        ships_in_port.withColumn("_group", plan.ship_group(F.col("type")))
        .withColumn("_k0", _k(F.col("elapsed_min")))
        .withColumn("_k1", _k(F.col("elapsed_min") + F.lit(h * 60.0)))
        .join(F.broadcast(now), ["_group", "_k0"], "left")
        .join(F.broadcast(later), ["_group", "_k1"], "left")
        .withColumn("_p", F.least(F.col("_s1") / F.col("_s0"), F.lit(1.0)))
    )
    return df.groupBy("forecast_ts").agg(
        F.sum("_p").alias("_stay"),
        F.sum(F.when(F.col("large"), F.col("_p")).otherwise(0.0)).alias("_stay_large"),
    )


def group_weight(curves: dict[str, list[float]], h: int, type_col: Column) -> Column:
    """mean_survival of the ship group of `type_col`, as a column."""
    group = plan.ship_group(type_col)
    out = F.lit(mean_survival(curves["all"], h))
    for g in plan.SHIP_GROUPS:
        out = F.when(group == g, F.lit(mean_survival(curves[g], h))).otherwise(out)
    return out
