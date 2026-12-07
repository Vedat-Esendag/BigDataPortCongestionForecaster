"""What a port planner needs from the ETA model, beyond one averaged error.

- planner_errors: the error at the times decisions are made (HORIZONS_H before arrival), for
  cargo and tanker ships apart from service boats. Crew boats are a large share of arrivals but
  rarely need a berth plan, so an average over all ships hides what matters.
- fit_ranges / with_range: a range instead of a point ("between 13:10 and 14:40, 70 % likely").
  The width depends on how far out the prediction is and on the kind of ship. The quantiles are
  fitted on one period (validation) and checked on a later one (range_coverage on test): 70 % of
  arrivals should then fall inside the 70 % range.

Horizons are chosen by the true time to arrival, as the lead buckets of the table are. A range
cell is chosen by the predicted time, which is all the live job knows.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

TRUTH = "minutes_to_arrival"
PREDICTED = "predicted_minutes"

HORIZONS_H = (2, 6, 24)
HORIZON_SPREAD = 0.25  # a snapshot counts for horizon h when it is h +- 25 % before arrival
CARGO_TYPES = ("Cargo", "Tanker")
# Crew boats for the wind farms, mostly HSC; many send Other or no type at all.
SERVICE_TYPES = ("HSC", "Other", "Undefined", "Diving", "Dredging")
# Fishing boats linger in the box for hours and rarely need a berth plan; kept apart so they don't
# blur the far-out numbers of the other ships.
FISHING_TYPES = ("Fishing",)
SHIP_GROUPS = ("cargo_tanker", "service", "fishing", "other")
PREDICTED_BANDS_MIN = (60, 180, 480, 1440)  # range cells: <1 h, 1-3 h, 3-8 h, 8-24 h, 24 h+
MIN_ROWS_PER_RANGE = 30  # fewer rows in a cell: use the overall range


def ship_group(type_col: Column) -> Column:
    """cargo_tanker, service (crew boats and other work boats), fishing or other (passenger…)."""
    return (
        F.when(type_col.isin(*CARGO_TYPES), "cargo_tanker")
        .when(type_col.isin(*SERVICE_TYPES) | type_col.isNull(), "service")
        .when(type_col.isin(*FISHING_TYPES), "fishing")
        .otherwise("other")
    )


def predicted_band(minutes: Column) -> Column:
    """The range cell of a prediction: <1h, 1-3h, 3-8h, 8-24h or 24h+."""
    names = ["<1h", "1-3h", "3-8h", "8-24h"]
    out = F.lit("24h+")
    for edge, name in reversed(list(zip(PREDICTED_BANDS_MIN, names, strict=True))):
        out = F.when(minutes < edge, name).otherwise(out)
    return out


def horizon_hours(truth: Column) -> Column:
    """The decision horizon (hours) a snapshot stands for, or null when it is near none."""
    out = F.lit(None).cast("int")
    for h in reversed(HORIZONS_H):
        lo, hi = h * 60 * (1 - HORIZON_SPREAD), h * 60 * (1 + HORIZON_SPREAD)
        out = F.when((truth >= lo) & (truth < hi), F.lit(h)).otherwise(out)
    return out


def planner_errors(
    scored: DataFrame, predictions: Sequence[str] = (PREDICTED, "distance_speed_minutes")
) -> list[dict]:
    """Mean and median absolute error per decision horizon and ship group, in minutes.

    One row per (prediction, horizon, group), plus group "all". `arrivals` counts the approaches
    behind the rows: a 2 h horizon has about one snapshot per approach, so n and arrivals are
    close; the 24 h horizon has more snapshots per approach.
    """
    df = scored.withColumn("_h", horizon_hours(F.col(TRUTH))).where(F.col("_h").isNotNull())
    df = df.withColumn("_g", ship_group(F.col("type")))
    rows = []
    for name in predictions:
        err = F.abs(F.col(name) - F.col(TRUTH))
        e = df.where(F.col(name).isNotNull()).withColumn("_e", err)
        e = e.unionByName(e.withColumn("_g", F.lit("all")))
        agg = e.groupBy("_h", "_g").agg(
            F.count("*").alias("n"),
            F.count_distinct("mmsi", "arrival").alias("arrivals"),
            F.avg("_e").alias("mae_min"),
            F.percentile("_e", F.lit(0.5)).alias("median_ae_min"),
        )
        for r in agg.orderBy("_h", "_g").collect():
            rows.append(
                {
                    "prediction": name,
                    "horizon_h": r["_h"],
                    "group": r["_g"],
                    "n": r["n"],
                    "arrivals": r["arrivals"],
                    "mae_min": r["mae_min"],
                    "median_ae_min": r["median_ae_min"],
                }
            )
    return rows


def fit_ranges(scored: DataFrame, coverage: float) -> dict:
    """Quantiles of (truth - prediction) holding `coverage` of the errors, per band and group.

    Returns {"coverage", "overall": [lower, upper], "cells": [{band, group, n, lower, upper}]}.
    Cells with fewer than MIN_ROWS_PER_RANGE rows are left out; with_range then uses overall.
    """
    if not 0 < coverage < 1:
        raise ValueError("coverage must be between 0 and 1")
    tail = (1 - coverage) / 2
    r = scored.where(F.col(PREDICTED).isNotNull()).select(
        (F.col(TRUTH) - F.col(PREDICTED)).alias("r"),
        predicted_band(F.col(PREDICTED)).alias("band"),
        ship_group(F.col("type")).alias("group"),
    )
    overall = r.approxQuantile("r", [tail, 1 - tail], 0.001)
    if not overall:
        raise ValueError("no rows to fit ranges on")
    cells = []
    agg = r.groupBy("band", "group").agg(
        F.count("*").alias("n"),
        F.percentile("r", F.array(F.lit(tail), F.lit(1 - tail))).alias("q"),
    )
    for row in agg.orderBy("band", "group").collect():
        if row["n"] >= MIN_ROWS_PER_RANGE:
            cells.append(
                {
                    "band": row["band"],
                    "group": row["group"],
                    "n": row["n"],
                    "lower": row["q"][0],
                    "upper": row["q"][1],
                }
            )
    return {"coverage": coverage, "overall": overall, "cells": cells}


def with_range(scored: DataFrame, ranges: dict) -> DataFrame:
    """Add range_lower_min and range_upper_min around the prediction (lower never below 0)."""
    lower, upper = F.lit(ranges["overall"][0]), F.lit(ranges["overall"][1])
    band = predicted_band(F.col(PREDICTED))
    group = ship_group(F.col("type"))
    for c in ranges["cells"]:
        hit = (band == c["band"]) & (group == c["group"])
        lower = F.when(hit, F.lit(c["lower"])).otherwise(lower)
        upper = F.when(hit, F.lit(c["upper"])).otherwise(upper)
    return scored.withColumn(
        "range_lower_min", F.greatest(F.col(PREDICTED) + lower, F.lit(0.0))
    ).withColumn("range_upper_min", F.col(PREDICTED) + upper)


def range_coverage(scored: DataFrame, ranges: dict) -> list[dict]:
    """Share of true times inside the range, and the mean width, per band, group and overall.

    Run it on a later period than fit_ranges saw. An honest 70 % range has inside close to 0.7.
    """
    df = with_range(scored.where(F.col(PREDICTED).isNotNull()), ranges)
    df = df.withColumn("_band", predicted_band(F.col(PREDICTED))).withColumn(
        "_group", ship_group(F.col("type"))
    )
    inside = (F.col(TRUTH) >= F.col("range_lower_min")) & (F.col(TRUTH) <= F.col("range_upper_min"))
    stats = [
        F.count("*").alias("n"),
        F.avg(inside.cast("double")).alias("inside"),
        F.avg(F.col("range_upper_min") - F.col("range_lower_min")).alias("mean_width_min"),
    ]
    out = []
    every_band = df.withColumn("_band", F.lit("all"))
    for frame in (df, every_band, every_band.withColumn("_group", F.lit("all"))):
        grouped = frame.groupBy("_band", "_group").agg(*stats)
        for r in grouped.orderBy("_band", "_group").collect():
            out.append(
                {
                    "band": r["_band"],
                    "group": r["_group"],
                    "n": r["n"],
                    "inside": r["inside"],
                    "mean_width_min": r["mean_width_min"],
                }
            )
    return out
