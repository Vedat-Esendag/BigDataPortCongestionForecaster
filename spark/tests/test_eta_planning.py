"""Planner metrics and ranges (common.eta_planning)."""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest
from pyspark.sql import functions as F

from common import eta_planning as plan

DDL = "mmsi string, arrival timestamp, type string, minutes_to_arrival double, " + (
    "predicted_minutes double, distance_speed_minutes double"
)
T0 = datetime(2026, 11, 1)


def test_ship_groups(spark):
    df = spark.createDataFrame(
        [("Cargo",), ("Tanker",), ("HSC",), ("Undefined",), (None,), ("Fishing",), ("Passenger",)],
        "type string",
    )
    got = [r.g for r in df.select(plan.ship_group(F.col("type")).alias("g")).collect()]
    assert got == [
        "cargo_tanker",
        "cargo_tanker",
        "service",
        "service",
        "service",
        "fishing",
        "other",
    ]


def test_horizons_and_bands(spark):
    df = spark.createDataFrame([(m,) for m in (60.0, 100.0, 300.0, 1500.0, 3000.0)], "m double")
    rows = df.select(
        plan.horizon_hours(F.col("m")).alias("h"), plan.predicted_band(F.col("m")).alias("b")
    ).collect()
    assert [r.h for r in rows] == [None, 2, 6, 24, None]
    assert [r.b for r in rows] == ["1-3h", "1-3h", "3-8h", "24h+", "24h+"]


def test_planner_errors_per_horizon_and_group(spark):
    rows = [
        ("1", T0, "Cargo", 120.0, 150.0, 200.0),  # 2 h, off by 30
        ("2", T0, "HSC", 120.0, 130.0, 100.0),  # 2 h, off by 10
        ("3", T0, "Cargo", 360.0, 300.0, 400.0),  # 6 h, off by 60
        ("4", T0, "Cargo", 30.0, 30.0, 30.0),  # near no horizon: left out
    ]
    got = plan.planner_errors(spark.createDataFrame(rows, DDL))
    by = {(r["prediction"], r["horizon_h"], r["group"]): r for r in got}

    assert by[(plan.PREDICTED, 2, "cargo_tanker")]["mae_min"] == pytest.approx(30.0)
    assert by[(plan.PREDICTED, 2, "service")]["mae_min"] == pytest.approx(10.0)
    assert by[(plan.PREDICTED, 2, "all")]["n"] == 2
    assert by[(plan.PREDICTED, 6, "all")]["mae_min"] == pytest.approx(60.0)
    assert by[("distance_speed_minutes", 2, "all")]["mae_min"] == pytest.approx(50.0)
    assert all(r["horizon_h"] in plan.HORIZONS_H for r in got)


def _spread_rows(n: int = 400) -> list[tuple]:
    """Errors from -k to +k: small for service boats close in, large for cargo far out."""
    rows = []
    for i in range(n):
        u = (i % 100) / 99 - 0.5  # evenly from -0.5 to 0.5
        rows.append((str(i), T0 + timedelta(hours=i), "HSC", 30.0 + 20 * u, 30.0, None))
        rows.append((str(i), T0 + timedelta(hours=i), "Cargo", 600.0 + 400 * u, 600.0, None))
    return rows


def test_ranges_are_wider_far_out_and_hold_their_coverage(spark):
    df = spark.createDataFrame(_spread_rows(), DDL)

    ranges = plan.fit_ranges(df, 0.7)
    cells = {(c["band"], c["group"]): c for c in ranges["cells"]}
    near = cells[("<1h", "service")]
    far = cells[("8-24h", "cargo_tanker")]
    assert far["upper"] - far["lower"] > 10 * (near["upper"] - near["lower"])

    coverage = {(r["band"], r["group"]): r for r in plan.range_coverage(df, ranges)}
    assert coverage[("all", "all")]["inside"] == pytest.approx(0.7, abs=0.03)
    assert coverage[("<1h", "service")]["inside"] == pytest.approx(0.7, abs=0.03)


def test_range_never_starts_below_zero_and_falls_back_to_overall(spark):
    df = spark.createDataFrame(_spread_rows(), DDL)
    ranges = plan.fit_ranges(df, 0.9)
    lone = spark.createDataFrame([("x", T0, "Passenger", 10.0, 5.0, None)], DDL)

    r = plan.with_range(lone, ranges).first()

    assert r.range_lower_min == 0.0  # 5 min minus a wide overall lower bound, clipped
    assert r.range_upper_min == pytest.approx(5.0 + ranges["overall"][1])
