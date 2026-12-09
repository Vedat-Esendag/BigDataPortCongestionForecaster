"""Ships in port (common.occupancy)."""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from common import occupancy as O

T = datetime(2026, 10, 3, 12, 0, 0)
STAY_DDL = (
    "mmsi string, type string, large boolean, arrival timestamp, departure timestamp, "
    "arrival_known boolean, complete boolean"
)


def _stay(mmsi, arrival, minutes, type_="Cargo", complete=True, arrival_known=True):
    departure = None if minutes is None else arrival + timedelta(minutes=minutes)
    large = type_ in ("Cargo", "Tanker")
    return (mmsi, type_, large, arrival, departure, arrival_known, complete)


def test_survival_is_the_share_of_stays_longer_than_each_step(spark):
    stays = spark.createDataFrame(
        [
            _stay("1", T, 60),
            _stay("2", T, 120),
            _stay("3", T, 180),
            _stay("4", T, 9, complete=False),  # not counted
        ],
        STAY_DDL,
    )
    curves = O.survival(stays)
    cargo = curves["cargo_tanker"]

    assert cargo[0] == 1.0
    assert cargo[60 // O.STEP_MIN] == pytest.approx(2 / 3)
    assert cargo[120 // O.STEP_MIN] == pytest.approx(1 / 3)
    assert cargo[180 // O.STEP_MIN] == pytest.approx(0.5 / 3)  # never 0
    assert curves["fishing"] == curves["all"]  # no fishing stays: the curve of all ships


def test_survival_counts_ships_still_in_port_as_staying_at_least_that_long(spark):
    until = T + timedelta(minutes=90)
    stays = spark.createDataFrame(
        [
            _stay("1", T, 60),
            _stay("2", T, 120),  # leaves after `until`: still in port then
            _stay("3", T, None, complete=False),  # never seen leaving
            _stay("4", T + timedelta(hours=2), 30),  # arrives after `until`: not counted
            # already inside when the data starts and never seen leaving: not counted
            _stay("5", T, None, complete=False, arrival_known=False),
        ],
        STAY_DDL,
    )
    cargo = O.survival(stays, until=until)["cargo_tanker"]

    assert cargo[60 // O.STEP_MIN] == pytest.approx(2 / 3)  # 1 of 3 left by 60 min
    assert cargo[120 // O.STEP_MIN] == pytest.approx(2 / 3)  # the other two: still there at 90


def test_mean_survival_averages_the_curve_over_the_horizon():
    curve = [1.0, 0.5, 0.0] + [0.0] * 10
    assert O.mean_survival(curve, 1) == pytest.approx(0.5)  # points 0, 30 and 60 min


def test_counts_in_port_now_and_later(spark):
    stays = spark.createDataFrame(
        [
            _stay("1", T - timedelta(hours=2), 5 * 60),  # leaves at T + 3 h
            _stay("2", T + timedelta(hours=1), None, complete=False),  # never seen leaving
            _stay("3", T + timedelta(hours=7), 60, type_="HSC"),  # in and out before T + 12 h
        ],
        STAY_DDL,
    )
    times = spark.createDataFrame([(T,)], "forecast_ts timestamp")

    row = O.counts(times, stays, (6, 12)).first()

    assert (row.in_port_now, row.large_in_port_now) == (1.0, 1.0)
    assert (row.in_port_6h, row.in_port_12h) == (1.0, 1.0)  # only ship 2


def test_still_there_uses_the_time_already_spent_in_port(spark):
    stays = spark.createDataFrame(
        [_stay(str(k), T - timedelta(days=1), m) for k, m in enumerate((60, 120, 240, 480))],
        STAY_DDL,
    )
    curves = O.survival(stays)
    now = spark.createDataFrame(
        [(T, "9", "Cargo", True, 90.0)],
        "forecast_ts timestamp, mmsi string, type string, large boolean, elapsed_min double",
    )

    row = O.still_there(now, curves, 6).first()

    # 90 min in: 3 of the 4 stays last longer; 90 min + 6 h: only the 480 min stay
    assert row._stay == pytest.approx((1 / 4) / (3 / 4))
    assert row._stay_large == row._stay
