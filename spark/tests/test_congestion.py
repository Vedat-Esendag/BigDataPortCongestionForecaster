"""The congestion forecast tables (common.congestion) and training (training.train_congestion)."""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest
from pyspark.sql import functions as F

from common import congestion as C
from common.config import get_port, load_ports

PORT = get_port(load_ports(), "dkebj")
SEA = (55.40, 8.20)
IN_HARBOUR = (55.465, 8.44)
T = datetime(2026, 10, 3, 12, 0, 0)  # a whole hour

POSITION_DDL = (
    "mmsi string, ts timestamp, lat double, lon double, sog double, cog double, nav string, "
    "draught double, shiptype string, length double"
)
VISIT_DDL = (
    "block int, mmsi long, name string, ship_type string, length double, large boolean, "
    "arrival timestamp, departure timestamp, stay_min double, quality_reason string"
)


def _pos(mmsi, ts, where=SEA, shiptype="Cargo", length=150.0):
    return (mmsi, ts, *where, 10.0, 90.0, None, 7.0, shiptype, length)


def _visit(mmsi, arrival, departure, ship_type="Cargo", large=True):
    return (1, int(mmsi), "X", ship_type, 150.0, large, arrival, departure, 600.0, None)


def test_forecast_hours_leave_room_for_the_longest_horizon(spark):
    hours = [r.forecast_ts for r in C.forecast_hours(spark, ["2026-10-01", "2026-10-02"]).collect()]
    assert hours[0] == datetime(2026, 10, 1, 1)
    assert hours[-1] == datetime(2026, 10, 2, 0)  # + 24 h is the end of the last day


def test_ships_in_view_are_the_last_position_in_the_half_hour_before(spark):
    rows = [
        _pos("1", T - timedelta(minutes=40)),  # too old for 12:00, counts for nothing
        _pos("2", T - timedelta(minutes=20)),
        _pos("2", T - timedelta(minutes=5)),  # the later one is used
        _pos("3", T - timedelta(minutes=5), where=IN_HARBOUR),  # in port: not approaching
        _pos("4", T - timedelta(minutes=5), shiptype="Tug"),  # harbour craft
    ]
    hours = C.ship_hours(spark.createDataFrame(rows, POSITION_DDL), PORT)
    at_t = hours.where(hours.forecast_ts == T).collect()

    assert [(r.mmsi, r.position_ts) for r in at_t] == [("2", T - timedelta(minutes=5))]
    assert at_t[0].large
    assert at_t[0].hour_of_day == 12.0


def test_labels_departures_and_counts(spark):
    rows = [_pos("1", T - timedelta(minutes=5)), _pos("2", T - timedelta(minutes=5))]
    hours = C.ship_hours(spark.createDataFrame(rows, POSITION_DDL), PORT)
    visits = spark.createDataFrame(
        [
            _visit("1", T - timedelta(hours=10), T - timedelta(hours=2)),  # left 2 h before t
            _visit("1", T + timedelta(hours=8), None),  # back 8 h after t
            _visit("2", T, T + timedelta(hours=1)),  # arrived exactly at t: not after t
            _visit("9", T + timedelta(hours=3), None, ship_type="HSC", large=False),  # unseen
        ],
        VISIT_DDL,
    )
    from common import eta_dataset as eta

    arrivals = eta.arrivals_from_visits(visits)
    labelled = {
        r.mmsi: r for r in C.with_labels(C.with_departures(hours, visits), arrivals).collect()
    }

    one = labelled["1"]
    assert one.minutes_since_departure == pytest.approx(120.0)
    assert one.minutes_to_next_arrival == pytest.approx(480.0)
    assert (one.arrives_within_6h, one.arrives_within_12h, one.arrives_within_24h) == (0, 1, 1)
    assert labelled["2"].arrives_within_24h == 0.0

    times = spark.createDataFrame([(T,)], "forecast_ts timestamp")
    c = C.arrival_counts(times, arrivals).first()
    assert (c.arrivals_6h, c.arrivals_12h) == (1.0, 2.0)  # the HSC at 3 h; ship 1 at 8 h
    assert (c.large_arrivals_6h, c.large_arrivals_12h) == (0.0, 1.0)


def test_training_path_forecasts_counts(spark):
    from training import train_congestion as TC

    # Ships close and heading in arrive within 6 h; ships far out do not.
    ships, counts = [], []
    for k in range(120):
        t = T + timedelta(hours=k)
        n_close = k % 5  # not a divisor of 24, so the hour of day does not give it away
        for i in range(5):
            close = i < n_close
            ships.append(
                (
                    t,
                    f"{k}-{i}",
                    5.0 if close else 60.0,
                    10.0,
                    90.0,
                    10.0 if close else -5.0,
                    30.0 if close else 2880.0,
                    150.0,
                    7.0,
                    None,
                    float(t.hour),
                    1.0,
                    "Cargo",
                    None,
                    "esbjerg" if close else "elsewhere",
                    True,
                    *([1.0, 1.0, 1.0] if close else [0.0, 0.0, 0.0]),
                )
            )
        counts.append((t, *[float(n_close + 1)] * 3, *[float(n_close)] * 3))
    ship_ddl = (
        "forecast_ts timestamp, mmsi string, distance_to_port_nm double, sog double, cog double, "
        "closing_speed_kn double, closing_minutes double, length double, draught double, "
        "minutes_since_departure double, hour_of_day double, day_of_week double, type string, "
        "nav string, destination string, large boolean, arrives_within_6h double, "
        "arrives_within_12h double, arrives_within_24h double"
    )
    count_ddl = (
        "forecast_ts timestamp, arrivals_6h double, arrivals_12h double, arrivals_24h double, "
        "large_arrivals_6h double, large_arrivals_12h double, large_arrivals_24h double"
    )
    s = spark.createDataFrame(ships, ship_ddl)
    c = spark.createDataFrame(counts, count_ddl)
    train_s, train_c, test_s, test_c, test_from = TC.split_hours(s, c, 0.2)

    assert train_c.agg({"forecast_ts": "max"}).first()[0] <= test_from - timedelta(hours=24)
    model = TC.fit_classifier(train_s, 6, max_iter=10)
    unseen = TC.unseen_rates(train_s, train_c, 6)
    assert all(v == pytest.approx(1.0) for v in unseen["all"].values())  # one unseen per hour
    fc = TC.forecast(
        TC.probability(model, test_s), test_c, 6, unseen, TC.hour_of_day_means(train_c, 6)
    )
    errors = {(r["ships"], r["forecast"]): r for r in TC.count_errors(fc)}

    assert errors[("all", "model")]["mae"] < 0.3
    assert errors[("all", "model")]["mae"] < errors[("all", "hour_of_day")]["mae"]

    # one unseen arrival every hour, whatever the day: every weekday factor is 1
    factors = TC.weekday_factors(train_s, train_c, 6)
    assert all(v == pytest.approx(1.0) for v in factors["all"].values())


def test_recent_level_uses_only_days_known_at_the_forecast_hour(spark):
    from training import train_congestion as TC

    ddl = "forecast_ts timestamp, arrivals_24h double, large_arrivals_24h double"
    # 10 days of busy traffic (10 a day); the training period averaged 5
    busy = [(T + timedelta(hours=k), 10.0, 4.0) for k in range(24 * 10)]
    counts = spark.createDataFrame(busy, ddl)
    fit = spark.createDataFrame([(T, 5.0, 2.0)], ddl)
    times = spark.createDataFrame(
        [(T + timedelta(days=9),), (T + timedelta(hours=12),)], "forecast_ts timestamp"
    )

    level = {r.forecast_ts: r for r in TC.recent_level(counts, times, fit).collect()}

    assert level[T + timedelta(days=9)].level == pytest.approx(2.0)
    assert level[T + timedelta(days=9)].large_level == pytest.approx(2.0)
    # 12 h in, no 24 h window has closed yet: no history, so the usual level
    assert level[T + timedelta(hours=12)].level == 1.0


def test_calibration_brings_overconfident_chances_down(spark):
    from training import train_congestion as TC

    # The classifier says 0.3 for ships that never arrive and 0.9 for ships that always do.
    rows = [(0.3, 0.0)] * 40 + [(0.9, 1.0)] * 10
    scored = spark.createDataFrame(rows, f"{TC.P} double, {C.label(6)} double")
    calibrator = TC.fit_calibrator(scored, 6)

    out = TC.calibrated(calibrator, scored.withColumn("forecast_ts", F.lit(T)))
    got = {r[TC.P_RAW]: r[TC.P] for r in out.select(TC.P_RAW, TC.P).distinct().collect()}
    assert got[0.3] == pytest.approx(0.0)
    assert got[0.9] == pytest.approx(1.0)
    assert "forecast_ts" in out.columns


def test_calibration_table_compares_expected_and_arrived_per_hour(spark):
    from training import train_congestion as TC

    # Two hours; a cargo ship 5 nm out arrives, a fishing boat 80 nm out does not.
    rows = [
        (T, "Cargo", 5.0, 0.9, 1.0),
        (T, "Fishing", 80.0, 0.2, 0.0),
        (T + timedelta(hours=1), "Cargo", 5.0, 0.7, 1.0),
    ]
    ddl = f"forecast_ts timestamp, type string, distance_to_port_nm double, {TC.P} double, "
    scored = spark.createDataFrame(rows, ddl + f"{C.label(6)} double")
    table = {(r["group"], r["band"]): r for r in TC.calibration(scored, 6)}

    assert table[("cargo_tanker", "<10nm")]["expected"] == pytest.approx(0.8)  # (0.9 + 0.7) / 2
    assert table[("cargo_tanker", "all")]["arrived"] == pytest.approx(1.0)
    assert table[("fishing", "60nm+")]["expected"] == pytest.approx(0.1)
    assert table[("fishing", "60nm+")]["arrived"] == 0.0
