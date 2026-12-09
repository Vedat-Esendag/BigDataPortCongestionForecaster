"""The live feed in the DMA layout (common.live) and the live features (jobs.score_live)."""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from common import live
from common.config import get_port, load_ports

PORT = get_port(load_ports(), "dkebj")
T = datetime(2026, 12, 9, 10, 0, 0)
SEA = (55.40, 8.20)
POSITION_DDL = (
    "mmsi long, event_time timestamp, lat double, lon double, sog double, cog double, "
    "heading int, nav_status int, message_type int, kafka_offset long, day string"
)
STATIC_DDL = (
    "mmsi long, event_time timestamp, imo long, name string, ship_type int, length_m double, "
    "beam_m double, draught_m double, destination string, eta_broadcast timestamp, day string"
)


def _position(ts, offset, where=SEA, sog=10.0):
    return (219000001, ts, *where, sog, 90.0, 90, 0, 1, offset, ts.strftime("%Y-%m-%d"))


def _static(ts, destination="DK EBJ", ship_type=70, eta=None):
    return (
        219000001, ts, 9000001, "TEST SHIP", ship_type, 150.0, 25.0, 7.0, destination, eta,
        ts.strftime("%Y-%m-%d"),
    )  # fmt: skip


@pytest.mark.parametrize(
    ("code", "name"),
    [(70, "Cargo"), (89, "Tanker"), (52, "Tug"), (0, "Undefined"), (15, "Reserved"),
     (30, "Fishing"), (40, "HSC"), (99, "Other"), (None, None)],
)  # fmt: skip
def test_ship_type_codes_become_dma_names(spark, code, name):
    df = spark.createDataFrame([(code,)], "c int")
    assert df.select(live.ship_type_name(df.c).alias("n")).first().n == name


def test_nav_status_codes_become_dma_names(spark):
    df = spark.createDataFrame([(0,), (5,), (7,), (None,)], "c int")
    got = [r.n for r in df.select(live.nav_status_name(df.c).alias("n")).collect()]
    assert got == ["Under way using engine", "Moored", "Engaged in fishing", None]


def test_positions_carry_the_static_data_sent_before_them(spark):
    eta = T + timedelta(hours=3)
    positions = spark.createDataFrame(
        [_position(T - timedelta(minutes=20), 1), _position(T - timedelta(minutes=5), 2)],
        POSITION_DDL,
    )
    static = spark.createDataFrame([_static(T - timedelta(minutes=10), eta=eta)], STATIC_DDL)

    rows = live.standardized(positions, static).orderBy("ts").collect()

    assert [(r.shiptype, r.dest) for r in rows] == [(None, None), ("Cargo", "DK EBJ")]
    late = rows[1]
    assert (late.mmsi, late.mobile, late.nav, late.length) == (
        "219000001",
        "Class A",
        "Under way using engine",
        150.0,
    )
    assert late.eta == eta.strftime("%d/%m/%Y %H:%M:%S")
    assert late.day == "2026-12-09"


def test_ships_at_builds_the_training_features_from_the_live_feed(spark):
    from jobs import score_live

    track = [_position(T - timedelta(minutes=m), 100 - m) for m in (50, 40, 25, 15, 5)]
    positions = spark.createDataFrame(track, POSITION_DDL)
    static = spark.createDataFrame(
        [_static(T - timedelta(hours=2), eta=T + timedelta(hours=2))], STATIC_DDL
    )
    std = live.standardized(positions, static)
    days = ["2026-12-08", "2026-12-09"]

    ships, _visits = score_live.ships_at(std, days, T, PORT)
    rows = ships.collect()

    assert len(rows) == 1
    ship = rows[0]
    assert (ship.forecast_ts, ship.type, ship.destination) == (T, "Cargo", "esbjerg")
    assert ship.sog_mean_30min == pytest.approx(10.0)
    # counted from the last position (5 min before T), as in ETA training
    assert ship.broadcast_minutes_to_arrival == pytest.approx(125.0)
    assert ship.distance_speed_minutes == pytest.approx(ship.distance_to_port_nm / 10.0 * 60.0)


def test_traffic_level_compares_recent_arrivals_with_the_training_mean(spark):
    from jobs import score_live

    visits = spark.createDataFrame(
        [
            (1, 1, "A", "Cargo", 150.0, True, T - timedelta(days=d, hours=1), T, 600.0, None)
            for d in range(7)
        ],
        "block int, mmsi long, name string, ship_type string, length double, large boolean, "
        "arrival timestamp, departure timestamp, stay_min double, quality_reason string",
    )

    level, large = score_live.traffic_level(visits, T, [2.0, 0.5], 7)

    assert level == pytest.approx(0.5)  # one arrival a day against two
    assert large == pytest.approx(2.0)


def test_traffic_level_keeps_a_week_without_large_ships_at_zero(spark):
    from jobs import score_live

    visits = spark.createDataFrame(
        [
            (1, 1, "A", "Fishing", 20.0, False, T - timedelta(days=d, hours=1), T, 600.0, None)
            for d in range(7)
        ],
        "block int, mmsi long, name string, ship_type string, length double, large boolean, "
        "arrival timestamp, departure timestamp, stay_min double, quality_reason string",
    )

    level, large = score_live.traffic_level(visits, T, [2.0, 0.5], 7)

    assert level == pytest.approx(0.5)
    assert large == 0.0  # a week of arrivals, none of them large: not "unknown"
