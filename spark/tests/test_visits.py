"""Port call detection (common/visits.py) and weather buckets (common/weather.py) on tracks small
enough to check by hand. Coordinates are inside the Esbjerg zones of config/ports.yaml."""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest
from pyspark.sql import functions as F

from common import visits as V
from common.config import get_port, load_ports
from common.esbjerg_r1 import STANDARDIZED_SCHEMA
from common.weather import WAVE_EDGES, bucket

T0 = datetime(2025, 9, 10, 6, 0)
SEA = (55.55, 8.05)  # approach zone, west of the anchorage
ANCHOR = (55.42, 8.15)  # anchorage
QUAY = (55.465, 8.44)  # berth area
OUT = (55.25, 8.55)  # inside the data box but outside every zone


@pytest.fixture(scope="module")
def port():
    return get_port(load_ports(), "dkebj")


def track(mmsi: str, legs, eta: str | None = None, shiptype: str = "Cargo"):
    """legs: (position, sog, minutes); one report per minute of each leg."""
    rows, t = [], T0
    for (lat, lon), sog, minutes in legs:
        for _ in range(minutes):
            rows.append(
                (
                    t,
                    "Class A",
                    mmsi,
                    lat,
                    lon,
                    None,
                    float(sog),
                    0.0,
                    0.0,
                    None,
                    "SHIP " + mmsi,
                    shiptype,
                    None,
                    20.0,
                    120.0,
                    7.5,
                    "ESBJERG",
                    eta,
                    None,
                    t.strftime("%Y-%m-%d"),
                    0,
                    0,
                )
            )
            t += timedelta(minutes=1)
    return rows


def calls_for(spark, port, *tracks):
    rows = [r for t in tracks for r in t]
    return {
        r["mmsi"]: r
        for r in V.port_calls(spark.createDataFrame(rows, STANDARDIZED_SCHEMA), port).collect()
    }


def test_polygon_and_zones(spark, port):
    df = spark.createDataFrame([QUAY, ANCHOR, SEA, OUT, (None, None)], "lat double, lon double")
    got = [r[0] for r in df.select(V.zone(F.col("lat"), F.col("lon"), port)).collect()]
    assert got == ["berth", "anchorage", "approach", "outside", "outside"]


def test_ship_that_waits_at_anchor_then_berths(spark, port):
    ship = track(
        "219000001",
        [
            (OUT, 12.0, 40),
            (SEA, 12.0, 20),
            (ANCHOR, 0.1, 90),
            (SEA, 8.0, 10),
            (QUAY, 0.0, 60),
            (SEA, 10.0, 10),
            (OUT, 10.0, 40),
        ],
        eta="10/09/2026 07:00:00",  # DMA's guessed year is wrong; the ETA is 07:00 on the 10th
    )
    c = calls_for(spark, port, ship)[219000001]
    assert c["outcome"] == "berthed"
    assert c["enter_time"] == T0 + timedelta(minutes=40)
    assert c["berth_time"] == T0 + timedelta(minutes=160)
    assert c["wait_min"] == pytest.approx(90, abs=1)
    assert c["approach_min"] == pytest.approx(120, abs=1)
    assert c["eta_broadcast"] == datetime(2025, 9, 10, 7, 0)  # year repaired to 2025
    assert c["eta_error_min"] == pytest.approx(100, abs=1)  # 08:40 at the quay, 07:00 promised
    assert c["ship_group"] == "merchant"
    assert not c["cut_at_start"] and not c["cut_at_end"]


def test_ship_that_goes_straight_in_and_one_that_passes(spark, port):
    straight = track("219000002", [(OUT, 12.0, 5), (SEA, 12.0, 30), (QUAY, 0.2, 40), (OUT, 0, 5)])
    passing = track(
        "219000003", [(OUT, 12.0, 5), (SEA, 12.0, 30), (OUT, 12.0, 20)], shiptype="Tanker"
    )
    calls = calls_for(spark, port, straight, passing)
    assert calls[219000002]["outcome"] == "berthed"
    assert calls[219000002]["wait_min"] == 0
    assert calls[219000003]["outcome"] == "passed_through"
    assert calls[219000003]["berth_time"] is None


def test_short_stop_at_the_quay_is_not_a_berthing(spark, port):
    # 10 minutes still in the berth area is below MIN_BERTH_MIN (15)
    ship = track("219000004", [(OUT, 12.0, 5), (SEA, 12.0, 30), (QUAY, 0.0, 10), (OUT, 12, 5)])
    assert calls_for(spark, port, ship)[219000004]["outcome"] == "passed_through"


def test_eta_far_from_the_entry_is_dropped(spark):
    df = spark.createDataFrame(
        [
            ("24/03/2026 14:00:00", datetime(2025, 9, 1)),
            ("31/12/2025 23:30:00", datetime(2026, 1, 1)),
            ("not a date", datetime(2025, 9, 1)),
        ],
        "eta string, seen timestamp",
    )
    got = [r[0] for r in df.select(V.parse_eta(F.col("eta"), F.col("seen"))).collect()]
    assert got == [None, datetime(2025, 12, 31, 23, 30), None]


def test_wave_buckets(spark):
    df = spark.createDataFrame([(0.2,), (1.0,), (1.49,), (3.5,), (None,)], "w double")
    got = [r[0] for r in df.select(bucket(F.col("w"), WAVE_EDGES, "m")).collect()]
    assert got == ["0-0.5 m", "1-1.5 m", "1-1.5 m", "3+ m", None]
