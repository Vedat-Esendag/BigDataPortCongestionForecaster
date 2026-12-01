"""Visits (#20, docs/spark-milestones.md V1) on tracks small enough to check by hand.

One report per minute of each leg, so minutes and message counts can be read off the legs. The
track builder follows the one in PR #38's tests.
"""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest
from pyspark.sql import Row

from common import esbjerg_r1 as r1
from common import visits as V

T0 = datetime(2026, 10, 10, 6, 0)
SEA = (55.40, 8.20)  # outside PORT_ZONE
QUAY = (55.465, 8.44)  # inside PORT_ZONE, outside NORDBY_ZONE
NORDBY_STRIP = (55.45, 8.400)  # inside NORDBY_ZONE, outside PORT_ZONE: outside the harbour
SILENT = None  # a leg with no reports: the ship is quiet, time goes on


def track(
    mmsi: str, legs, start: datetime = T0, shiptype: str = "Cargo", length=120.0, step: int = 1
):
    """legs: (position, minutes); one standardized row every `step` minutes of each leg (the
    leg's first minute always has one)."""
    rows, t = [], start
    for pos, minutes in legs:
        for i in range(minutes):
            if pos is not SILENT and i % step == 0:
                row = {c: None for c in r1.STANDARDIZED_SCHEMA.fieldNames()}
                still = pos == QUAY
                row.update(
                    ts=t,
                    mobile="Class A",
                    mmsi=mmsi,
                    lat=pos[0],
                    lon=pos[1],
                    sog=0.0 if still else 10.0,
                    nav="Moored" if still else "Under way using engine",
                    name="SHIP " + mmsi,
                    shiptype=shiptype,
                    length=length,
                    ts_raw=t.strftime("%Y-%m-%d %H:%M:%S"),
                    day=t.strftime("%Y-%m-%d"),
                    line_no=len(rows),
                    chunk=0,
                )
                rows.append(row)
            t += timedelta(minutes=1)
    return rows


def visits_of(spark, *tracks) -> list[dict]:
    rows = [r for t in tracks for r in t]
    std = spark.createDataFrame([Row(**r) for r in rows], r1.STANDARDIZED_SCHEMA)
    days = sorted({r["day"] for r in rows})
    out = V.find_visits(std, days)
    assert tuple(out.columns) == V.VISITS_COLUMNS
    return [r.asDict() for r in out.orderBy("mmsi", "arrival").collect()]


def at(minutes: int) -> datetime:
    return T0 + timedelta(minutes=minutes)


def test_complete_visit(spark):
    [v] = visits_of(spark, track("219000001", [(SEA, 20), (QUAY, 120), (SEA, 20)]))
    assert v == {
        "port": "dkebj",
        "visit_id": "219000001-2026-10-10T06:20:00Z",
        "mmsi": 219000001,
        "name": "SHIP 219000001",
        "ship_type": "Cargo",
        "length": 120.0,
        "large": True,
        "arrival": at(20),
        "departure": at(139),
        "stay_min": pytest.approx(119.0),
        "quality": "complete",
        "quality_reason": None,
        "messages": 120,
        "max_gap_min": pytest.approx(1.0),
        "block": 0,
        "month": "2026-10",
    }


def test_already_inside_at_window_start_is_incomplete(spark):
    [v] = visits_of(spark, track("219000002", [(QUAY, 60), (SEA, 20)]))
    assert v["arrival"] == at(0)
    assert v["departure"] == at(59)
    assert v["quality"] == "incomplete"
    assert v["quality_reason"] == V.REASON_INSIDE_AT_START


def test_no_exit_before_window_end_is_incomplete_without_departure(spark):
    [v] = visits_of(spark, track("219000003", [(SEA, 10), (QUAY, 60)]))
    assert v["arrival"] == at(10)
    assert v["departure"] is None
    assert v["stay_min"] is None
    assert v["quality"] == "incomplete"
    assert v["quality_reason"] == V.REASON_NO_EXIT


def test_cut_at_both_ends_gives_both_reasons(spark):
    [v] = visits_of(spark, track("219000004", [(QUAY, 30)]))
    assert v["quality"] == "incomplete"
    assert v["quality_reason"] == f"{V.REASON_INSIDE_AT_START}; {V.REASON_NO_EXIT}"


def test_exit_of_30_min_splits_the_stay_into_two_visits(spark):
    first, second = visits_of(
        spark, track("219000005", [(SEA, 10), (QUAY, 60), (SEA, 30), (QUAY, 60), (SEA, 10)])
    )
    assert (first["arrival"], first["departure"]) == (at(10), at(69))
    assert (second["arrival"], second["departure"]) == (at(100), at(159))
    assert first["quality"] == second["quality"] == "complete"
    assert first["visit_id"] != second["visit_id"]


def test_exit_under_30_min_is_jitter_and_keeps_one_visit(spark):
    [v] = visits_of(
        spark, track("219000006", [(SEA, 10), (QUAY, 60), (SEA, 29), (QUAY, 60), (SEA, 10)])
    )
    assert (v["arrival"], v["departure"]) == (at(10), at(158))
    assert v["messages"] == 120  # the 29 minutes outside are not messages inside the harbour
    assert v["max_gap_min"] == pytest.approx(1.0)
    assert v["quality"] == "complete"


def test_silent_gap_over_6_h_stays_one_visit_flagged_ambiguous(spark):
    [v] = visits_of(
        spark, track("219000007", [(SEA, 10), (QUAY, 30), (SILENT, 7 * 60), (QUAY, 30), (SEA, 10)])
    )
    assert (v["arrival"], v["departure"]) == (at(10), at(10 + 30 + 420 + 29))
    assert v["messages"] == 60
    assert v["max_gap_min"] == pytest.approx(421.0)
    assert v["quality"] == "ambiguous"
    assert v["quality_reason"] == V.REASON_LONG_GAP


def test_silent_gap_of_6_h_or_less_is_complete(spark):
    [v] = visits_of(
        spark, track("219000008", [(SEA, 10), (QUAY, 30), (SILENT, 5 * 60), (QUAY, 30), (SEA, 10)])
    )
    assert v["quality"] == "complete"


def test_stay_under_10_min_is_ambiguous(spark):
    [v] = visits_of(spark, track("219000009", [(SEA, 10), (QUAY, 5), (SEA, 10)]))
    assert v["stay_min"] == pytest.approx(4.0)
    assert v["quality"] == "ambiguous"
    assert v["quality_reason"] == V.REASON_SHORT_STAY


def test_nordby_ferry_harbour_is_outside(spark):
    assert visits_of(spark, track("219000010", [(SEA, 10), (NORDBY_STRIP, 60), (SEA, 10)])) == []


def test_ship_type_and_large_follow_the_arrivals_analysis(spark):
    ferry = track("219000011", [(SEA, 5), (QUAY, 20), (SEA, 5)], shiptype="Passenger", length=150.0)
    unknown = track("219000012", [(SEA, 5), (QUAY, 20), (SEA, 5)], shiptype=None, length=None)
    a, b = visits_of(spark, ferry, unknown)
    assert (a["ship_type"], a["large"]) == ("Passenger", False)
    assert (b["ship_type"], b["length"], b["large"]) == ("Undefined", None, False)


def test_visit_across_midnight_belongs_to_the_month_of_its_arrival(spark):
    start = datetime(2026, 10, 31, 23, 0)
    [v] = visits_of(spark, track("219000013", [(SEA, 10), (QUAY, 120), (SEA, 10)], start=start))
    assert v["arrival"] == datetime(2026, 10, 31, 23, 10)
    assert v["departure"] == datetime(2026, 11, 1, 1, 9)
    assert v["month"] == "2026-10"
    assert v["quality"] == "complete"
