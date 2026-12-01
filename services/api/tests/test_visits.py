"""The visit endpoints against the fixture store (api/fixtures/visits_sample.json).

The sample is 16 visits to dkebj from 1 to 4 October 2026: 11 complete, 3 incomplete and
2 ambiguous; two have no departure. Expected numbers below are counted from that file.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

from api.models import Visit
from api.settings import DEFAULT_FIXTURE

REPO = Path(__file__).resolve().parents[3]


def zero(**counts: int) -> dict[str, int]:
    return {"complete": 0, "incomplete": 0, "ambiguous": 0} | counts


# ---------------------------------------------------------------- the contract


def test_visit_model_has_the_columns_of_the_spark_visits_schema_in_order():
    spark = (REPO / "spark" / "common" / "visits.py").read_text()
    schema = spark[spark.index("VISITS_SCHEMA") :]
    columns = re.findall(r'T\.StructField\("(\w+)"', schema[: schema.index("VISITS_COLUMNS")])

    assert list(Visit.model_fields) == columns


def test_every_fixture_row_has_exactly_the_contract_columns():
    rows = json.loads(DEFAULT_FIXTURE.read_text())

    assert len(rows) == 16
    assert all(list(row) == list(Visit.model_fields) for row in rows)


# ---------------------------------------------------------------- /visits


def test_visits_are_all_returned_oldest_first(client):
    visits = client.get("/visits").json()

    assert len(visits) == 16
    assert [v["arrival"] for v in visits] == sorted(v["arrival"] for v in visits)
    assert visits[0]["arrival"] == "2026-10-01T00:00:30Z"  # UTC, with the Z the dashboard expects


def test_visits_filter_on_arrival_range_quality_and_ship_type(client):
    day = {"from": "2026-10-02T00:00:00Z", "to": "2026-10-03T00:00:00Z"}

    assert [v["mmsi"] for v in client.get("/visits", params=day).json()] == [
        244650000,
        636019000,
        219004000,
    ]
    assert len(client.get("/visits", params={"quality": "complete"}).json()) == 11
    assert len(client.get("/visits", params={"ship_type": "Cargo"}).json()) == 5


def test_a_time_without_a_zone_is_read_as_utc(client):
    with_z = client.get("/visits", params={"from": "2026-10-04T00:00:00Z"}).json()
    without = client.get("/visits", params={"from": "2026-10-04T00:00:00"}).json()

    assert with_z == without
    assert len(with_z) == 3


def test_open_visits_have_no_departure_and_say_why(client):
    open_visits = [v for v in client.get("/visits").json() if v["departure"] is None]

    assert [v["mmsi"] for v in open_visits] == [538007000, 305200000]
    assert {v["quality"] for v in open_visits} == {"incomplete"}
    assert all(v["quality_reason"] for v in open_visits)


# ---------------------------------------------------------------- /movements


def test_movements_per_day_count_arrivals_and_departures_per_quality(client):
    days = {row["bucket"]: row for row in client.get("/movements").json()}

    assert list(days) == ["2026-10-01", "2026-10-02", "2026-10-03", "2026-10-04"]
    assert days["2026-10-01"]["arrivals"] == zero(complete=4, incomplete=1, ambiguous=1)
    assert days["2026-10-01"]["departures"] == zero(complete=2, incomplete=1, ambiguous=1)
    assert days["2026-10-04"]["arrivals"] == zero(complete=1, incomplete=2)
    total_arrivals = sum(sum(d["arrivals"].values()) for d in days.values())
    total_departures = sum(sum(d["departures"].values()) for d in days.values())
    assert (total_arrivals, total_departures) == (16, 14)  # two ships never seen leaving


def test_movements_count_departures_of_ships_that_arrived_before_the_range(client):
    day = {"from": "2026-10-02T00:00:00Z", "to": "2026-10-03T00:00:00Z"}

    rows = client.get("/movements", params=day).json()

    assert [r["bucket"] for r in rows] == ["2026-10-02"]
    assert rows[0]["arrivals"] == zero(complete=2, ambiguous=1)
    # Two of these ships arrived on 1 October: their departures still count on the 2nd.
    assert rows[0]["departures"] == zero(complete=4, ambiguous=1)


def test_movements_per_hour(client):
    hours = {r["bucket"]: r for r in client.get("/movements", params={"bucket": "hour"}).json()}

    seven = hours["2026-10-01T07:00:00Z"]
    assert seven["arrivals"] == zero(complete=1, ambiguous=1)
    assert seven["departures"] == zero(complete=1, ambiguous=1)


# ---------------------------------------------------------------- /vessels/{mmsi}/stays


def test_stays_of_one_vessel_newest_first(client):
    stays = client.get("/vessels/219018000/stays").json()

    assert [s["arrival"] for s in stays] == [
        "2026-10-03T09:00:00Z",
        "2026-10-01T07:40:00Z",
        "2026-10-01T07:00:00Z",
    ]
    before = client.get("/vessels/219018000/stays", params={"to": "2026-10-02T00:00:00Z"})
    assert len(before.json()) == 2


def test_a_vessel_without_visits_has_no_stays(client):
    assert client.get("/vessels/123456789/stays").json() == []


# ---------------------------------------------------------------- bad requests


def test_bad_requests_are_rejected(client):
    backwards = {"from": "2026-10-03T00:00:00Z", "to": "2026-10-02T00:00:00Z"}

    assert client.get("/visits", params=backwards).status_code == 422
    assert client.get("/visits", params={"quality": "good"}).status_code == 422
    assert client.get("/visits", params={"from": "yesterday"}).status_code == 422
    assert client.get("/movements", params={"bucket": "week"}).status_code == 422
    assert client.get("/vessels/abc/stays").status_code == 422
    assert client.get("/visits", params={"port": "zzzzz"}).status_code == 404
