"""The dashboard endpoints and fields (M2) against the fixture store, and the Cassandra queries.

Fixtures: api/fixtures/dashboard_sample.json holds real rows: the profiles of the vessels in the
shipped visit and forecast samples that the data2 profile fold found (63 of 78; the visits sample
is made up, so its vessels have none), and the five stats documents built from the 14 to 16 Dec
live runs, the live model's evaluation and the crew ETA table. Expected values are read from
those files.
"""

from __future__ import annotations

import dataclasses
import json
import re
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import pytest
from conftest import DownStore
from fastapi.testclient import TestClient

from api.dashboard import ProfileCache, eta_history, known_arrival
from api.dashboard_config import load_dashboard_config
from api.errors import StoreUnavailable
from api.main import create_app
from api.models import LivePosition, VesselProfile, Visit
from api.settings import DEFAULT_DASHBOARD_FIXTURE, load_settings
from api.stores import cassandra as C

REPO = Path(__file__).resolve().parents[3]
DASHBOARD = json.loads(DEFAULT_DASHBOARD_FIXTURE.read_text())
PROFILES = {p["mmsi"]: p for p in DASHBOARD["vessel_profiles"]}
STATS = {d["name"]: d for d in DASHBOARD["dashboard_stats"]}
CONFIG = load_dashboard_config(REPO / "config" / "dashboard.yaml")
NEWEST = "2026-12-12T08:00:00Z"
OLDER = "2026-12-11T17:00:00Z"


def _table_columns(table: str) -> list[str]:
    schema = (REPO / "cassandra" / "schema.cql").read_text()
    body = schema[schema.index(f"CREATE TABLE IF NOT EXISTS {table} (") :]
    return re.findall(r"^  (\w+)\s+\w+", body[: body.index("PRIMARY KEY")], flags=re.MULTILINE)


def _client(tmp_path: Path | None = None, dashboard: dict | None = None) -> TestClient:
    settings = load_settings()
    if dashboard is not None and tmp_path is not None:
        path = tmp_path / "dashboard.json"
        path.write_text(json.dumps(dashboard))
        settings = dataclasses.replace(settings, dashboard_fixture=path)
    return TestClient(create_app(settings))


# ---------------------------------------------------------------- contract and config


def test_the_profile_model_is_the_columns_of_vessel_profiles():
    assert list(VesselProfile.model_fields) == _table_columns("vessel_profiles")
    assert all(list(p) == _table_columns("vessel_profiles") for p in PROFILES.values())


@pytest.mark.parametrize(
    ("ship_type", "length", "group"),
    [
        ("Cargo", 196.0, "merchant"),
        ("Passenger", 50.0, "merchant"),
        ("Cargo", 39.0, "offshore_service"),
        ("Tanker", None, "offshore_service"),
        ("Passenger", 49.9, "passenger"),
        ("HSC", 30.0, "wind_crew"),
        ("Port tender", 20.0, "tugs_pilots"),
        ("SAR", 90.0, "rescue_standby"),
        (None, None, "offshore_service"),
    ],
)
def test_the_api_applies_the_same_group_rule_as_spark(ship_type, length, group):
    # spark/tests/test_vessel_profiles.py checks the same cases against the same config file
    assert CONFIG.group_of(ship_type, length) == group


HAND = {
    220600000: "rescue_standby",  # ESVAGT BETA
    219449000: "rescue_standby",  # ESVAGT SERVER
    219370000: "offshore_service",  # WIND ENTERPRISE
    219032994: "offshore_service",  # WIND PEAK
    258687000: "offshore_service",  # ISLAND DILIGENCE
    210369000: "offshore_service",  # EDT JANE
    219000604: "passenger",  # M/F FENJA
    219029233: "passenger",  # GROTTE
    258032600: "passenger",  # HELGOEY
}


def test_the_api_reads_the_same_nine_vessels_classified_by_hand():
    # spark/tests/test_vessel_profiles.py holds the same list against the same config file
    assert CONFIG.overrides == HAND
    assert CONFIG.group_of("Cargo", 77.0, 220600000) == "rescue_standby"
    assert CONFIG.group_of("Passenger", 50.0, 219029233) == "passenger"
    assert CONFIG.group_of("Cargo", 70.0, 258129000) == "merchant"  # HALTBAKK STAR: not listed
    assert CONFIG.group_of("Cargo", 77.0) == "merchant"


def test_the_vessels_classified_by_hand_are_not_merchant_on_live(client, tmp_path):
    # From their profiles (the profiles job applied the list) ...
    rows = {r["mmsi"]: r for r in client.get("/live").json()}
    present = [m for m in HAND if m in rows]
    assert len(present) == 5  # ESVAGT BETA, WIND PEAK, ISLAND DILIGENCE, M/F FENJA, GROTTE
    fields = ("group", "merchant", "profiled")
    for m in present:
        assert tuple(rows[m][f] for f in fields) == (HAND[m], False, True)
    # ... and without profiles, from the same list in the config
    with _client(tmp_path, {"vessel_profiles": [], "dashboard_stats": []}) as bare:
        rows = {r["mmsi"]: r for r in bare.get("/live").json()}
    for m in present:
        assert tuple(rows[m][f] for f in fields) == (HAND[m], False, False)


def test_the_range_is_13_minutes_for_distance_speed_up_to_120():
    assert CONFIG.range_min("distance_speed", 120.0) == 13.0
    assert CONFIG.range_min("distance_speed", 121.0) is None
    assert CONFIG.range_min("model", 20.0) is None


# ---------------------------------------------------------------- the changed endpoints


def test_live_rows_carry_the_profile_group_and_size_and_keep_their_old_fields(client):
    rows = client.get("/live").json()
    old = [k for k in LivePosition.model_fields]
    assert len(rows) == 53 and all(set(old) <= set(r) for r in rows)
    profiled = [r for r in rows if r["profiled"]]
    assert len(profiled) == 50
    for r in profiled:
        p = PROFILES[r["mmsi"]]
        assert (r["group"], r["merchant"], r["length"], r["flag"]) == (
            p["vessel_group"], p["merchant"], p["length"], p["flag"],
        )  # fmt: skip
    # without a profile: the rule on the live AIS type, length unknown, never merchant
    unprofiled = {r["mmsi"]: r for r in rows if not r["profiled"]}
    assert unprofiled[228016600]["group"] == "passenger"
    assert unprofiled[440158000]["group"] == "offshore_service"
    assert not any(r["merchant"] for r in unprofiled.values())


def test_visits_carry_the_group_and_whether_the_arrival_is_known(client):
    rows = {(r["visit_id"]): r for r in client.get("/visits").json()}
    by_name = {r["name"]: r for r in rows.values()}
    # The made-up sample vessels have no profile: the rule uses the visit's type and length
    assert by_name["NORDIC STAR"]["group"] == "merchant" and by_name["NORDIC STAR"]["merchant"]
    assert by_name["NOORDZEE TRADER"]["merchant"]  # 89.9 m Cargo: merchant now, large before
    assert by_name["NOORDZEE TRADER"]["large"] is False  # the old flag is left as it was
    assert by_name["FANOE"]["group"] == "passenger"  # 49.9 m
    assert by_name["ESBJERG PILOT"]["known_arrival"] is False  # already inside at window start
    assert sum(not r["known_arrival"] for r in rows.values()) == 1


def test_the_forecast_rows_get_the_range_and_the_group(client):
    rows = client.get("/forecast").json()
    assert {r["name"] for r in rows} == {"RI323 KITTY SUSAN", "SIF R"}
    for r in rows:
        assert r["range_min"] == 13.0  # distance_speed, 34 and 49 min out
        assert r["group"] == PROFILES[r["mmsi"]]["vessel_group"]
        assert r["typical_error_min"] is not None  # still served, for old clients


def test_a_stored_run_can_be_replayed(client):
    rows = client.get("/forecast", params={"run": OLDER}).json()
    assert len(rows) == 5 and all(r["scored_at"].startswith("2026-12-11T17:00") for r in rows)
    statuses = Counter(r["status"] for r in rows)
    assert statuses == {"heading_in": 3, "waiting_off_port": 1, "leaving": 1}
    assert all(r["range_min"] is None for r in rows if r["status"] != "heading_in")
    live = client.get("/live", params={"run": OLDER}).json()
    assert len(live) == 62


def test_an_unknown_run_is_404(client):
    response = client.get("/forecast", params={"run": "2026-12-12T08:15:00Z"})
    assert response.status_code == 404
    assert client.get("/live", params={"run": "2026-12-12T08:15:00Z"}).status_code == 404


def test_the_runs_newest_first_with_their_counts(client):
    runs = client.get("/forecast/runs").json()
    assert [r["scored_at"][:16] for r in runs] == ["2026-12-12T08:00", "2026-12-11T17:00"]
    assert (runs[1]["ships"], runs[1]["heading_in"], runs[1]["leaving"]) == (5, 3, 1)
    assert len(client.get("/forecast/runs", params={"limit": 1}).json()) == 1
    assert client.get("/forecast/runs", params={"limit": 0}).status_code == 422


# ---------------------------------------------------------------- vessels


def test_vessels_are_every_visiting_vessel_with_numbers_from_the_visits(client):
    vessels = client.get("/vessels").json()
    visits = client.get("/visits").json()
    assert len(vessels) == len({v["mmsi"] for v in visits}) == 12
    assert sum(v["visits"] for v in vessels) == len(visits)
    star = next(v for v in vessels if v["name"] == "NORDIC STAR")
    assert (star["visits"], star["complete_visits"], star["usual_stay_min"]) == (2, 2, 502.5)
    assert star["time_in_port_min"] == 1005.0 and len(star["strip"]) == 2
    arrivals = [v["last_arrival"] for v in vessels]
    assert arrivals == sorted(arrivals, reverse=True)
    # one merchant count for every page: the same group as each of its visits
    groups = {v["mmsi"]: v["merchant"] for v in visits}
    assert all(groups[v["mmsi"]] == v["merchant"] for v in vessels)


def test_one_vessel_in_full(client):
    v = client.get("/vessels/219018000").json()  # FANOE: 3 visits, one ambiguous
    assert (v["name"], v["visits"], v["complete_visits"], v["usual_stay_min"]) == (
        "FANOE", 3, 2, 13.0,
    )  # fmt: skip
    assert v["profile"] is None and v["live"] is None
    assert v["same_type"] == {
        "ship_type": "Passenger", "vessels": 1, "usual_stay_min": 13.0, "length_m": 49.9,
        "visits": 3.0,
    }  # fmt: skip


def test_a_vessel_seen_live_but_never_visiting_has_a_profile_and_a_live_row(client):
    mmsi = 246058000  # SIF R: in the forecast sample, not in the visits sample
    v = client.get(f"/vessels/{mmsi}").json()
    assert v["visits"] == 0 and v["profile"]["mmsi"] == mmsi
    assert v["live"]["status"] == "heading_in" and v["group"] == "dredging"


def test_an_unknown_vessel_is_404(client):
    assert client.get("/vessels/123456789").status_code == 404


# ---------------------------------------------------------------- ETA history and stats


def test_one_vessels_etas_come_from_the_daily_check(client):
    mmsi = 219027992  # ARCTIC OCEAN, 15 Dec
    rows = [r for r in STATS["eta_live"]["data"]["rows"] if r["mmsi"] == mmsi]
    got = client.get(f"/forecast/{mmsi}/runs").json()
    assert got["checked_until"].startswith("2026-12-16T00:29")
    assert len(got["rows"]) == len(rows) == 3
    assert all(r["checked"] for r in got["rows"])
    first = min(got["rows"], key=lambda r: r["scored_at"])
    assert first["arrival"].startswith("2026-12-15T23:13:06")
    assert first["error_min"] == pytest.approx(10.5, abs=0.05)


def test_runs_after_the_check_come_unchecked():
    at = datetime(2026, 12, 16, 0, 45, tzinfo=UTC)
    tail = [
        {"mmsi": 1, "status": "heading_in", "scored_at": at, "position_ts": at, "eta": at,
         "minutes_to_arrival": 20.0, "method": "distance_speed", "distance_nm": 3.0, "sog": 9.0,
         "crew_eta": None},
        {"mmsi": 1, "status": "leaving", "scored_at": at, "position_ts": at, "eta": None,
         "minutes_to_arrival": None, "method": None},
        {"mmsi": 2, "status": "heading_in", "scored_at": at, "position_ts": at, "eta": at,
         "minutes_to_arrival": 20.0, "method": "model"},
    ]  # fmt: skip
    history = eta_history(1, {"rows": []}, at, tail, CONFIG)
    (row,) = history.rows
    assert (row.checked, row.range_min, row.arrival) == (False, 13.0, None)


@pytest.mark.parametrize("name", ["eta_test", "eta_live", "crew_eta", "pipeline", "quality"])
def test_every_stats_document_is_served(client, name):
    got = client.get(f"/stats/{name}").json()
    assert got["name"] == name and got["data"] == STATS[name]["data"]


def test_the_stats_hold_the_numbers_of_the_eta_report(client):
    live = client.get("/stats/eta_live").json()["data"]["summary"]
    assert (live["predictions"], live["interrupted"]) == (70, 10)
    assert live["by_lead"]["under_30"]["inside_range"] == 32
    crew = client.get("/stats/crew_eta").json()["data"]["all"]
    assert (crew["arrivals"], crew["median_min"], crew["within_1h_pct"]) == (1389, -53.0, 34.4)


def test_an_unknown_stat_is_refused_and_a_missing_one_is_404(tmp_path):
    with _client(tmp_path, {"vessel_profiles": [], "dashboard_stats": []}) as client:
        assert client.get("/stats/eta_tset").status_code == 422
        assert client.get("/stats/eta_live").status_code == 404
        # no check yet: the vessel's ETAs are the runs' rows, unchecked
        got = client.get("/forecast/246058000/runs").json()
        assert got["checked_until"] is None and not any(r["checked"] for r in got["rows"])
        # no profiles yet: every row still served, with the rule's group
        assert all(not r["profiled"] for r in client.get("/live").json())


# ---------------------------------------------------------------- outages


@pytest.mark.parametrize(
    "path",
    ["/vessels", "/vessels/219018000", "/forecast/runs", "/forecast/1/runs", "/stats/quality"],
)
def test_new_endpoints_say_503_when_cassandra_is_down(path):
    app = create_app()
    app.state.store = DownStore()
    app.state.profiles = ProfileCache(app.state.store)
    with TestClient(app) as client:
        response = client.get(path)
    assert response.status_code == 503 and response.json()["store"] == "cassandra"


class ProfilesDown:
    def __init__(self):
        self.calls = 0

    async def profiles(self, port):
        self.calls += 1
        raise StoreUnavailable("cassandra", "vessel_profiles missing")


def test_the_rows_are_served_without_profiles_if_they_cannot_be_read():
    import asyncio

    store = ProfilesDown()
    cache = ProfileCache(store, ttl=600)
    assert asyncio.run(cache.get("dkebj")) == {}
    assert asyncio.run(cache.get("dkebj")) == {}
    assert store.calls == 2  # not cached: tried again on the next request


def test_known_arrival():
    base = {
        "port": "dkebj", "visit_id": "v", "mmsi": 1, "name": None, "ship_type": "Cargo",
        "length": None, "large": False, "arrival": "2026-08-01T00:00:00Z", "departure": None,
        "stay_min": None, "quality": "incomplete", "messages": 1, "max_gap_min": 0.0, "block": 0,
        "month": "2026-08",
    }  # fmt: skip
    reason = "already inside at window start; no exit seen before window end"
    assert not known_arrival(Visit(**base, quality_reason=reason))
    assert known_arrival(Visit(**base, quality_reason="no exit seen before window end"))


# ---------------------------------------------------------------- the Cassandra queries


def test_every_new_query_names_the_partition_key():
    assert C.RUNS_CQL.endswith("FROM eta_runs_by_port WHERE port = ? LIMIT ?")
    assert C.RUN_AT_CQL.endswith("WHERE port = ? AND scored_at = ?")
    assert C.PROFILES_CQL == "SELECT * FROM vessel_profiles WHERE port = ?"
    assert C.STAT_CQL.endswith("FROM dashboard_stats WHERE name = ?")
    for cql in (C.RUNS_CQL, C.RUN_AT_CQL, C.PROFILES_CQL, C.STAT_CQL):
        assert "ALLOW FILTERING" not in cql


class FakeSession:
    def __init__(self, rows_by_cql):
        self.rows_by_cql = rows_by_cql
        self.calls = []

    def prepare(self, cql):
        return cql

    def execute(self, statement, params):
        self.calls.append((statement, params))
        return self.rows_by_cql.get(statement, [])


def _store(rows_by_cql):
    store = C.CassandraStore(load_settings())
    store._session = FakeSession(rows_by_cql)
    return store


def test_the_cassandra_store_reads_a_stat_and_a_stored_run():
    import asyncio

    at = datetime(2026, 12, 16, 1, 20)
    store = _store({C.STAT_CQL: [{"name": "quality", "json": '{"profiles": 2}', "updated_at": at}]})
    doc = asyncio.run(store.stat("quality"))
    assert doc.data == {"profiles": 2} and doc.updated_at == at.replace(tzinfo=UTC)
    assert asyncio.run(_store({}).stat("quality")) is None
    assert asyncio.run(_store({}).run_at("dkebj", at)) is None
    assert asyncio.run(_store({}).forecast("dkebj", at)) == []
