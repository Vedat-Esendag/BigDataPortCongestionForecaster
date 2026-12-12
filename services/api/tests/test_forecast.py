"""/forecast (#79) against the fixture store and a stand-in for Cassandra.

The fixture (api/fixtures/forecast_sample.json) is real rows: two runs of spark/jobs/score_eta.py
on a laptop, on a copy of the live feed, written to the compose Cassandra and read back. The run
of 12 Dec 08:00 UTC (the newest) has 2 ships, both heading in; the run of 11 Dec 17:00 has 5:
3 heading in, 1 waiting off port, 1 leaving. Expected values below are read from that file.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from conftest import DownStore
from fastapi.testclient import TestClient

from api.main import create_app
from api.models import ShipForecast
from api.settings import DEFAULT_FORECAST_FIXTURE, load_settings
from api.stores import RUN_FIELDS
from api.stores.cassandra import NEWEST_RUN_CQL, RUN_SHIPS_CQL, CassandraStore

REPO = Path(__file__).resolve().parents[3]
TABLES = json.loads(DEFAULT_FORECAST_FIXTURE.read_text())


def _table_columns(table: str) -> list[str]:
    schema = (REPO / "cassandra" / "schema.cql").read_text()
    body = schema[schema.index(f"CREATE TABLE IF NOT EXISTS {table} (") :]
    body = body[: body.index("PRIMARY KEY")]
    return re.findall(r"^  (\w+)\s+\w+", body, flags=re.MULTILINE)


def _client_on(tmp_path: Path, tables: dict) -> TestClient:
    path = tmp_path / "forecast.json"
    path.write_text(json.dumps(tables))
    settings = dataclasses.replace(load_settings(), forecast_fixture=path)
    return TestClient(create_app(settings))


# ---------------------------------------------------------------- the contract


def test_ship_forecast_is_the_run_fields_then_the_columns_of_eta_ships_by_run():
    ship_columns = _table_columns("eta_ships_by_run")

    assert ship_columns[:2] == ["port", "scored_at"]
    assert list(ShipForecast.model_fields) == ["port", *RUN_FIELDS, *ship_columns[2:]]
    assert set(RUN_FIELDS) <= set(_table_columns("eta_runs_by_port"))


def test_the_fixture_rows_have_exactly_the_columns_of_the_two_tables():
    runs, ships = TABLES["eta_runs_by_port"], TABLES["eta_ships_by_run"]

    assert (len(runs), len(ships)) == (2, 7)
    assert all(list(r) == _table_columns("eta_runs_by_port") for r in runs)
    assert all(list(s) == _table_columns("eta_ships_by_run") for s in ships)


# ---------------------------------------------------------------- the fixture store


def test_forecast_is_the_newest_runs_ships_with_its_time_and_model(client):
    ships = client.get("/forecast").json()

    newest = TABLES["eta_runs_by_port"][0]
    assert newest["scored_at"].startswith("2026-12-12T08:00")
    assert len(ships) == newest["ships"] == 2
    assert {s["scored_at"] for s in ships} == {"2026-12-12T08:00:00Z"}  # UTC, with the Z
    assert {s["model_version"] for s in ships} == {"v=20261212T045908Z"}
    assert {s["model_git_sha"] for s in ships} == {"abef6b0a4767181c0e725e8949bdade05344f856"}
    assert [(s["mmsi"], s["status"]) for s in ships] == [
        (246058000, "heading_in"),  # SIF R, 2.9 nm
        (219011225, "heading_in"),  # RI323 KITTY SUSAN, 3.8 nm
    ]
    assert client.get("/forecast", params={"port": "dkebj"}).json() == ships


def test_forecast_for_an_unknown_port_is_404(client):
    assert client.get("/forecast", params={"port": "nowhere"}).status_code == 404


def test_ships_heading_in_come_first_with_an_eta_and_the_others_have_none(tmp_path):
    older = {
        "eta_runs_by_port": TABLES["eta_runs_by_port"][1:],
        "eta_ships_by_run": TABLES["eta_ships_by_run"],
    }
    with _client_on(tmp_path, older) as client:
        ships = client.get("/forecast").json()

    assert [(s["mmsi"], s["status"]) for s in ships] == [
        (232040897, "heading_in"),  # MO8, 1.3 nm
        (246058000, "heading_in"),  # SIF R, 3.9 nm
        (232585000, "heading_in"),  # 4.5 nm
        (219298000, "waiting_off_port"),  # BALDER R
        (219419000, "leaving"),  # ESVAGT HEIDI
    ]
    assert {s["scored_at"] for s in ships} == {"2026-12-11T17:00:00Z"}
    for s in ships[:3]:
        eta = datetime.fromisoformat(s["eta"])
        position = datetime.fromisoformat(s["position_ts"])
        # Cassandra keeps timestamps to the millisecond.
        minutes = timedelta(minutes=s["minutes_to_arrival"])
        assert eta - position == pytest.approx(minutes, abs=timedelta(milliseconds=1))
        assert s["typical_error_min"] > 0 and s["method"] == "distance_speed"
    for s in ships[3:]:
        assert (s["eta"], s["typical_error_min"], s["minutes_to_arrival"], s["method"]) == (
            None,
            None,
            None,
            None,
        )


def test_no_run_stored_is_an_empty_list_not_an_error(tmp_path):
    with _client_on(tmp_path, {"eta_runs_by_port": [], "eta_ships_by_run": []}) as client:
        response = client.get("/forecast")

    assert response.status_code == 200
    assert response.json() == []


def test_forecast_when_the_store_is_down_is_503():
    app = create_app()
    app.state.store = DownStore()
    with TestClient(app) as client:
        response = client.get("/forecast")

    assert response.status_code == 503
    assert response.json()["store"] == "cassandra"


# ---------------------------------------------------------------- the Cassandra store


def _utc(value: str) -> datetime:
    return datetime.fromisoformat(value).astimezone(UTC)


class _Tables:
    """Answers the two forecast queries from the fixture rows, as CassandraStore._query does
    (timestamps as UTC datetimes, the newest run first), and records what was asked."""

    def __init__(self, runs: list[dict], ships: list[dict]) -> None:
        self.runs = sorted(runs, key=lambda r: r["scored_at"], reverse=True)
        self.ships = ships
        self.asked: list[tuple] = []

    async def query(self, cql: str, *params):
        self.asked.append((cql, *params))
        if cql == NEWEST_RUN_CQL:
            return [
                {f: _utc(r[f]) if f in ("scored_at", "data_until") else r[f] for f in RUN_FIELDS}
                for r in self.runs
                if r["port"] == params[0]
            ][:1]
        assert cql == RUN_SHIPS_CQL
        port, at = params
        return [
            {k: _utc(v) if k in ("scored_at", "position_ts", "eta", "crew_eta") and v else v
             for k, v in s.items()}
            for s in self.ships
            if s["port"] == port and _utc(s["scored_at"]) == at
        ]  # fmt: skip


def _store(tables: _Tables) -> CassandraStore:
    store = CassandraStore(load_settings())
    store._query = tables.query  # type: ignore[method-assign]
    return store


def test_cassandra_reads_the_newest_run_then_only_its_ships():
    tables = _Tables(TABLES["eta_runs_by_port"], TABLES["eta_ships_by_run"])

    ships = asyncio.run(_store(tables).forecast("dkebj"))

    newest = datetime(2026, 12, 12, 8, tzinfo=UTC)
    assert tables.asked == [(NEWEST_RUN_CQL, "dkebj"), (RUN_SHIPS_CQL, "dkebj", newest)]
    assert [s.mmsi for s in ships] == [246058000, 219011225]
    assert {s.scored_at for s in ships} == {newest}


def test_cassandra_with_no_run_is_an_empty_list_and_reads_no_ships():
    tables = _Tables([], TABLES["eta_ships_by_run"])

    assert asyncio.run(_store(tables).forecast("dkebj")) == []
    assert tables.asked == [(NEWEST_RUN_CQL, "dkebj")]
