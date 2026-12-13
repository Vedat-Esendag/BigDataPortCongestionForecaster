"""/live (#81) against the fixture store and a stand-in for Cassandra.

The fixture (api/fixtures/forecast_sample.json, "live_positions_by_run") is real rows: the live
positions of the same two score_eta.py runs as the /forecast sample, written to the compose
Cassandra on a laptop and read back. The run of 12 Dec 08:00 UTC (the newest) has 53: 2 heading
in, 51 in the harbour; the run of 11 Dec 17:00 has 62. Expected values are read from that file.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import re
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

from conftest import DownStore
from fastapi.testclient import TestClient

from api.main import create_app
from api.models import LIVE_STATUSES, LivePosition
from api.settings import DEFAULT_FORECAST_FIXTURE, load_settings
from api.stores.cassandra import NEWEST_RUN_CQL, RUN_LIVE_CQL, CassandraStore

REPO = Path(__file__).resolve().parents[3]
TABLES = json.loads(DEFAULT_FORECAST_FIXTURE.read_text())
NEWEST = "2026-12-12T08:00:00Z"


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


def test_live_position_is_the_columns_of_live_positions_by_run():
    assert list(LivePosition.model_fields) == _table_columns("live_positions_by_run")


def test_the_fixture_has_the_live_rows_of_both_runs_with_the_table_columns():
    rows = TABLES["live_positions_by_run"]

    assert Counter(r["scored_at"][:16] for r in rows) == {
        "2026-12-11T17:00": 62,
        "2026-12-12T08:00": 53,
    }
    assert all(list(r) == _table_columns("live_positions_by_run") for r in rows)


# ---------------------------------------------------------------- the fixture store


def test_live_is_the_newest_runs_positions_moving_ships_first(client):
    positions = client.get("/live").json()

    assert len(positions) == 53
    assert {p["scored_at"] for p in positions} == {NEWEST}  # UTC, with the Z
    assert Counter(p["status"] for p in positions) == {"heading_in": 2, "in_port": 51}
    order = [(LIVE_STATUSES.index(p["status"]), p["mmsi"]) for p in positions]
    assert order == sorted(order)
    assert [p["mmsi"] for p in positions[:2]] == [219011225, 246058000]
    assert client.get("/live", params={"port": "dkebj"}).json() == positions


def test_every_position_is_from_the_half_hour_before_the_run(client):
    run = datetime.fromisoformat(NEWEST)

    for p in client.get("/live").json():
        assert run - timedelta(minutes=30) < datetime.fromisoformat(p["position_ts"]) <= run


def test_the_forecast_ships_are_on_the_map_where_live_puts_them(client):
    live = {p["mmsi"]: p for p in client.get("/live").json()}

    for ship in client.get("/forecast").json():
        p = live[ship["mmsi"]]
        assert (p["status"], p["lat"], p["lon"], p["position_ts"]) == (
            ship["status"],
            ship["lat"],
            ship["lon"],
            ship["position_ts"],
        )


def test_live_for_an_unknown_port_is_404(client):
    assert client.get("/live", params={"port": "nowhere"}).status_code == 404


def test_no_run_stored_is_an_empty_list_not_an_error(tmp_path):
    empty = {"eta_runs_by_port": [], "eta_ships_by_run": [], "live_positions_by_run": []}
    with _client_on(tmp_path, empty) as client:
        response = client.get("/live")

    assert response.status_code == 200
    assert response.json() == []


def test_a_run_without_live_rows_is_an_empty_list(tmp_path):
    """A run written before #81 has ships but no live positions."""
    before = {k: TABLES[k] for k in ("eta_runs_by_port", "eta_ships_by_run")}
    with _client_on(tmp_path, before) as client:
        assert client.get("/live").json() == []
        assert len(client.get("/forecast").json()) == 2


def test_live_when_the_store_is_down_is_503():
    app = create_app()
    app.state.store = DownStore()
    with TestClient(app) as client:
        response = client.get("/live")

    assert response.status_code == 503
    assert response.json()["store"] == "cassandra"


# ---------------------------------------------------------------- the Cassandra store


def _utc(value: str) -> datetime:
    return datetime.fromisoformat(value).astimezone(UTC)


class _Tables:
    """Answers the two queries of /live from the fixture rows, as CassandraStore._query does."""

    def __init__(self, runs: list[dict], live: list[dict]) -> None:
        self.runs = sorted(runs, key=lambda r: r["scored_at"], reverse=True)
        self.live = live
        self.asked: list[tuple] = []

    async def query(self, cql: str, *params):
        self.asked.append((cql, *params))
        if cql == NEWEST_RUN_CQL:
            return [{"scored_at": _utc(r["scored_at"])} for r in self.runs][:1]
        assert cql == RUN_LIVE_CQL
        port, at = params
        return [
            {k: _utc(v) if k in ("scored_at", "position_ts") else v for k, v in r.items()}
            for r in self.live
            if r["port"] == port and _utc(r["scored_at"]) == at
        ]


def _store(tables: _Tables) -> CassandraStore:
    store = CassandraStore(load_settings())
    store._query = tables.query  # type: ignore[method-assign]
    return store


def test_cassandra_reads_the_newest_run_then_only_its_positions():
    tables = _Tables(TABLES["eta_runs_by_port"], TABLES["live_positions_by_run"])

    positions = asyncio.run(_store(tables).live("dkebj"))

    newest = datetime(2026, 12, 12, 8, tzinfo=UTC)
    assert tables.asked == [(NEWEST_RUN_CQL, "dkebj"), (RUN_LIVE_CQL, "dkebj", newest)]
    assert len(positions) == 53
    assert {p.scored_at for p in positions} == {newest}


def test_cassandra_with_no_run_is_an_empty_list_and_reads_no_positions():
    tables = _Tables([], TABLES["live_positions_by_run"])

    assert asyncio.run(_store(tables).live("dkebj")) == []
    assert tables.asked == [(NEWEST_RUN_CQL, "dkebj")]
