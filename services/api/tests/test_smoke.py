"""Health, readiness, ports, metrics, and what happens when the store is down."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

import pytest
from conftest import DownStore
from fastapi.testclient import TestClient

from api.main import create_app
from api.settings import load_settings
from api.stores import create_store
from api.stores.cassandra import CassandraStore, _month_overlaps


def test_health(client):
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_ports_come_from_the_config_file(client):
    ports = client.get("/ports").json()

    assert [p["id"] for p in ports] == ["dkebj"]
    assert ports[0]["center"] == {"lat": 55.47, "lon": 8.43}


def test_ready_on_the_fixture_store(client):
    response = client.get("/ready")

    assert (response.status_code, response.json()) == (200, {"store": "fixture", "ready": True})


def test_a_store_that_is_down_gives_503_not_500():
    app = create_app()
    app.state.store = DownStore()
    with TestClient(app) as client:
        visits = client.get("/visits")
        ready = client.get("/ready")
        ports = client.get("/ports")

    assert visits.status_code == 503
    assert visits.json()["store"] == "cassandra"
    assert (ready.status_code, ready.json()) == (503, {"store": "cassandra", "ready": False})
    assert ports.status_code == 200  # /ports needs no store


def test_metrics_are_exposed(client):
    assert "api_invalid_documents_total" in client.get("/metrics").text


def test_visits_source_picks_the_store(monkeypatch):
    monkeypatch.setenv("VISITS_SOURCE", "cassandra")
    # Created without connecting: the API starts while Cassandra is still down.
    assert isinstance(create_store(load_settings()), CassandraStore)

    monkeypatch.setenv("VISITS_SOURCE", "missing")
    with pytest.raises(ValueError, match="VISITS_SOURCE"):
        load_settings()


def utc(*parts: int) -> datetime:
    return datetime(*parts, tzinfo=UTC)


@pytest.mark.parametrize(
    ("month", "start", "end", "expected"),
    [
        ("2026-10", None, None, True),
        ("2026-10", utc(2026, 10, 15), None, True),
        ("2026-09", utc(2026, 10, 1), None, False),
        ("2026-10", None, utc(2026, 10, 1), False),  # the end is exclusive
        ("2026-09", None, utc(2026, 10, 1), True),
        ("2026-11", utc(2026, 10, 1), utc(2026, 11, 1, 0, 1), True),
    ],
)
def test_which_months_a_range_reads(month, start, end, expected):
    assert _month_overlaps(month, start, end) is expected


def test_cassandra_store_reads_one_partition_per_month_in_the_range(monkeypatch):
    monkeypatch.setenv("VISITS_SOURCE", "cassandra")
    store = CassandraStore(load_settings())
    calls = []

    def fake_run(cql: str, params: tuple) -> list[dict]:
        calls.append(params[:2])
        if "DISTINCT" in cql:
            return [{"port": "dkebj", "month": m} for m in ("2026-09", "2026-10", "2026-11")]
        return [visit_row(params[1])]

    monkeypatch.setattr(store, "_run", fake_run)
    visits = asyncio.run(store.visits("dkebj", utc(2026, 10, 20), utc(2026, 11, 5)))

    # The DISTINCT read first, then October and November; September is outside the range.
    assert calls[1:] == [("dkebj", "2026-10"), ("dkebj", "2026-11")]
    assert [v.month for v in visits] == ["2026-10", "2026-11"]


def visit_row(month: str) -> dict:
    """A row as the driver returns it: timestamps naive, but UTC. _run marks them before this."""
    return {
        "port": "dkebj",
        "month": month,
        "arrival": utc(2026, int(month[-2:]), 1, 6),
        "mmsi": 219000123,
        "visit_id": f"219000123-{month}-01T06:00:00Z",
        "name": "NORDIC STAR",
        "ship_type": "Cargo",
        "length": 120.5,
        "large": True,
        "departure": None,
        "stay_min": None,
        "quality": "incomplete",
        "quality_reason": "no exit seen before window end",
        "messages": 10,
        "max_gap_min": 4.0,
        "block": 0,
    }
