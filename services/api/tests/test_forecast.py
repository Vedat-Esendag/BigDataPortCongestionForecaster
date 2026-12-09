"""The live forecast endpoint against the sample (api/fixtures/forecast_sample.json)."""

from __future__ import annotations

from conftest import DownStore
from fastapi.testclient import TestClient

from api.main import create_app


def test_forecast_gives_three_horizons_and_the_ships_likeliest_first(client):
    body = client.get("/forecast").json()

    assert body["port"] == "dkebj"
    assert [h["horizon_h"] for h in body["horizons"]] == [6, 12, 24]
    assert body["in_port_now"] == 22
    p24 = [s["p_arrive_24h"] for s in body["ships"]]
    assert p24 == sorted(p24, reverse=True)
    assert body["ships"][0]["eta"].endswith("Z") or "+00:00" in body["ships"][0]["eta"]


def test_forecast_for_a_port_without_one_is_404(client):
    ports = client.get("/ports").json()
    others = [p["id"] for p in ports if p["id"] != "dkebj"]
    if others:
        assert client.get("/forecast", params={"port": others[0]}).status_code == 404


def test_forecast_when_the_store_is_down_is_503():
    app = create_app()
    app.state.store = DownStore()
    with TestClient(app) as client:
        response = client.get("/forecast")
    assert response.status_code == 503
