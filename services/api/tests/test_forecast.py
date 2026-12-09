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


def test_forecast_carries_the_48_hour_weather_outlook_with_its_limits(client):
    body = client.get("/forecast").json()

    weather = body["weather"]
    assert len(weather) == 48
    hours = [w["hour"] for w in weather]
    assert hours == sorted(hours)
    assert body["weather_limits"] == {"gust_kn": 39.0, "wave_m": 1.5}
    assert body["weather_issued_at"] is not None
    over = [w for w in weather if w["gust_over"]]
    assert over and all(w["wind_gust_kn"] >= 39 for w in over)


def test_a_forecast_without_weather_rows_has_an_empty_outlook():
    from api.models import port_forecast

    horizon = {
        "forecast_ts": "2026-12-09T10:00:00Z",
        "horizon_h": 6,
        "arrivals": 1.0,
        "large_arrivals": 0.5,
        "in_port": None,
        "large_in_port": None,
        "in_port_now": 3,
        "large_in_port_now": 1,
        "ships_in_view": 0,
    }
    forecast = port_forecast("dkebj", [horizon], [])

    assert forecast.weather == [] and forecast.weather_limits is None
