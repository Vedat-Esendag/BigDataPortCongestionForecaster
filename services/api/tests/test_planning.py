from __future__ import annotations

import ast
import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from api.pipeline import pipeline_status
from api.ports import in_polygon, zone_checks
from api.routes.planning import Survival, accuracy, projection, stay_samples

AT = datetime(2026, 12, 12, 8, tzinfo=UTC)


def test_replay_is_never_live(client):
    response = client.get("/planning?port=dkebj").json()
    assert response["state"] == "replay"
    assert response["source"] == "fixture"
    snapshot = response["projection"]
    assert snapshot["in_port"] == 51
    assert snapshot["outside_berth"] == 5
    assert [h["hours"] for h in snapshot["horizons"]] == [1, 3, 6, 12]
    assert snapshot["horizons"][0]["arrivals"] == 2
    assert client.get("/planning?port=unknown").status_code == 404
    assert client.get("/planning/accuracy").json()["mae"] is None


def test_stale_live_and_incomplete_data_suppress_projections(client, monkeypatch):
    store = client.app.state.store
    monkeypatch.setattr(store, "name", "cassandra")
    monkeypatch.setitem(store._runs[0], "data_until", None)
    assert client.get("/planning").json()["state"] == "stale"
    monkeypatch.setattr(store, "name", "fixture")
    monkeypatch.setitem(store._runs[0], "data_until", AT.isoformat())
    monkeypatch.setitem(store._runs[0], "ships", 99)
    assert client.get("/planning").json()["state"] == "incomplete"


def test_projection_deduplicates_and_expires(client):
    store = client.app.state.store
    ship = asyncio.run(store.forecast("dkebj"))[0]
    inside = next(p for p in asyncio.run(store.live("dkebj")) if p.status == "in_port")
    expired = inside.model_copy(update={"mmsi": 1, "position_ts": AT - timedelta(minutes=31)})
    stays = [(inside.ship_type, 120.0, True)]
    stats = projection([inside, inside, expired], [ship, ship], AT, stays)
    assert stats["in_port"] == 1
    assert stats["horizons"][0]["arrivals"] == 1
    assert stats["horizons"][0]["expected"] == 1.5
    assert stats["horizons"][1]["expected"] == 0
    assert projection([inside], [], AT, [])["horizons"][0]["expected"] is None


def test_accuracy_matches_vessel_and_prearrival_run_only(client):
    store = client.app.state.store
    ship = asyncio.run(store.forecast("dkebj"))[0]
    visit = next(v for v in store._visits if v.quality == "complete")
    actual = visit.model_copy(update={"mmsi": ship.mmsi, "arrival": AT + timedelta(minutes=40)})
    too_early = actual.model_copy(update={"arrival": AT + timedelta(minutes=5)})
    other = actual.model_copy(update={"mmsi": 123})
    stats = asyncio.run(accuracy(store, "dkebj", [actual, too_early, other]))
    delta = (ship.eta - actual.arrival).total_seconds() / 60
    assert stats["matched"] == 1
    assert stats["evaluated"] == stats["considered"] == 3
    assert stats["mae"] == round(abs(delta), 1)
    assert stats["bias"] == round(delta, 1)


def test_zone_reference_and_invalid_polygons(client):
    port = client.app.state.ports[0]
    assert len(port.sea_limit) == 8
    assert port.sea_limit[0] != port.sea_limit[-1]
    assert port.zone_issues[0].startswith("2 of 8")
    assert in_polygon(8.43, 55.47, port.berth_area)
    assert not in_polygon(8.47, 55.47, port.berth_area)
    for ring in (port.berth_area[:-1], [[0, 0]] * 4):
        with pytest.raises(ValueError):
            zone_checks(port.model_copy(update={"berth_area": ring}))


def test_pipeline_health_expires(monkeypatch, tmp_path):
    path = tmp_path / "report"
    monkeypatch.setenv("PIPELINE_HEALTH_REPORT", str(path))
    assert pipeline_status(AT)["state"] == "unavailable"
    path.write_text(
        "Round 1 at 2026-12-12 07:59:00Z, round 2 at 2026-12-12 08:00:00Z (60 s apart).\n"
        "producer: messages | 1 | 2 | OK | ok\n"
        "recorder: ais_position newest batch | 1 | 1 | FAIL | stopped\n"
        "1 OK, 0 WARN, 1 FAIL.\n"
    )
    status = pipeline_status(AT)
    assert status["stages"]["producer"] == "OK"
    assert status["stages"]["recorder"] == "FAIL"
    assert pipeline_status(AT + timedelta(minutes=16))["state"] == "stale"


def test_scoring_overlay_tracks_spark(client):
    source = Path(__file__).resolve().parents[3] / "spark/common/esbjerg_r1.py"
    tree = ast.parse(source.read_text(encoding="utf-8"))
    box = next(
        ast.literal_eval(node.value)
        for node in tree.body
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", None) == "PORT_ZONE"
    )
    low, left, high, right = box
    assert client.app.state.ports[0].scoring_zone == [
        [left, low],
        [right, low],
        [right, high],
        [left, high],
        [left, low],
    ]


def test_fresh_live_run_and_missing_feed(client, monkeypatch):
    from api.routes import planning

    class Clock:
        @staticmethod
        def now(tz):
            return AT

    monkeypatch.setattr(planning, "datetime", Clock)
    monkeypatch.delenv("PIPELINE_HEALTH_REPORT", raising=False)
    store = client.app.state.store
    monkeypatch.setattr(store, "name", "cassandra")
    response = client.get("/planning").json()
    assert response["state"] == "live"
    assert response["pipeline"]["state"] == "unmonitored"
    assert response["projection"]["in_port"] == 51
    monkeypatch.setattr(store, "_runs", [])
    assert client.get("/planning").json()["state"] == "missing"


@pytest.mark.parametrize(
    "reason", ["expired_position", "expired_forecast", "overdue_eta", "current"]
)
def test_crew_eta_only_suppressed_by_usable_observations(client, reason):
    store = client.app.state.store
    ship = asyncio.run(store.forecast("dkebj"))[0]
    inside = next(p for p in asyncio.run(store.live("dkebj")) if p.status == "in_port")
    positions, forecasts = [inside], [ship]
    if reason == "expired_position":
        positions.append(
            inside.model_copy(
                update={
                    "mmsi": ship.mmsi,
                    "name": ship.name,
                    "position_ts": AT - timedelta(minutes=31),
                }
            )
        )
        forecasts = []
    elif reason == "expired_forecast":
        forecasts = [ship.model_copy(update={"position_ts": AT - timedelta(minutes=31)})]
    elif reason == "overdue_eta":
        forecasts = [ship.model_copy(update={"eta": AT})]
    stats = projection(
        positions,
        forecasts,
        AT,
        [(inside.ship_type, 120.0, True)],
        [
            (ship.name.lower(), AT + timedelta(minutes=45)),
        ],
    )
    assert stats["horizons"][0]["arrivals"] == 1
    assert stats["crew"] == (0 if reason == "current" else 1)


def test_open_stays_count_as_at_least_that_long():
    # three stays of 1, 2 and 10 h, and one still open after 10 h
    ended = Survival([(60, True), (120, True), (600, True)])
    with_open = Survival([(60, True), (120, True), (600, True), (600, False)])
    assert ended(90) == pytest.approx(2 / 3)
    assert with_open(90) == pytest.approx(3 / 4)
    assert with_open(600) == pytest.approx(1 / 4)  # the open stay is still at risk at 600
    # complete stays only: the area rule is sum(max(d - h, 0)) / sum(d)
    assert ended.staying(60) == pytest.approx((0 + 60 + 540) / (60 + 120 + 600))
    assert with_open.staying(180) > ended.staying(180)


def test_stay_samples_keep_open_stays_and_drop_unknown_arrivals(client):
    visit = next(v for v in client.app.state.store._visits if v.quality == "complete")
    start = AT - timedelta(days=2)

    def stay(hours, **update):
        return visit.model_copy(
            update={"arrival": start, "departure": start + timedelta(hours=hours), **update}
        )

    visits = [
        stay(3),
        stay(1, departure=None, quality="incomplete", quality_reason="no exit before window end"),
        stay(5, quality="incomplete", quality_reason="already inside at window start"),
        stay(2, quality="ambiguous", quality_reason="stay under 10 min"),
    ]
    samples = stay_samples(visits, AT)
    # the data's last event is the 5 h departure: the open stay is censored there
    assert samples == [(visit.ship_type, 180.0, True), (visit.ship_type, 300.0, False)]


def test_ship_types_without_stays_are_assumed_to_stay(client):
    store = client.app.state.store
    inside = next(p for p in asyncio.run(store.live("dkebj")) if p.status == "in_port")
    leisure = inside.model_copy(update={"mmsi": 7, "ship_type": "Pleasure"})
    stays = [("Cargo", 30.0, True)] * 25
    stats = projection([inside.model_copy(update={"ship_type": "Cargo"}), leisure], [], AT, stays)
    assert stats["unmodelled"] == 1
    assert stats["horizons"][0]["expected"] == 1.0  # the cargo ship has left, the leisure boat not
