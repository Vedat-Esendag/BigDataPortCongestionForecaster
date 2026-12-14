from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from api.observations import summarise
from api.traffic import parse, update

AT = datetime(2026, 12, 14, 11, tzinfo=UTC)


def page(at, event="exp", age=3):
    time = AT + timedelta(minutes=45 if event == "exp" else 40)
    vessel = "North<br><small>Cargo ship &#183; 118 m &#183; IMO 1234567</small>"
    return f"""
    Updated: <time datetime="{at.isoformat()}"></time>
    <table class="table ais-table ais-agenda"><tbody>
    <tr class="ais-k-{event}"><td><time datetime="{time.isoformat()}"></time></td>
    <td>{vessel}</td><td>Event</td><td>Esbjerg</td></tr>
    </tbody></table>
    <h2>In port now (1)</h2><table class="table ais-table"><tbody><tr><td>{vessel}</td>
    <td>Moored</td><td>Esbjerg</td><td>{age} min ago</td></tr></tbody></table>
    """


def test_reject_stale_pages_and_missing_tables():
    with pytest.raises(ValueError):
        parse(page(AT), AT + timedelta(minutes=11))
    with pytest.raises(ValueError):
        parse(page(AT).replace("ais-agenda", "other"), AT)
    with pytest.raises(ValueError):
        parse("maintenance", AT)
    with pytest.raises(ValueError):
        parse(page(AT).split("<h2>")[0] + "<h2>In port now (1)</h2>", AT)


@pytest.mark.parametrize("with_reported_vessel", [False, True])
def test_current_empty_schedule_is_available(tmp_path, with_reported_vessel):
    quiet = page(AT, age=35)
    first, rest = quiet.split('<tr class="ais-k-exp">')
    _, after = rest.split("</tr>", 1)
    quiet = first + after
    if not with_reported_vessel:
        quiet = quiet.split("<h2>")[0] + "<h2>In port now (0)</h2>"
    report = update(tmp_path / "events.db", quiet, AT)
    assert report["at"] == AT.isoformat()
    assert report["fleet"] == report["calls"] == report["expected"] == []


def test_remember_crew_eta_and_count_call_once(tmp_path):
    db = tmp_path / "events.db"
    report = update(db, page(AT), AT)
    assert report["expected"][0]["imo"] == "1234567"
    assert report["matches"] == 0
    now = AT + timedelta(minutes=41)
    for _ in range(2):
        report = update(db, page(now, "arr"), now)
        assert len(report["calls"]) == 1
        assert report["matches"] == 1
        assert report["mae"] == report["bias"] == 5


def test_in_port_streak_and_accuracy_reset_after_missing_position(client):
    store = client.app.state.store
    ship = asyncio.run(store.forecast("dkebj"))[0]
    p = next(p for p in asyncio.run(store.live("dkebj")) if p.mmsi == ship.mmsi)
    start = ship.scored_at
    entry = start + timedelta(minutes=40)

    def at(minutes, status):
        return p.model_copy(
            update={"position_ts": start + timedelta(minutes=minutes), "status": status}
        )

    records = [
        (start, [at(0, "heading_in")], [ship]),
        (start + timedelta(minutes=20), [at(20, "heading_in")], []),
        (entry, [at(40, "in_port")], []),
        (entry + timedelta(minutes=15), [at(55, "in_port")], []),
    ]
    stats = summarise(records)
    assert stats["since"][p.mmsi] == entry
    assert stats["matched"] == stats["arrivals"] == 1
    assert stats["mae"] == round(abs((ship.eta - entry).total_seconds()) / 60, 1)
    records[2] = (entry, [], [])
    assert summarise(records)["since"][p.mmsi] == start + timedelta(minutes=55)
    assert summarise(records)["arrivals"] == 0
