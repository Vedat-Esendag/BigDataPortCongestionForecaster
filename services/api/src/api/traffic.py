"""Esbjerg's public schedule. Never substitute fixtures for missing observations."""

from __future__ import annotations

import html
import re
import sqlite3
import urllib.request
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from statistics import mean

URL = "https://portlocals.com/dk/esbjerg/verwacht?hl=en"
AGENT = (
    "EsbjergHarbourPlanner/1.0 (+https://github.com/Vedat-Esendag/BigDataPortCongestionForecaster)"
)


def download() -> str:
    request = urllib.request.Request(URL, headers={"User-Agent": AGENT})
    with urllib.request.urlopen(request, timeout=9) as response:
        return response.read(1000000).decode()


def plain(cell: str) -> str:
    return " ".join(html.unescape(re.sub(r"<[^>]*>", "", cell)).split())


def vessel(cell: str) -> dict:
    name, details = re.split(r"<br\s*/?>", cell, maxsplit=1)
    name = plain(re.sub(r"<span.*?</span>", "", name))
    details = plain(details)
    imo = re.search(r"IMO (\d{7})", details)
    length = re.search(r"(\d+) m\b", details)
    kind = details.split(chr(183))[0].strip()
    if not name or not kind:
        raise ValueError("missing vessel name or class")
    return {
        "name": name,
        "imo": imo[1] if imo else None,
        "kind": kind,
        "length": int(length[1]) if length else None,
    }


def parse(page: str, now: datetime) -> tuple[datetime, list, list]:
    stamp = re.search(r'Updated:\s*<time[^>]*datetime="([^"]+)"', page)
    count = re.search(r"In port now \((\d+)\)", page)
    if not stamp or not count:
        raise ValueError("schedule metadata missing")
    at = datetime.fromisoformat(stamp[1]).astimezone(UTC)
    if not -60 <= (now - at).total_seconds() <= 600:
        raise ValueError("expired schedule")
    agenda = re.search(r'<table class="[^"]*\bais-agenda\b[^"]*"[^>]*>(.*?)</table>', page, re.S)
    if not agenda:
        raise ValueError("schedule table missing")
    events, fleet = [], []
    for kind, body in re.findall(r'<tr class="ais-k-(arr|dep|exp)">(.*?)</tr>', agenda[1], re.S):
        cells = re.findall(r"<td[^>]*>(.*?)</td>", body, re.S)
        if len(cells) != 4:
            raise ValueError("invalid event row")
        moment = re.search(r'datetime="([^"]+)"', cells[0])
        if not moment:
            raise ValueError("missing event time")
        time = datetime.fromisoformat(moment[1]).astimezone(UTC)
        if kind != "exp" and time > at:
            raise ValueError("future observation")
        events.append({**vessel(cells[1]), "event": kind, "time": time.isoformat()})
    reported = int(count[1])
    table = re.search(
        r'<table class="[^"]*\bais-table\b[^"]*"[^>]*>(.*?)</table>', page[count.end() :], re.S
    )
    if not table and reported:
        raise ValueError("in-port table missing")
    vessel_rows = 0
    for row in re.findall(r"<tr[^>]*>(.*?)</tr>", table[1] if table else "", re.S):
        cells = re.findall(r"<td[^>]*>(.*?)</td>", row, re.S)
        if not cells:
            continue
        if len(cells) != 4:
            if reported == 0 and len(cells) == 1:
                continue
            raise ValueError("invalid in-port row")
        vessel_rows += 1
        age = plain(cells[3])
        minutes = re.fullmatch(r"(\d+) min ago", age)
        seen = int(minutes[1]) if minutes else 0 if age == "just now" else None
        if seen is not None and seen <= 30:
            fleet.append(
                {
                    **vessel(cells[0]),
                    "status": plain(cells[1]),
                    "seen": (at - timedelta(minutes=seen)).isoformat(),
                }
            )
    if vessel_rows > reported or (reported and not vessel_rows):
        raise ValueError("in-port rows do not match the reported count")
    return at, events, fleet


def update(db: Path, page: str, now: datetime) -> dict:
    import json

    at, events, fleet = parse(page, now)
    future = [e for e in events if e["event"] == "exp" and datetime.fromisoformat(e["time"]) > now]
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS calls (time TEXT, vessel TEXT, kind TEXT, "
            "payload TEXT, PRIMARY KEY(time,vessel,kind))"
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS estimates (observed TEXT, imo TEXT, eta TEXT, "
            "PRIMARY KEY(observed,imo))"
        )
        for e in events:
            if e["event"] != "exp":
                conn.execute(
                    "INSERT OR REPLACE INTO calls VALUES (?,?,?,?)",
                    (e["time"], e["imo"] or e["name"], e["event"], json.dumps(e)),
                )
            elif e["imo"] and e in future:
                conn.execute(
                    "INSERT OR IGNORE INTO estimates VALUES (?,?,?)",
                    (at.isoformat(), e["imo"], e["time"]),
                )
        since = (at - timedelta(days=7)).isoformat()
        conn.execute("DELETE FROM calls WHERE time < ?", (since,))
        conn.execute("DELETE FROM estimates WHERE observed < ?", (since,))
        calls = [
            json.loads(row[0])
            for row in conn.execute("SELECT payload FROM calls ORDER BY time DESC")
        ]
        errors = []
        for call in calls:
            if call["event"] != "arr" or not call["imo"]:
                continue
            actual = datetime.fromisoformat(call["time"])
            row = conn.execute(
                "SELECT eta FROM estimates WHERE imo=? AND observed BETWEEN ? AND ? "
                "ORDER BY observed DESC LIMIT 1",
                (
                    call["imo"],
                    (actual - timedelta(hours=1)).isoformat(),
                    (actual - timedelta(minutes=30)).isoformat(),
                ),
            ).fetchone()
            if row:
                errors.append((datetime.fromisoformat(row[0]) - actual).total_seconds() / 60)
    return {
        "source": URL,
        "at": at.isoformat(),
        "checked": now.isoformat(),
        "fleet": fleet,
        "calls": calls,
        "expected": future,
        "matches": len(errors),
        "mae": round(mean(abs(e) for e in errors), 1) if errors else None,
        "bias": round(mean(errors), 1) if errors else None,
    }
