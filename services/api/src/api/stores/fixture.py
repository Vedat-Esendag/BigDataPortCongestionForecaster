"""Visits and the live forecast from JSON files, read once, at startup.

    visits_sample.json     a list of rows with the columns of the visits table
    forecast_sample.json   {"eta_runs_by_port": [...], "eta_ships_by_run": [...],
                           "live_positions_by_run": [...]}: rows of the three tables. The sample is
                           two runs of spark/jobs/score_eta.py on a laptop (11 Dec 17:00 and 12 Dec
                           08:00 UTC, on a copy of the live feed), read back from Cassandra.

A row that doesn't fit its model is skipped and counted (api_invalid_documents_total), like a
broken row from Cassandra.
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

from api.errors import parse_documents
from api.models import LivePosition, ShipForecast, Visit
from api.settings import DEFAULT_FORECAST_FIXTURE
from api.stores import in_range, live_positions, ship_forecasts


class FixtureStore:
    name = "fixture"

    def __init__(self, path: Path, forecast_path: Path = DEFAULT_FORECAST_FIXTURE) -> None:
        rows = json.loads(path.read_text())
        self._visits = sorted(
            parse_documents(Visit, rows, store="fixture"), key=lambda v: v.arrival
        )
        tables = json.loads(forecast_path.read_text())
        self._runs = tables["eta_runs_by_port"]
        self._ships = tables["eta_ships_by_run"]
        self._live = tables.get("live_positions_by_run", [])

    def try_connect(self) -> None:
        pass

    def close(self) -> None:
        pass

    async def ready(self) -> bool:
        return True

    async def visits(self, port: str, start: datetime | None, end: datetime | None) -> list[Visit]:
        return [v for v in self._visits if v.port == port and in_range(v.arrival, start, end)]

    async def stays(self, mmsi: int, start: datetime | None, end: datetime | None) -> list[Visit]:
        mine = [v for v in self._visits if v.mmsi == mmsi and in_range(v.arrival, start, end)]
        return sorted(mine, key=lambda v: v.arrival, reverse=True)

    async def run_before(self, port: str, end: datetime) -> dict | None:
        eligible = [r for r in self._runs if r["port"] == port and _moment(r["scored_at"]) <= end]
        if not eligible:
            return None
        run = dict(max(eligible, key=lambda r: _moment(r["scored_at"])))
        for key in ("scored_at", "data_until"):
            if run.get(key):
                run[key] = _moment(run[key])
        return run

    async def predictions(self, port: str, run: dict) -> list[ShipForecast]:
        return ship_forecasts(run, self._of_run(self._ships, run), store=self.name)

    async def positions(self, port: str, run: dict) -> list[LivePosition]:
        return live_positions(self._of_run(self._live, run), store=self.name)

    async def forecast(self, port: str) -> list[ShipForecast]:
        newest = self._newest_run(port)
        if newest is None:
            return []
        return await self.predictions(port, newest)

    async def live(self, port: str) -> list[LivePosition]:
        newest = self._newest_run(port)
        if newest is None:
            return []
        return await self.positions(port, newest)

    def _newest_run(self, port: str) -> dict | None:
        runs = [r for r in self._runs if r["port"] == port]
        return max(runs, key=lambda r: _moment(r["scored_at"])) if runs else None

    @staticmethod
    def _of_run(rows: list[dict], run: dict) -> list[dict]:
        at = _moment(run["scored_at"])
        return [r for r in rows if r["port"] == run["port"] and _moment(r["scored_at"]) == at]


def _moment(value: str | datetime) -> datetime:
    return value if isinstance(value, datetime) else datetime.fromisoformat(value)
