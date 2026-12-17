"""Visits and the live forecast from JSON files, read once, at startup.

    visits_sample.json     a list of rows with the columns of the visits table
    forecast_sample.json   {"eta_runs_by_port": [...], "eta_ships_by_run": [...],
                           "live_positions_by_run": [...]}: rows of the three tables. The sample is
                           two runs of spark/jobs/score_eta.py on a laptop (11 Dec 17:00 and 12 Dec
                           08:00 UTC, on a copy of the live feed), read back from Cassandra.
    dashboard_sample.json  {"vessel_profiles": [...], "dashboard_stats": [{"name", "updated_at",
                           "data"}]}: rows of the two dashboard tables (M2), cut from real ones.

A row that doesn't fit its model is skipped and counted (api_invalid_documents_total), like a
broken row from Cassandra.
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any

from api.errors import parse_documents
from api.models import LivePosition, RunInfo, ShipForecast, StatDocument, VesselProfile, Visit
from api.settings import DEFAULT_DASHBOARD_FIXTURE, DEFAULT_FORECAST_FIXTURE
from api.stores import in_range, live_positions, ship_forecasts


class FixtureStore:
    name = "fixture"

    def __init__(
        self,
        path: Path,
        forecast_path: Path = DEFAULT_FORECAST_FIXTURE,
        dashboard_path: Path = DEFAULT_DASHBOARD_FIXTURE,
    ) -> None:
        rows = json.loads(path.read_text())
        self._visits = sorted(
            parse_documents(Visit, rows, store="fixture"), key=lambda v: v.arrival
        )
        tables = json.loads(forecast_path.read_text())
        self._runs = tables["eta_runs_by_port"]
        self._ships = tables["eta_ships_by_run"]
        self._live = tables.get("live_positions_by_run", [])
        dashboard = json.loads(dashboard_path.read_text()) if dashboard_path.exists() else {}
        self._profiles = dashboard.get("vessel_profiles", [])
        self._stats = {d["name"]: d for d in dashboard.get("dashboard_stats", [])}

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

    async def forecast(self, port: str, scored_at: datetime | None = None) -> list[ShipForecast]:
        run = self._run(port, scored_at)
        if run is None:
            return []
        return ship_forecasts(run, self._of_run(self._ships, run), store="fixture")

    async def live(self, port: str, scored_at: datetime | None = None) -> list[LivePosition]:
        run = self._run(port, scored_at)
        if run is None:
            return []
        return live_positions(self._of_run(self._live, run), store="fixture")

    async def runs(self, port: str, limit: int) -> list[RunInfo]:
        mine = sorted(
            (r for r in self._runs if r["port"] == port),
            key=lambda r: _moment(r["scored_at"]),
            reverse=True,
        )
        return parse_documents(RunInfo, mine[:limit], store="fixture")

    async def run_at(self, port: str, scored_at: datetime) -> RunInfo | None:
        run = self._run(port, scored_at)
        return parse_documents(RunInfo, [run], store="fixture")[0] if run else None

    async def run_ships(self, port: str, scored_ats: list[datetime]) -> list[dict[str, Any]]:
        wanted = set(scored_ats)
        return [
            {**r, "scored_at": _moment(r["scored_at"]), "eta": _maybe(r.get("eta")),
             "position_ts": _moment(r["position_ts"]), "crew_eta": _maybe(r.get("crew_eta"))}
            for r in self._ships
            if r["port"] == port and _moment(r["scored_at"]) in wanted
        ]  # fmt: skip

    async def profiles(self, port: str) -> list[VesselProfile]:
        mine = [p for p in self._profiles if p["port"] == port]
        return parse_documents(VesselProfile, mine, store="fixture")

    async def stat(self, name: str) -> StatDocument | None:
        doc = self._stats.get(name)
        return StatDocument.model_validate(doc) if doc else None

    def _run(self, port: str, scored_at: datetime | None) -> dict | None:
        runs = [r for r in self._runs if r["port"] == port]
        if scored_at is not None:
            return next((r for r in runs if _moment(r["scored_at"]) == scored_at), None)
        return max(runs, key=lambda r: _moment(r["scored_at"])) if runs else None

    @staticmethod
    def _of_run(rows: list[dict], run: dict) -> list[dict]:
        at = _moment(run["scored_at"])
        return [r for r in rows if r["port"] == run["port"] and _moment(r["scored_at"]) == at]


def _moment(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _maybe(value: str | None) -> datetime | None:
    return _moment(value) if value else None
