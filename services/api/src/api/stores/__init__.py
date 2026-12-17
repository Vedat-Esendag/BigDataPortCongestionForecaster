"""Where the visits and the live forecast come from. VISITS_SOURCE picks one of two stores with
the same interface:

    fixture    the sample files in api/fixtures/, shipped in the image. For development, tests and
               the dashboard before Cassandra is loaded.
    cassandra  the visits tables, loaded from /lake/curated by the Spark job of #21, and the
               forecast and live position tables, written by spark/jobs/score_eta.py (#78, #81).

A time range is [start, end) on the arrival time. None on either side means "no limit".
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Protocol

from api.errors import parse_documents
from api.models import (
    FORECAST_STATUSES,
    LIVE_STATUSES,
    LivePosition,
    RunInfo,
    ShipForecast,
    StatDocument,
    VesselProfile,
    Visit,
)
from api.settings import Settings

# The run's columns that each ship of /forecast carries (eta_runs_by_port).
RUN_FIELDS = ("scored_at", "data_until", "model_version", "model_git_sha")


class VisitStore(Protocol):
    name: str

    def try_connect(self) -> None:
        """Get ready in the background at startup. Must not raise."""

    def close(self) -> None: ...

    async def ready(self) -> bool:
        """True if the store can answer queries now."""
        ...

    async def visits(self, port: str, start: datetime | None, end: datetime | None) -> list[Visit]:
        """Visits to `port` with an arrival in the range, oldest first."""
        ...

    async def stays(self, mmsi: int, start: datetime | None, end: datetime | None) -> list[Visit]:
        """One vessel's visits, any port, with an arrival in the range, newest first."""
        ...

    async def forecast(self, port: str, scored_at: datetime | None = None) -> list[ShipForecast]:
        """The ships of `port`'s newest scoring run (#78), or of the run at `scored_at`, coming
        in first. Empty if there is no such run."""
        ...

    async def live(self, port: str, scored_at: datetime | None = None) -> list[LivePosition]:
        """The live positions of `port`'s newest scoring run (#81), or of the run at
        `scored_at`. Empty if there is no such run."""
        ...

    async def runs(self, port: str, limit: int) -> list[RunInfo]:
        """`port`'s newest `limit` scoring runs, newest first (eta_runs_by_port)."""
        ...

    async def run_at(self, port: str, scored_at: datetime) -> RunInfo | None:
        """The run of `port` at `scored_at`, or None."""
        ...

    async def run_ships(self, port: str, scored_ats: list[datetime]) -> list[dict[str, Any]]:
        """The rows of eta_ships_by_run of these runs (one partition read per run)."""
        ...

    async def profiles(self, port: str) -> list[VesselProfile]:
        """Every vessel profile of `port` (vessel_profiles, one partition)."""
        ...

    async def stat(self, name: str) -> StatDocument | None:
        """One document of dashboard_stats, or None if the job has not written it yet."""
        ...


def create_store(settings: Settings) -> VisitStore:
    if settings.visits_source == "fixture":
        from api.stores.fixture import FixtureStore

        return FixtureStore(
            settings.visits_fixture, settings.forecast_fixture, settings.dashboard_fixture
        )
    from api.stores.cassandra import CassandraStore

    return CassandraStore(settings)


def in_range(moment: datetime, start: datetime | None, end: datetime | None) -> bool:
    return (start is None or moment >= start) and (end is None or moment < end)


def ship_forecasts(
    run: dict[str, Any], ships: list[dict[str, Any]], store: str
) -> list[ShipForecast]:
    """The ships of one run, each with the run's time and model: heading in first, then waiting
    off port, then leaving, nearest first within each."""
    rows = [{**ship, **{field: run.get(field) for field in RUN_FIELDS}} for ship in ships]
    parsed = parse_documents(ShipForecast, rows, store=store)
    return sorted(parsed, key=lambda s: (FORECAST_STATUSES.index(s.status), s.distance_nm))


def live_positions(rows: list[dict[str, Any]], store: str) -> list[LivePosition]:
    """The live positions of one run: the ships moving first, those in the harbour last, by MMSI
    within each."""
    parsed = parse_documents(LivePosition, rows, store=store)
    return sorted(parsed, key=lambda p: (LIVE_STATUSES.index(p.status), p.mmsi))
