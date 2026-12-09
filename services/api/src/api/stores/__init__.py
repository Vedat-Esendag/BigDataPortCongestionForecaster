"""Where the visits come from. VISITS_SOURCE picks one of two stores with the same interface:

    fixture    the sample file in api/fixtures/, shipped in the image. For development, tests and
               the dashboard before Cassandra is loaded.
    cassandra  the visits tables, loaded from /lake/curated by the Spark job of #21.

A time range is [start, end) on the arrival time. None on either side means "no limit".
"""

from __future__ import annotations

from datetime import datetime
from typing import Protocol

from api.models import PortForecast, Visit
from api.settings import Settings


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

    async def forecast(self, port: str) -> PortForecast | None:
        """The newest live forecast for `port` (spark/jobs/score_live.py), None if none yet."""
        ...


def create_store(settings: Settings) -> VisitStore:
    if settings.visits_source == "fixture":
        from api.stores.fixture import FixtureStore

        return FixtureStore(settings.visits_fixture, settings.forecast_fixture)
    from api.stores.cassandra import CassandraStore

    return CassandraStore(settings)


def in_range(moment: datetime, start: datetime | None, end: datetime | None) -> bool:
    return (start is None or moment >= start) and (end is None or moment < end)
