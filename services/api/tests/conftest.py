"""Shared test helpers.

Most tests run the API on the fixture store (the sample file shipped in the package), the same
way `VISITS_SOURCE=fixture` runs it. FakeStore stands in for a store that is down.
"""

from __future__ import annotations

from datetime import datetime

import pytest
from fastapi.testclient import TestClient

from api.errors import StoreUnavailable
from api.main import create_app
from api.models import LivePosition, RunInfo, ShipForecast, StatDocument, VesselProfile, Visit


class DownStore:
    """A store that can't be reached, like Cassandra during an outage."""

    name = "cassandra"

    def try_connect(self) -> None:
        pass

    def close(self) -> None:
        pass

    async def ready(self) -> bool:
        return False

    async def visits(self, port: str, start: datetime | None, end: datetime | None) -> list[Visit]:
        raise StoreUnavailable("cassandra", "fake outage")

    async def stays(self, mmsi: int, start: datetime | None, end: datetime | None) -> list[Visit]:
        raise StoreUnavailable("cassandra", "fake outage")

    async def forecast(self, port: str, scored_at: datetime | None = None) -> list[ShipForecast]:
        raise StoreUnavailable("cassandra", "fake outage")

    async def live(self, port: str, scored_at: datetime | None = None) -> list[LivePosition]:
        raise StoreUnavailable("cassandra", "fake outage")

    async def runs(self, port: str, limit: int) -> list[RunInfo]:
        raise StoreUnavailable("cassandra", "fake outage")

    async def run_at(self, port: str, scored_at: datetime) -> RunInfo | None:
        raise StoreUnavailable("cassandra", "fake outage")

    async def run_ships(self, port: str, scored_ats: list[datetime]) -> list[dict]:
        raise StoreUnavailable("cassandra", "fake outage")

    async def profiles(self, port: str) -> list[VesselProfile]:
        raise StoreUnavailable("cassandra", "fake outage")

    async def stat(self, name: str) -> StatDocument | None:
        raise StoreUnavailable("cassandra", "fake outage")


@pytest.fixture
def client():
    """The API on the fixture store."""
    with TestClient(create_app()) as test_client:
        yield test_client
