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
from api.models import LivePosition, ShipForecast, Visit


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

    async def forecast(self, port: str) -> list[ShipForecast]:
        raise StoreUnavailable("cassandra", "fake outage")

    async def live(self, port: str) -> list[LivePosition]:
        raise StoreUnavailable("cassandra", "fake outage")


@pytest.fixture
def client():
    """The API on the fixture store."""
    with TestClient(create_app()) as test_client:
        yield test_client
