"""Visits from a JSON file: a list of rows with the columns of the visits table.

The file is read once, at startup. A row that doesn't fit the Visit model is skipped and counted
(api_invalid_documents_total), like a broken row from Cassandra.
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

from api.errors import parse_documents
from api.models import Visit
from api.stores import in_range


class FixtureStore:
    name = "fixture"

    def __init__(self, path: Path) -> None:
        rows = json.loads(path.read_text())
        self._visits = sorted(
            parse_documents(Visit, rows, store="fixture"), key=lambda v: v.arrival
        )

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
