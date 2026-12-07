"""Response models. They are the contract with the dashboard (services/dashboard/src/types.ts).

`Visit` has the columns of the visits table, in the same order: `VISITS_SCHEMA` in
spark/common/visits.py, described in docs/spark-milestones.md (V1). Both stores (the fixture
file and Cassandra) give rows with these columns, so the same model reads both.
"""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel

Quality = Literal["complete", "incomplete", "ambiguous"]
QUALITIES: tuple[Quality, ...] = ("complete", "incomplete", "ambiguous")


class PortInfo(BaseModel):
    id: str
    name: str
    country: str
    center: dict[str, float]
    bbox: dict[str, float]
    approach_zone: list[list[float]]
    anchorage: list[list[float]]
    berth_area: list[list[float]]


class Visit(BaseModel):
    """One stay of one ship in the harbour: one row of the visits table (#20)."""

    port: str
    visit_id: str
    mmsi: int
    name: str | None
    ship_type: str
    length: float | None
    large: bool
    arrival: datetime
    # Empty when the ship was never seen leaving the harbour.
    departure: datetime | None
    stay_min: float | None
    quality: Quality
    quality_reason: str | None
    messages: int
    max_gap_min: float
    block: int
    month: str


class QualityCounts(BaseModel):
    complete: int = 0
    incomplete: int = 0
    ambiguous: int = 0


class MovementBucket(BaseModel):
    """Arrivals and departures in one day or one hour, counted per quality value."""

    # "2026-10-01" for a day, "2026-10-01T06:00:00Z" for an hour, both in UTC.
    bucket: str
    arrivals: QualityCounts
    departures: QualityCounts
