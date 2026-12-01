"""The analysis results: visits, movements per day or hour, and one vessel's stays.

Every time is UTC. `from` and `to` select on the arrival time, [from, to); either can be left
out. A time without a zone is read as UTC.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal

from fastapi import APIRouter, HTTPException, Query, Request

from api.models import MovementBucket, Quality, QualityCounts, Visit
from api.ports import require_port
from api.stores import in_range

router = APIRouter(tags=["visits"])

# A departure inside the range can belong to a ship that arrived before it. Visits arriving up
# to this long before `from` are read too, so their departures are counted. A stay is one visit
# however long it lasts (the visits job reads every day, #48), and the data covers August to
# November, so 120 days reaches back to the first month.
DEPARTURE_LOOKBACK = timedelta(days=120)

From = Annotated[datetime | None, Query(alias="from", description="Start, inclusive (UTC)")]
To = Annotated[datetime | None, Query(alias="to", description="End, exclusive (UTC)")]
Port = Annotated[
    str | None, Query(description="Port id from config/ports.yaml. Default: the first")
]
Large = Annotated[
    bool | None, Query(description="true: only large ships (merchant calls), false: only small")
]


def _range(start: datetime | None, end: datetime | None) -> tuple[datetime | None, datetime | None]:
    start, end = _as_utc(start), _as_utc(end)
    if start is not None and end is not None and start >= end:
        raise HTTPException(status_code=422, detail="`from` must be before `to`")
    return start, end


def _as_utc(moment: datetime | None) -> datetime | None:
    if moment is None:
        return None
    return moment.replace(tzinfo=UTC) if moment.tzinfo is None else moment.astimezone(UTC)


def _port_id(request: Request, port: str | None) -> str:
    ports = request.app.state.ports
    return require_port(ports, port).id if port else ports[0].id


@router.get("/visits", response_model=list[Visit])
async def list_visits(
    request: Request,
    start: From = None,
    end: To = None,
    port: Port = None,
    quality: Quality | None = None,
    ship_type: str | None = None,
    large: Large = None,
) -> list[Visit]:
    """Visits with an arrival in the range, oldest first, each with its quality."""
    start, end = _range(start, end)
    visits = await request.app.state.store.visits(_port_id(request, port), start, end)
    return [
        v
        for v in visits
        if (quality is None or v.quality == quality)
        and (ship_type is None or v.ship_type == ship_type)
        and (large is None or v.large == large)
    ]


@router.get("/movements", response_model=list[MovementBucket])
async def movements(
    request: Request,
    start: From = None,
    end: To = None,
    port: Port = None,
    bucket: Literal["day", "hour"] = "day",
    large: Large = None,
) -> list[MovementBucket]:
    """Arrivals and departures per day or hour in the range, counted per quality value.

    An arrival counts in the bucket of its arrival time and a departure in the bucket of its
    departure time, each only if that time is in the range. Buckets with nothing are left out.
    """
    start, end = _range(start, end)
    read_from = start - DEPARTURE_LOOKBACK if start is not None else None
    visits = await request.app.state.store.visits(_port_id(request, port), read_from, end)

    rows: dict[str, MovementBucket] = {}

    def row(moment: datetime) -> MovementBucket:
        key = _bucket_key(moment, bucket)
        if key not in rows:
            rows[key] = MovementBucket(
                bucket=key, arrivals=QualityCounts(), departures=QualityCounts()
            )
        return rows[key]

    for v in visits:
        if large is not None and v.large != large:
            continue
        if in_range(v.arrival, start, end):
            counts = row(v.arrival).arrivals
            setattr(counts, v.quality, getattr(counts, v.quality) + 1)
        if v.departure is not None and in_range(v.departure, start, end):
            counts = row(v.departure).departures
            setattr(counts, v.quality, getattr(counts, v.quality) + 1)
    return [rows[key] for key in sorted(rows)]


@router.get("/vessels/{mmsi}/stays", response_model=list[Visit])
async def vessel_stays(
    request: Request, mmsi: int, start: From = None, end: To = None
) -> list[Visit]:
    """One vessel's visits with an arrival in the range, newest first."""
    start, end = _range(start, end)
    return await request.app.state.store.stays(mmsi, start, end)


def _bucket_key(moment: datetime, bucket: str) -> str:
    moment = moment.astimezone(UTC)
    return (
        moment.strftime("%Y-%m-%dT%H:00:00Z") if bucket == "hour" else moment.strftime("%Y-%m-%d")
    )
