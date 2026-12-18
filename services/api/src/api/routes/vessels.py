"""The vessels that visited the port, and one vessel in full (M2).

Profiles come from vessel_profiles (spark/jobs/build_vessel_profiles.py), the numbers from the
same visit rows /visits serves, so a vessel's visit count is the same on every page.
"""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request

from api.dashboard import live_vessels, vessel_detail, vessel_summaries
from api.models import VesselDetail, VesselSummary
from api.ports import require_port

router = APIRouter(tags=["vessels"])

Port = Annotated[
    str | None, Query(description="Port id from config/ports.yaml. Default: the first")
]


def _port_id(request: Request, port: str | None) -> str:
    ports = request.app.state.ports
    return require_port(ports, port).id if port else ports[0].id


@router.get("/vessels", response_model=list[VesselSummary])
async def vessels(request: Request, port: Port = None) -> list[VesselSummary]:
    """Every vessel with at least one visit, the most recent arrival first: its profile basics,
    group, visit count, usual stay (median of its complete stays), longest stay, time in port and
    a strip of its visits."""
    state = request.app.state
    port_id = _port_id(request, port)
    visits = await state.store.visits(port_id, None, None)
    return vessel_summaries(visits, await state.profiles.get(port_id), state.dashboard)


@router.get("/vessels/{mmsi}", response_model=VesselDetail)
async def vessel(request: Request, mmsi: int, port: Port = None) -> VesselDetail:
    """One vessel: the summary of /vessels, its whole profile, the medians of the other vessels
    of its AIS type, and its row of the newest run if it is in the port box now. 404 if the
    vessel has neither a profile nor a visit."""
    state = request.app.state
    port_id = _port_id(request, port)
    profiles = await state.profiles.get(port_id)
    all_visits = await state.store.visits(port_id, None, None)
    mine = [v for v in all_visits if v.mmsi == mmsi]
    if not mine and mmsi not in profiles:
        raise HTTPException(status_code=404, detail=f"unknown vessel: {mmsi}")
    now = [r for r in await state.store.live(port_id) if r.mmsi == mmsi]
    live = live_vessels(now, profiles, state.dashboard)[0] if now else None
    return vessel_detail(mmsi, mine, all_visits, profiles, live, state.dashboard)
