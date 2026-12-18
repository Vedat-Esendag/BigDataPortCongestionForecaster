"""The live ETA forecast: the ships near port in the newest scoring run (#79, M2).

spark/jobs/score_eta.py (#78) scores the ships near the port from the live feed and writes a run
to eta_runs_by_port and its ships to eta_ships_by_run (cassandra/schema.cql). /forecast serves the
newest run, or a stored one (`run`, for a replay); /forecast/runs lists the stored runs, so a
client can tell "no ships near port" from "no run"; /forecast/{mmsi}/runs is one vessel's ETAs
with the real arrival. The endpoint follows the /forecast of PR #65 by Ahmed-Deeq Abdi
(routes/forecast.py, the store's forecast method), reworked for the #78 tables.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request

from api.dashboard import eta_history, forecast_vessels
from api.models import ForecastVessel, RunInfo, VesselEtaHistory
from api.ports import require_port

router = APIRouter(tags=["forecast"])

Port = Annotated[
    str | None, Query(description="Port id from config/ports.yaml. Default: the first")
]
Run = Annotated[
    datetime | None,
    Query(
        description="scored_at of a stored run (GET /forecast/runs), to replay it. Default: newest"
    ),
]
# Runs come every 15 minutes: 96 is one day.
TAIL_RUNS = 96


def _port_id(request: Request, port: str | None) -> str:
    ports = request.app.state.ports
    return require_port(ports, port).id if port else ports[0].id


@router.get("/forecast", response_model=list[ForecastVessel])
async def forecast(request: Request, port: Port = None, run: Run = None) -> list[ForecastVessel]:
    """The ships near port in the newest scoring run (or the run at `run`), each with the run's
    scoring time and model, its group, and `range_min`, the range the dashboard shows.

    Ships heading in come first, with an ETA and its typical error, then the ones waiting off
    port, then the ones leaving, nearest first within each. An empty list when no run is stored
    or the run found no ships near port: GET /forecast/runs tells the two apart.
    """
    state = request.app.state
    port_id = _port_id(request, port)
    if run is not None and await state.store.run_at(port_id, run) is None:
        raise HTTPException(status_code=404, detail=f"no stored run at {run.isoformat()}")
    rows = await state.store.forecast(port_id, run)
    return forecast_vessels(rows, await state.profiles.get(port_id), state.dashboard)


@router.get("/forecast/runs", response_model=list[RunInfo])
async def runs(
    request: Request,
    port: Port = None,
    limit: Annotated[int, Query(ge=1, le=2000, description="How many, newest first")] = 96,
) -> list[RunInfo]:
    """The stored scoring runs, newest first: when each scored, how fresh its live data was, and
    how many ships it found near port (heading in, waiting off port, leaving)."""
    return await request.app.state.store.runs(_port_id(request, port), limit)


@router.get("/forecast/{mmsi}/runs", response_model=VesselEtaHistory)
async def vessel_runs(request: Request, mmsi: int, port: Port = None) -> VesselEtaHistory:
    """Every live ETA we gave this vessel since the first run, newest first, with the real
    arrival where the daily check (stats eta_live) has seen it. ETAs from the runs after that
    check come with `checked` false and no arrival yet."""
    state = request.app.state
    port_id = _port_id(request, port)
    checked = await state.store.stat("eta_live")
    since = checked.updated_at if checked else None
    recent = await state.store.runs(port_id, TAIL_RUNS)
    tail = [r.scored_at for r in recent if since is None or r.scored_at > since]
    ships = await state.store.run_ships(port_id, tail) if tail else []
    return eta_history(mmsi, checked.data if checked else None, since, ships, state.dashboard)
