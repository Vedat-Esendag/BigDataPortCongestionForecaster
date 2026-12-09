"""The live forecast: arrivals and ships in port over the next 6, 12 and 24 hours.

Written every hour by spark/jobs/score_live.py into port_forecast_by_port and
ship_forecast_by_port (cassandra/schema.cql). docs/live-scoring.md says how it is computed.
"""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request

from api.models import PortForecast
from api.ports import require_port

router = APIRouter(tags=["forecast"])

Port = Annotated[
    str | None, Query(description="Port id from config/ports.yaml. Default: the first")
]


@router.get("/forecast", response_model=PortForecast)
async def latest_forecast(request: Request, port: Port = None) -> PortForecast:
    """The newest forecast hour, its three horizons, and the ships in view, likeliest first."""
    ports = request.app.state.ports
    port_id = require_port(ports, port).id if port else ports[0].id
    found = await request.app.state.store.forecast(port_id)
    if found is None:
        raise HTTPException(status_code=404, detail=f"no forecast for {port_id} yet")
    return found
