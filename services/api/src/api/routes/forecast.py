"""The live ETA forecast: the ships near port in the newest scoring run (#79).

spark/jobs/score_eta.py (#78) scores the ships near the port from the live feed and writes a run
to eta_runs_by_port and its ships to eta_ships_by_run (cassandra/schema.cql). This endpoint serves
the newest run. The endpoint follows the /forecast of PR #65 by Ahmed-Deeq Abdi (routes/forecast.py,
the store's forecast method), reworked for the #78 tables.
"""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Query, Request

from api.models import ShipForecast
from api.ports import require_port

router = APIRouter(tags=["forecast"])

Port = Annotated[
    str | None, Query(description="Port id from config/ports.yaml. Default: the first")
]


@router.get("/forecast", response_model=list[ShipForecast])
async def forecast(request: Request, port: Port = None) -> list[ShipForecast]:
    """The ships near port in the newest scoring run, each with the run's scoring time and model.

    Ships heading in come first, with an ETA and its typical error, then the ones waiting off
    port, then the ones leaving, nearest first within each. An empty list when no run is stored.
    """
    ports = request.app.state.ports
    port_id = require_port(ports, port).id if port else ports[0].id
    return await request.app.state.store.forecast(port_id)
