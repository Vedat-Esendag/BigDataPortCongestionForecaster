"""The live ships near the port, for the map (#81).

spark/jobs/score_eta.py writes, with each scoring run, the last live position of every ship seen
in the port box in the 30 minutes before the run (live_positions_by_run, cassandra/schema.cql).
This endpoint serves the newest run's, the same run /forecast serves.
"""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Query, Request

from api.models import LivePosition
from api.ports import require_port

router = APIRouter(tags=["live"])

Port = Annotated[
    str | None, Query(description="Port id from config/ports.yaml. Default: the first")
]


@router.get("/live", response_model=list[LivePosition])
async def live(request: Request, port: Port = None) -> list[LivePosition]:
    """The last live position of every ship seen in the port box in the 30 minutes before the
    newest scoring run, with that run's `scored_at`.

    The ships moving (heading in, waiting off port, leaving) come first, the ships in the harbour
    last, by MMSI within each. An empty list when no run is stored. How old the positions are is
    `scored_at` (and each `position_ts`): a client that shows only current ships checks it.
    """
    ports = request.app.state.ports
    port_id = require_port(ports, port).id if port else ports[0].id
    return await request.app.state.store.live(port_id)
