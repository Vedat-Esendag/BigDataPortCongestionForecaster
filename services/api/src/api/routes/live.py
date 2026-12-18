"""The live ships near the port, for the map (#81, M2).

spark/jobs/score_eta.py writes, with each scoring run, the last live position of every ship seen
in the port box in the 30 minutes before the run (live_positions_by_run, cassandra/schema.cql).
This endpoint serves the newest run's, the same run /forecast serves, or a stored run's (`run`,
for a replay). Each row carries the vessel's group and size from vessel_profiles (M2).
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request

from api.dashboard import live_vessels
from api.models import LiveVessel
from api.ports import require_port

router = APIRouter(tags=["live"])

Port = Annotated[
    str | None, Query(description="Port id from config/ports.yaml. Default: the first")
]
Run = Annotated[
    datetime | None,
    Query(
        description="scored_at of a stored run (GET /forecast/runs), to replay it. Default: newest"
    ),
]


@router.get("/live", response_model=list[LiveVessel])
async def live(request: Request, port: Port = None, run: Run = None) -> list[LiveVessel]:
    """The last live position of every ship seen in the port box in the 30 minutes before the
    newest scoring run (or the run at `run`), with that run's `scored_at`, its group and size.

    The ships moving (heading in, waiting off port, leaving) come first, the ships in the harbour
    last, by MMSI within each. An empty list when no run is stored. How old the positions are is
    `scored_at` (and each `position_ts`): a client that shows only current ships checks it.
    """
    state = request.app.state
    port_id = require_port(state.ports, port).id if port else state.ports[0].id
    if run is not None and await state.store.run_at(port_id, run) is None:
        raise HTTPException(status_code=404, detail=f"no stored run at {run.isoformat()}")
    rows = await state.store.live(port_id, run)
    return live_vessels(rows, await state.profiles.get(port_id), state.dashboard)
