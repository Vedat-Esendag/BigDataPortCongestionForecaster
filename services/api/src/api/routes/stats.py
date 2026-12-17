"""The figures of the "Data and accuracy" page (M2): one stored JSON document per name.

spark/jobs/build_dashboard_stats.py writes them once a day to dashboard_stats; see that job for
what each holds. `updated_at` is when the job wrote it.
"""

from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, HTTPException, Request

from api.models import StatDocument

router = APIRouter(tags=["stats"])

StatName = Literal["eta_test", "eta_live", "crew_eta", "pipeline", "quality"]


@router.get("/stats/{name}", response_model=StatDocument)
async def stat(request: Request, name: StatName) -> StatDocument:
    """eta_test: the test accuracy of the ETA model in use, by lead. eta_live: every live ETA with
    its arrival and the figures of the live check. crew_eta: arrival against the crew's ETA at
    harbour entry. pipeline: the numbers of each pipeline step. quality: vessel profile fill."""
    document = await request.app.state.store.stat(name)
    if document is None:
        raise HTTPException(status_code=404, detail=f"{name} has not been computed yet")
    return document
