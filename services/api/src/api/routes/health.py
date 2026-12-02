from __future__ import annotations

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

router = APIRouter(tags=["health"])


@router.get("/health")
async def health() -> dict[str, str]:
    """Liveness: the process is up. Does not touch the store."""
    return {"status": "ok"}


@router.get("/ready")
async def ready(request: Request) -> JSONResponse:
    """Readiness: should this pod get traffic? 200 if the visits store answers, 503 if not.

    Without its store the pod can serve nothing but /ports, so Kubernetes should send
    dashboards elsewhere until it answers again.
    """
    store = request.app.state.store
    ok = await store.ready()
    return JSONResponse({"store": store.name, "ready": ok}, status_code=200 if ok else 503)
