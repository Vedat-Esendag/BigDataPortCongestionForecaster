"""FastAPI app. Run with: uvicorn api.main:app

Where each answer comes from:
    /visits, /movements, /vessels/{mmsi}/stays   the visits store (VISITS_SOURCE)   stores/
    /forecast                                     the same store: the newest ETA run (#78)
    /live                                         the same store: that run's live positions (#81)
    /forecast/runs, /forecast/{mmsi}/runs         the same store: stored runs, one vessel's ETAs
    /vessels, /vessels/{mmsi}                     vessel_profiles and the visits (M2)
    /stats/{name}                                 dashboard_stats (M2)
    /ports                                        config/ports.yaml

Every vessel row carries its group from vessel_profiles (api/dashboard.py, M2).

The app keeps no data of its own, so any number of copies can run behind one Service.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from prometheus_client import make_asgi_app

from api.dashboard import ProfileCache
from api.dashboard_config import load_dashboard_config
from api.errors import StoreUnavailable
from api.ports import load_ports
from api.routes import forecast, health, live, ports, stats, vessels, visits
from api.settings import Settings, load_settings
from api.stores import create_store

log = logging.getLogger(__name__)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or load_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        # Connect to the store in the background so the first request doesn't pay for it. It
        # doesn't block startup, so the API comes up (and answers /health) while Cassandra is down.
        warmup = asyncio.create_task(asyncio.to_thread(app.state.store.try_connect))
        yield
        await warmup
        app.state.store.close()

    app = FastAPI(title="Esbjerg port visits API", version="0.6.0", lifespan=lifespan)
    # State is set here (not in lifespan) so the objects exist for tests that skip lifespan,
    # and so tests can swap in fakes before the app starts.
    app.state.settings = settings
    app.state.ports = load_ports(settings.ports_config)
    app.state.store = create_store(settings)
    app.state.dashboard = load_dashboard_config(settings.dashboard_config)
    app.state.profiles = ProfileCache(app.state.store)

    @app.exception_handler(StoreUnavailable)
    async def store_unavailable(request: Request, error: StoreUnavailable) -> JSONResponse:
        # Logged without a stack trace: a store being down is an expected situation.
        log.warning("%s %s: %s", request.method, request.url.path, error)
        return JSONResponse(
            {"detail": f"{error.store} is unavailable, try again shortly", "store": error.store},
            status_code=503,
        )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=list(settings.cors_origins),
        allow_methods=["GET"],
        allow_headers=["*"],
    )
    for router_module in (health, ports, visits, vessels, forecast, live, stats):
        app.include_router(router_module.router)
    app.mount("/metrics", make_asgi_app())
    return app


app = create_app()
