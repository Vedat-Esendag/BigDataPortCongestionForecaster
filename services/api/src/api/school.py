"""Local read-only dashboard. Start with python -m uvicorn api.school:app on loopback."""

from __future__ import annotations

import asyncio
import logging
import os
import subprocess
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

from fastapi import FastAPI, HTTPException

from api.main import create_app
from api.observations import Observations
from api.settings import load_settings
from api.traffic import download, update

log = logging.getLogger(__name__)
KUBE = ["kubectl", "--context", "bd-gr-05-context", "-n", "bd-gr-05"]
PORT = 19043
DB = Path(os.environ.get("HARBOUR_DB", "data/esbjerg.sqlite3"))
NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)


async def tunnel() -> None:
    """Retry after a VPN break or pod replacement. Never change the active context."""
    while True:
        proc = None
        try:
            proc = await asyncio.create_subprocess_exec(
                *KUBE,
                "port-forward",
                "--address",
                "127.0.0.1",
                "svc/cassandra",
                f"{PORT}:9042",
                creationflags=NO_WINDOW,
                stdout=subprocess.DEVNULL,
            )
            await proc.wait()
        except OSError:
            log.warning("Cannot start kubectl. Check PATH and KUBECONFIG.")
        finally:
            if proc and proc.returncode is None:
                proc.terminate()
                await proc.wait()
        await asyncio.sleep(10)


def pod_health() -> dict:
    result = subprocess.run(
        [
            *KUBE,
            "--request-timeout=8s",
            "get",
            "pods",
            "--field-selector=status.phase=Running",
            "-o",
            "custom-columns=NAME:.metadata.name,READY:.status.containerStatuses[*].ready",
            "--no-headers",
        ],
        timeout=12,
        capture_output=True,
        check=True,
        text=True,
        creationflags=NO_WINDOW,
    )
    pods = [line.split() for line in result.stdout.splitlines() if line.strip()]
    stages = {}
    for name in (
        "ais-producer",
        "kafka-0",
        "hdfs-namenode-0",
        "hdfs-datanode-0",
        "kafka-to-lake-ais-position-0",
        "kafka-to-lake-ais-static-0",
        "cassandra-0",
    ):
        match = [row for row in pods if row[0] == name or row[0].startswith(name + "-")]
        stages[name] = (
            "OK"
            if match and all(len(row) == 2 and set(row[1].split(",")) == {"true"} for row in match)
            else "WARN"
        )
    return {"at": datetime.now(UTC), "state": "pod readiness", "stages": stages}


def schedule() -> dict:
    page = download()
    return update(DB, page, datetime.now(UTC))


async def collect(app: FastAPI, key: str, action, seconds: int) -> None:
    while True:
        try:
            setattr(app.state, key, await asyncio.to_thread(action))
        except Exception as exc:
            log.warning("%s refresh failed (%s), retrying", key, type(exc).__name__)
            setattr(app.state, key, None)
        await asyncio.sleep(seconds)


def school_app() -> FastAPI:
    settings = replace(
        load_settings(),
        visits_source="cassandra",
        cassandra_contact_points=("127.0.0.1",),
        cassandra_port=PORT,
    )
    app = create_app(settings)
    app.state.traffic = None
    app.state.pods = None
    for port in app.state.ports:
        port.school = port.id == "dkebj"

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        DB.parent.mkdir(exist_ok=True, parents=True)
        tasks = [
            asyncio.create_task(tunnel()),
            asyncio.create_task(collect(app, "traffic", schedule, 120)),
            asyncio.create_task(collect(app, "pods", pod_health, 90)),
        ]
        try:
            yield
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            app.state.store.close()

    app.router.lifespan_context = lifespan

    observations = Observations()

    @app.get("/observations")
    async def observed_calls():
        return await observations.recent(app.state.store, datetime.now(UTC))

    @app.get("/traffic")
    async def traffic():
        report = app.state.traffic
        if not report or datetime.now(UTC) - datetime.fromisoformat(report["at"]) > timedelta(
            minutes=10
        ):
            raise HTTPException(503, "No recent Esbjerg schedule")
        return report

    return app


app = school_app()
