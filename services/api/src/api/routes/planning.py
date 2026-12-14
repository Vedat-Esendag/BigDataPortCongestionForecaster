"""Point-in-time planning from one published run, plus retrospective ETA checks."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from statistics import mean

from fastapi import APIRouter, Request

from api.models import LivePosition, ShipForecast, Visit
from api.pipeline import pipeline_status
from api.ports import in_polygon, require_port
from api.stores import VisitStore

router = APIRouter(tags=["planning"])
MAX_AGE = timedelta(minutes=30)
HORIZONS = (1, 3, 6, 12)


def projection(
    positions: list[LivePosition],
    ships: list[ShipForecast],
    at: datetime,
    stays: list[float],
    crew_etas: list[tuple[str, datetime]] | None = None,
) -> dict:
    """Empirical residual stay for already-present ships, full stay for new arrivals."""
    recent = {p.mmsi: p for p in positions if at - MAX_AGE <= p.position_ts <= at}
    inside = {m for m, p in recent.items() if p.status == "in_port"}
    inbound = {
        s.mmsi: s
        for s in ships
        if s.status == "heading_in"
        and s.eta
        and s.eta > at
        and s.mmsi not in inside
        and at - MAX_AGE <= s.position_ts <= at
    }
    known = {(recent[m].name or "").strip().casefold() for m in inside}
    known.update((ship.name or "").strip().casefold() for ship in inbound.values())
    crew = []
    for name, eta in crew_etas or ():
        key = name.strip().casefold()
        if key not in known and eta > at:
            crew.append(eta)
            known.add(key)
    inbound_etas = [ship.eta for ship in inbound.values()]
    lead_times = [(eta - at).total_seconds() / 60 for eta in [*inbound_etas, *crew]]
    horizons = []
    for hours in HORIZONS:
        minutes = hours * 60
        due = [t for t in lead_times if t <= minutes]
        expected = None
        if stays:
            # A random observation is more likely to see a long stay.
            remaining = sum(max(0, d - minutes) for d in stays) / sum(stays)
            new = sum(mean(d > minutes - t for d in stays) for t in due)
            expected = round(len(inside) * remaining + new, 1)
        horizons.append(
            {
                "hours": hours,
                "arrivals": len(due),
                "expected": expected,
                "no_departures": len(inside) + len(due),
            }
        )
    return {
        "in_port": len(inside),
        "crew": len(crew),
        "observed": len(recent),
        "horizons": horizons,
        "sample": len(stays),
    }


def selected(request: Request, port: str | None) -> str:
    ports = request.app.state.ports
    return require_port(ports, port).id if port else ports[0].id


@router.get("/planning")
async def planning(request: Request, port: str | None = None) -> dict:
    """Never project stale live runs. Fixtures replay at their original scoring time."""
    key = selected(request, port)
    store: VisitStore = request.app.state.store
    now = datetime.now(UTC)
    demo = store.name == "fixture"
    pipeline = pipeline_status(now) if not demo else {"state": "demo"}
    school = require_port(request.app.state.ports, key).school
    report = getattr(request.app.state, "traffic", None)
    if report and now - datetime.fromisoformat(report["at"]) > timedelta(minutes=10):
        report = None
    if school:
        pods = request.app.state.pods
        pipeline = (
            pods if pods and now - pods["at"] < timedelta(minutes=4) else {"state": "unavailable"}
        )
    if not await store.ready():
        return {"source": store.name, "state": "offline", "checked": now, "pipeline": pipeline}
    run = await store.run_before(key, now)
    at = run["scored_at"] if demo and run else now
    visits = await store.visits(key, at - timedelta(days=120), at)
    history = max((v.arrival for v in visits), default=None)
    result = {
        "source": store.name,
        "checked": now,
        "history": history,
        "schedule": report["at"] if report else None,
        "pipeline": pipeline,
        "state": "missing",
        "projection": None,
        "as_of": at,
    }
    if not run:
        return result
    scored, data = run["scored_at"], run.get("data_until")
    result.update(scored=scored, ais=data, model=run["model_version"])
    if not data or not at - MAX_AGE <= data <= at or scored < at - MAX_AGE:
        return {**result, "state": "stale"}
    positions, ships = await asyncio.gather(store.positions(key, run), store.predictions(key, run))
    stays = [
        v.stay_min
        for v in visits
        if v.quality == "complete"
        and v.stay_min
        and v.stay_min > 0
        and v.departure
        and v.departure <= at
    ]
    crew_etas = (
        [(item["name"], datetime.fromisoformat(item["time"])) for item in report["expected"]]
        if report and school
        else []
    )
    snapshot = projection(positions, ships, at, stays, crew_etas)
    ring = require_port(request.app.state.ports, key).berth_area
    stopped = [
        p
        for p in positions
        if p.status == "in_port" and p.sog == 0 and at - MAX_AGE <= p.position_ts <= at
    ]
    snapshot["stationary"] = len(stopped)
    snapshot["outside_berth"] = sum(not in_polygon(p.lon, p.lat, ring) for p in stopped)
    if not snapshot["observed"] or len(ships) != run.get("ships", len(ships)):
        return {**result, "state": "incomplete"}
    return {**result, "state": "replay" if demo else "live", "projection": snapshot}


async def accuracy(store: VisitStore, port: str, visits: list[Visit]) -> dict:
    """One forecast per complete call, sampled at least 30 minutes ahead of arrival."""
    actuals = sorted(
        (v for v in visits if v.quality == "complete"), key=lambda v: v.arrival, reverse=True
    )[:20]
    errors = []
    models = set()
    cache = {}
    used = set()
    for visit in reversed(actuals):
        cutoff = visit.arrival - MAX_AGE
        if cutoff not in cache:
            run = await store.run_before(port, cutoff)
            rows = []
            if (
                run
                and run.get("data_until")
                and (
                    cutoff - MAX_AGE <= run["scored_at"] <= cutoff
                    and run["scored_at"] - MAX_AGE <= run["data_until"] <= run["scored_at"]
                )
            ):
                rows = await store.predictions(port, run)
            cache[cutoff] = rows
        for ship in cache[cutoff]:
            ident = (ship.mmsi, ship.scored_at)
            if (
                ship.mmsi == visit.mmsi
                and ship.status == "heading_in"
                and ship.eta
                and ident not in used
                and ship.scored_at < ship.eta
            ):
                used.add(ident)
                errors.append((ship.eta - visit.arrival).total_seconds() / 60)
                models.add(ship.model_version)
                break
    return {
        "evaluated": len(actuals),
        "matched": len(errors),
        "models": sorted(models),
        "mae": round(mean(abs(e) for e in errors), 1) if errors else None,
        "bias": round(mean(errors), 1) if errors else None,
        "last_arrival": actuals[0].arrival if actuals else None,
    }


@router.get("/planning/accuracy")
async def monitor(request: Request, port: str | None = None) -> dict:
    key = selected(request, port)
    store = request.app.state.store
    now = datetime.now(UTC)
    cache = request.app.state.accuracy_cache
    if key not in cache or now - cache[key][0] >= timedelta(minutes=15):
        replay = await store.run_before(key, now) if store.name == "fixture" else None
        end = replay["scored_at"] if replay else now
        visits = await store.visits(key, end - timedelta(days=120), end)
        cache[key] = (now, await accuracy(store, key, visits))
    checked, metrics = cache[key]
    return {"checked": checked, **metrics}
