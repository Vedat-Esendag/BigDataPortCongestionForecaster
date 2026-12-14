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
# A ship type needs this many stays for its own curve; with fewer it uses the curve of all ships.
MIN_TYPE_STAYS = 20
# spark/common/visits.py REASON_INSIDE_AT_START: the arrival is only the first position seen.
INSIDE_AT_START = "already inside at window start"

# (ship type, minutes in port, ended): ended False means still in port when the data ends.
Stay = tuple[str | None, float, bool]


class Survival:
    """Kaplan-Meier S(t), the share of stays longer than t minutes.

    A stay still running when the data ends counts as "at least this long" instead of being
    dropped. Dropping it loses mostly long stays, and the curve then falls too fast.
    """

    def __init__(self, stays: list[tuple[float, bool]]) -> None:
        ordered = sorted(stays)
        self.end = ordered[-1][0] if ordered else 0.0
        self.steps: list[tuple[float, float]] = []  # (t, S just after t)
        at_risk, s, i = len(ordered), 1.0, 0
        while i < len(ordered):
            t, ended, total = ordered[i][0], 0, 0
            while i < len(ordered) and ordered[i][0] == t:
                ended += ordered[i][1]
                total += 1
                i += 1
            if ended:
                s *= 1 - ended / at_risk
                self.steps.append((t, s))
            at_risk -= total

    def __call__(self, t: float) -> float:
        value = 1.0
        for u, s in self.steps:
            if u > t:
                break
            value = s
        return value

    def area(self, start: float = 0.0) -> float:
        """The integral of S from start to the longest stay seen."""
        total, prev_t, prev_s = 0.0, 0.0, 1.0
        for u, s in [*self.steps, (self.end, None)]:
            lo = max(prev_t, start)
            if u > lo:
                total += (u - lo) * prev_s
            prev_t, prev_s = u, prev_s if s is None else s
        return total

    def staying(self, minutes: float) -> float:
        """The chance a ship in port at a random moment is still there `minutes` later.

        A random moment is more likely to fall in a long stay, so this is the area under S
        beyond `minutes` over the whole area (for complete stays: sum(max(d - h, 0)) / sum(d)).
        """
        whole = self.area()
        return self.area(minutes) / whole if whole > 0 else 0.0


def stay_samples(visits: list[Visit], at: datetime) -> list[Stay]:
    """Stays that started in the visits' window, ended or still open when the data ends.

    Left out: ambiguous visits, and ships already inside when the data starts (their arrival is
    unknown). A stay that has not ended by the data's last event or by `at` is open there.
    """
    events = [v.departure or v.arrival for v in visits]
    end = min(at, max(events)) if events else at
    out: list[Stay] = []
    for v in visits:
        if v.quality == "ambiguous" or INSIDE_AT_START in (v.quality_reason or ""):
            continue
        if v.arrival >= end:
            continue
        if v.departure is not None and v.departure <= end:
            if v.quality == "complete" and v.departure > v.arrival:
                out.append((v.ship_type, (v.departure - v.arrival).total_seconds() / 60, True))
        else:
            out.append((v.ship_type, (end - v.arrival).total_seconds() / 60, False))
    return out


def curves(stays: list[Stay]) -> dict[str | None, Survival]:
    """One curve per ship type with enough stays, and "all" (key None) from every stay."""
    by_type: dict[str | None, list[tuple[float, bool]]] = {}
    for kind, minutes, ended in stays:
        by_type.setdefault(kind, []).append((minutes, ended))
    out = {k: Survival(v) for k, v in by_type.items() if k and len(v) >= MIN_TYPE_STAYS}
    out[None] = Survival([(m, e) for _, m, e in stays])
    return out


def projection(
    positions: list[LivePosition],
    ships: list[ShipForecast],
    at: datetime,
    stays: list[Stay],
    crew_etas: list[tuple[str, datetime]] | None = None,
) -> dict:
    """Residual stay for ships already in port, full stay for new arrivals, per ship type.

    The stays come from the visits (Class A ships). A ship in port of a type that never appears
    in them, such as a Class B leisure boat, has no stay curve: it is assumed to stay.
    """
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
    # (lead in minutes, ship type); crew ETAs come without an AIS type
    leads = [((s.eta - at).total_seconds() / 60, s.ship_type) for s in inbound.values()]
    leads += [((eta - at).total_seconds() / 60, None) for eta in crew]
    fits = curves(stays) if stays else {}
    known_types = {kind for kind, _, _ in stays if kind}

    def curve(kind: str | None) -> Survival | None:
        """The type's curve; "all" for a type with few stays; None for a type with none."""
        if kind in fits:
            return fits[kind]
        return fits.get(None) if kind in known_types else None

    unmodelled = sum(curve(recent[m].ship_type) is None for m in inside) if fits else 0
    horizons = []
    for hours in HORIZONS:
        minutes = hours * 60
        due = [(t, kind) for t, kind in leads if t <= minutes]
        expected = None
        if fits:
            present = sum(
                c.staying(minutes) if (c := curve(recent[m].ship_type)) else 1.0 for m in inside
            )
            new = sum((curve(kind) or fits[None])(minutes - t) for t, kind in due)
            expected = round(present + new, 1)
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
        "open": sum(not ended for _, _, ended in stays),
        "unmodelled": unmodelled,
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
    stays = stay_samples(visits, at)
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
    """One forecast per complete call, sampled at least 30 minutes ahead of arrival.

    `evaluated` counts only the calls that some scoring run came before: a call from before
    live scoring began could never match, and counting it would read as a matching failure.
    """
    actuals = sorted(
        (v for v in visits if v.quality == "complete"), key=lambda v: v.arrival, reverse=True
    )[:20]
    errors = []
    models = set()
    cache: dict[datetime, list[ShipForecast]] = {}
    scored_before: dict[datetime, bool] = {}
    used = set()
    for visit in reversed(actuals):
        cutoff = visit.arrival - MAX_AGE
        if cutoff not in cache:
            run = await store.run_before(port, cutoff)
            scored_before[cutoff] = run is not None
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
        "considered": len(actuals),
        "evaluated": sum(scored_before[v.arrival - MAX_AGE] for v in actuals),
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
