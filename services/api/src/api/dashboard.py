"""What the dashboard endpoints add to the stored rows (M2).

* Every vessel row gets its group from vessel_profiles (spark/jobs/build_vessel_profiles.py). A
  vessel without a profile yet (seen live for the first time since the last daily run) gets the
  rule of config/dashboard.yaml applied to what the row knows: its AIS type and length, if any.
  An unknown length is never merchant, so such a vessel is not counted as merchant until its
  profile exists.
* The profiles are read once and kept for PROFILE_TTL. If they can't be read (the table missing
  before the schema change, Cassandra slow), the rows are served without profiles rather than not
  at all, and the read is tried again on the next request.
* Per-vessel numbers (visits, usual stay) are computed from the same visit rows /visits serves,
  so a count is the same on every page.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import defaultdict
from datetime import datetime
from statistics import median
from typing import Any

from api.dashboard_config import MERCHANT, DashboardConfig
from api.errors import StoreUnavailable, parse_documents
from api.models import (
    ForecastVessel,
    LivePosition,
    LiveVessel,
    SameType,
    ShipForecast,
    VesselDetail,
    VesselEta,
    VesselEtaHistory,
    VesselProfile,
    VesselSummary,
    Visit,
    VisitOut,
    VisitStripItem,
)

log = logging.getLogger(__name__)

PROFILE_TTL = 600.0  # seconds; the profiles change once a day
INSIDE_AT_START = "already inside at window start"


class ProfileCache:
    """The port's profiles by MMSI, read at most every PROFILE_TTL seconds."""

    def __init__(self, store: Any, ttl: float = PROFILE_TTL) -> None:
        self._store = store
        self._ttl = ttl
        self._by_port: dict[str, tuple[float, dict[int, VesselProfile]]] = {}
        self._lock = asyncio.Lock()

    async def get(self, port: str) -> dict[int, VesselProfile]:
        cached = self._by_port.get(port)
        if cached and time.monotonic() - cached[0] < self._ttl:
            return cached[1]
        async with self._lock:
            cached = self._by_port.get(port)
            if cached and time.monotonic() - cached[0] < self._ttl:
                return cached[1]
            try:
                profiles = {p.mmsi: p for p in await self._store.profiles(port)}
            except StoreUnavailable as error:
                log.warning("Serving without vessel profiles: %s", error)
                return cached[1] if cached else {}
            self._by_port[port] = (time.monotonic(), profiles)
            return profiles


def group_fields(
    config: DashboardConfig,
    profile: VesselProfile | None,
    ship_type: str | None,
    length: float | None,
    mmsi: int | None = None,
) -> dict[str, Any]:
    if profile is not None:
        return {"group": profile.vessel_group, "merchant": profile.merchant, "profiled": True}
    group = config.group_of(ship_type, length, mmsi)
    return {"group": group, "merchant": group == MERCHANT, "profiled": False}


def live_vessels(
    rows: list[LivePosition], profiles: dict[int, VesselProfile], config: DashboardConfig
) -> list[LiveVessel]:
    out = []
    for row in rows:
        p = profiles.get(row.mmsi)
        out.append(
            LiveVessel(
                **row.model_dump(),
                **group_fields(config, p, row.ship_type, None, row.mmsi),
                length=p.length if p else None,
                width=p.width if p else None,
                flag=p.flag if p else None,
                imo=p.imo if p else None,
            )
        )
    return out


def forecast_vessels(
    rows: list[ShipForecast], profiles: dict[int, VesselProfile], config: DashboardConfig
) -> list[ForecastVessel]:
    out = []
    for row in rows:
        p = profiles.get(row.mmsi)
        out.append(
            ForecastVessel(
                **row.model_dump(),
                **group_fields(config, p, row.ship_type, None, row.mmsi),
                length=p.length if p else None,
                flag=p.flag if p else None,
                range_min=(
                    config.range_min(row.method, row.minutes_to_arrival)
                    if row.status == "heading_in"
                    else None
                ),
            )
        )
    return out


def known_arrival(visit: Visit) -> bool:
    return INSIDE_AT_START not in (visit.quality_reason or "")


def visits_out(
    rows: list[Visit], profiles: dict[int, VesselProfile], config: DashboardConfig
) -> list[VisitOut]:
    return [
        VisitOut(
            **v.model_dump(),
            **group_fields(config, profiles.get(v.mmsi), v.ship_type, v.length, v.mmsi),
            known_arrival=known_arrival(v),
        )
        for v in rows
    ]


def _median(values: list[float]) -> float | None:
    return float(median(values)) if values else None


def summarize_vessel(
    mmsi: int,
    visits: list[Visit],
    profile: VesselProfile | None,
    config: DashboardConfig,
) -> dict[str, Any]:
    """The fields of VesselSummary for one vessel; visits oldest first."""
    last = visits[-1] if visits else None
    complete = [v.stay_min for v in visits if v.quality == "complete" and v.stay_min is not None]
    stays = [v.stay_min for v in visits if v.stay_min is not None]
    ship_type = profile.ship_type if profile else (last.ship_type if last else None)
    length = profile.length if profile else (last.length if last else None)
    return {
        "mmsi": mmsi,
        "name": (profile.name if profile and profile.name else None)
        or next((v.name for v in reversed(visits) if v.name), None),
        "ship_type": ship_type,
        **group_fields(config, profile, ship_type, length, mmsi),
        "length": length,
        "flag": profile.flag if profile else None,
        "imo": profile.imo if profile else None,
        "visits": len(visits),
        "complete_visits": len(complete),
        "usual_stay_min": _median(complete),
        "longest_stay_min": max(complete) if complete else None,
        "time_in_port_min": sum(stays) if stays else None,
        "first_arrival": visits[0].arrival if visits else None,
        "last_arrival": last.arrival if last else None,
        "strip": [
            VisitStripItem(
                visit_id=v.visit_id,
                arrival=v.arrival,
                departure=v.departure,
                stay_min=v.stay_min,
                quality=v.quality,
            )
            for v in visits
        ],
    }


def vessel_summaries(
    visits: list[Visit], profiles: dict[int, VesselProfile], config: DashboardConfig
) -> list[VesselSummary]:
    """Every vessel with at least one visit, the most recent arrival first."""
    by_vessel: dict[int, list[Visit]] = defaultdict(list)
    for v in sorted(visits, key=lambda v: v.arrival):
        by_vessel[v.mmsi].append(v)
    out = [
        VesselSummary(**summarize_vessel(m, vs, profiles.get(m), config))
        for m, vs in by_vessel.items()
    ]
    return sorted(
        out, key=lambda s: s.last_arrival.timestamp() if s.last_arrival else 0.0, reverse=True
    )


def same_type(ship_type: str | None, summaries: list[VesselSummary]) -> SameType | None:
    if not ship_type:
        return None
    mine = [s for s in summaries if s.ship_type == ship_type]
    if not mine:
        return None
    return SameType(
        ship_type=ship_type,
        vessels=len(mine),
        usual_stay_min=_median([s.usual_stay_min for s in mine if s.usual_stay_min is not None]),
        length_m=_median([s.length for s in mine if s.length is not None]),
        visits=_median([float(s.visits) for s in mine]),
    )


def vessel_detail(
    mmsi: int,
    visits: list[Visit],
    all_visits: list[Visit],
    profiles: dict[int, VesselProfile],
    live: LiveVessel | None,
    config: DashboardConfig,
) -> VesselDetail:
    profile = profiles.get(mmsi)
    mine = sorted(visits, key=lambda v: v.arrival)
    summary = summarize_vessel(mmsi, mine, profile, config)
    everyone = vessel_summaries(all_visits, profiles, config)
    return VesselDetail(
        **summary,
        profile=profile,
        same_type=same_type(summary["ship_type"], everyone),
        live=live,
    )


def eta_history(
    mmsi: int,
    checked: dict | None,
    checked_until: datetime | None,
    tail_ships: list[dict[str, Any]],
    config: DashboardConfig,
) -> VesselEtaHistory:
    """The vessel's checked ETAs (stats eta_live rows) and the heading_in rows of the runs since.

    checked: the eta_live document's data, or None if the job has not run yet.
    tail_ships: eta_ships_by_run rows of the runs after checked_until (any vessel).
    """
    rows: list[VesselEta] = []
    for r in (checked or {}).get("rows", []):
        if r.get("mmsi") != mmsi:
            continue
        rows += parse_documents(VesselEta, [{**r, "checked": True}], store="stats")
    for s in tail_ships:
        if s["mmsi"] != mmsi or s["status"] != "heading_in" or s.get("eta") is None:
            continue
        rows += parse_documents(
            VesselEta,
            [
                {
                    **s,
                    "range_min": config.range_min(s.get("method"), s.get("minutes_to_arrival")),
                    "checked": False,
                    "arrival": None,
                    "error_min": None,
                    "interrupted": None,
                    "inside_range": None,
                }
            ],
            store="cassandra",
        )
    rows.sort(key=lambda r: r.scored_at, reverse=True)
    return VesselEtaHistory(mmsi=mmsi, checked_until=checked_until, rows=rows)
