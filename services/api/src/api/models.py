"""Response models. They are the contract with the dashboard (services/dashboard/src/types.ts).

`Visit` has the columns of the visits table, in the same order: `VISITS_SCHEMA` in
spark/common/visits.py, described in docs/spark-milestones.md (V1). Both stores (the fixture
file and Cassandra) give rows with these columns, so the same model reads both.

`ShipForecast` has the columns of eta_ships_by_run (cassandra/schema.cql, written by
spark/jobs/score_eta.py, #78), after the time and model of the run it belongs to.
`LivePosition` has the columns of live_positions_by_run (#81), in the table's order.
"""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel

Quality = Literal["complete", "incomplete", "ambiguous"]
QUALITIES: tuple[Quality, ...] = ("complete", "incomplete", "ambiguous")


class PortInfo(BaseModel):
    id: str
    name: str
    country: str
    center: dict[str, float]
    bbox: dict[str, float]
    approach_zone: list[list[float]]
    anchorage: list[list[float]]
    berth_area: list[list[float]]


class Visit(BaseModel):
    """One stay of one ship in the harbour: one row of the visits table (#20)."""

    port: str
    visit_id: str
    mmsi: int
    name: str | None
    ship_type: str
    length: float | None
    large: bool
    arrival: datetime
    # Empty when the ship was never seen leaving the harbour.
    departure: datetime | None
    stay_min: float | None
    quality: Quality
    quality_reason: str | None
    messages: int
    max_gap_min: float
    block: int
    month: str


class QualityCounts(BaseModel):
    complete: int = 0
    incomplete: int = 0
    ambiguous: int = 0


class MovementBucket(BaseModel):
    """Arrivals and departures in one day or one hour, counted per quality value."""

    # "2026-10-01" for a day, "2026-10-01T06:00:00Z" for an hour, both in UTC.
    bucket: str
    arrivals: QualityCounts
    departures: QualityCounts


ForecastStatus = Literal["heading_in", "waiting_off_port", "leaving"]
# The order /forecast lists them in: the ships coming in first.
FORECAST_STATUSES: tuple[ForecastStatus, ...] = ("heading_in", "waiting_off_port", "leaving")


class ShipForecast(BaseModel):
    """One ship near port in the newest scoring run (#78): its row of eta_ships_by_run, with the
    run's time and model from eta_runs_by_port.

    heading_in: closing on the port at the hybrid's min_closing_kn or more; it has an ETA.
    waiting_off_port: near, but not coming in now (at the anchorage, drifting); no ETA.
    leaving: moving away at least that fast; no ETA.
    """

    # The run (eta_runs_by_port)
    port: str
    scored_at: datetime
    # The newest live position the run saw.
    data_until: datetime | None
    # The model folder, v=<UTC time it was trained>, and the commit its code came from.
    model_version: str
    model_git_sha: str | None
    # The ship (eta_ships_by_run), in the table's column order
    mmsi: int
    name: str | None
    ship_type: str | None
    large: bool | None
    # esbjerg, offshore, elsewhere or none (spark/common/destination.py)
    destination: str | None
    # The ship's last position, which was scored.
    position_ts: datetime
    lat: float
    lon: float
    sog: float | None
    cog: float | None
    distance_nm: float
    closing_speed_kn: float | None
    status: ForecastStatus
    # heading_in only: position_ts + minutes_to_arrival.
    eta: datetime | None
    # heading_in only: the hybrid's median error on the validation split for this lead, in
    # minutes. About half of the validation snapshots were off by less. A typical error, never a
    # confidence interval.
    typical_error_min: float | None
    minutes_to_arrival: float | None
    # heading_in only: which part of the hybrid answered, distance_speed or model.
    method: Literal["distance_speed", "model"] | None
    # The last ETA the crew sent, if sent in the last 3 days.
    crew_eta: datetime | None


LiveStatus = Literal["heading_in", "waiting_off_port", "leaving", "in_port"]
# The order /live lists them in: the ships moving first, the ones in the harbour last.
LIVE_STATUSES: tuple[LiveStatus, ...] = ("heading_in", "waiting_off_port", "leaving", "in_port")


class LivePosition(BaseModel):
    """One ship's last live position in the port box, as of the newest scoring run (#81): its row
    of live_positions_by_run. The run keeps the ships seen in the 30 minutes before `scored_at`.

    in_port: the position is inside the harbour zone. heading_in, waiting_off_port and leaving
    follow the ETA's rule on the closing speed, as in /forecast.
    """

    port: str
    scored_at: datetime
    mmsi: int
    name: str | None
    ship_type: str | None
    lat: float
    lon: float
    sog: float | None
    cog: float | None
    # The ship's last position up to scored_at.
    position_ts: datetime
    status: LiveStatus


# ---------------------------------------------------------------- the dashboard (M2)
# The models above are the tables' columns. The ones below are what the dashboard gets: the same
# rows with the vessel's group added, and the new endpoints' answers.


class VesselProfile(BaseModel):
    """One vessel's profile: a row of vessel_profiles (spark/jobs/build_vessel_profiles.py)."""

    port: str
    mmsi: int
    name: str | None
    imo: str | None
    # AIS type in DMA's text; null when the vessel only ever sent "Undefined"
    ship_type: str | None
    length: float | None
    width: float | None
    draught_min: float | None
    draught_max: float | None
    destinations: list[str] | None
    # Country of the MMSI's first 3 digits (ITU), or "unknown"
    flag: str
    flag_mid: str | None
    first_seen: datetime
    last_seen: datetime
    vessel_group: str
    merchant: bool
    # dma, live or dma,live: where the static data came from
    sources: str
    updated_at: datetime


class GroupFields(BaseModel):
    """The dashboard's vessel group (config/dashboard.yaml, vessel_groups). It comes from the
    vessel's profile; a vessel without a profile yet (profiled false) gets the same rule applied
    to what this row knows of it, and is never merchant without a known length."""

    group: str
    merchant: bool
    profiled: bool


class LiveVessel(LivePosition, GroupFields):
    """A /live row with the vessel's group and size from its profile."""

    length: float | None
    width: float | None
    flag: str | None
    imo: str | None


class ForecastVessel(ShipForecast, GroupFields):
    """A /forecast row with the vessel's group and the range the dashboard shows.

    range_min: the ETA is shown as eta plus or minus range_min minutes (config/dashboard.yaml,
    eta_range). Null when no range applies: a model ETA, or a lead over the range's limit.
    """

    length: float | None
    flag: str | None
    range_min: float | None


class VisitOut(Visit, GroupFields):
    """A visit with its vessel's group.

    known_arrival: false when the vessel was already inside when its data starts (quality reason
    "already inside at window start"); its arrival time is only its first message, so arrival
    charts leave it out.
    """

    known_arrival: bool


class RunInfo(BaseModel):
    """One scoring run (a row of eta_runs_by_port): when, how fresh, how many ships near port."""

    port: str
    scored_at: datetime
    data_until: datetime | None
    ships: int
    heading_in: int
    waiting_off_port: int
    leaving: int
    model_version: str


class VisitStripItem(BaseModel):
    visit_id: str
    arrival: datetime
    departure: datetime | None
    stay_min: float | None
    quality: Quality


class VesselSummary(BaseModel):
    """One vessel of /vessels: profile basics and its visits to the port.

    usual_stay_min: the median stay of its complete visits. time_in_port_min: the sum of every
    stay that has a departure. Both null without such visits.
    """

    mmsi: int
    name: str | None
    ship_type: str | None
    group: str
    merchant: bool
    profiled: bool
    length: float | None
    flag: str | None
    imo: str | None
    visits: int
    complete_visits: int
    usual_stay_min: float | None
    longest_stay_min: float | None
    time_in_port_min: float | None
    first_arrival: datetime | None
    last_arrival: datetime | None
    strip: list[VisitStripItem]


class SameType(BaseModel):
    """The other vessels of the same AIS type that visited, for comparison (medians)."""

    ship_type: str
    vessels: int
    usual_stay_min: float | None
    length_m: float | None
    visits: float | None


class VesselDetail(VesselSummary):
    """/vessels/{mmsi}: the summary, the whole profile, the same-type medians and the vessel's
    row in the newest run, if it is in the port box now."""

    profile: VesselProfile | None
    same_type: SameType | None
    live: LiveVessel | None


class VesselEta(BaseModel):
    """One of our live ETAs for a vessel (a heading_in row), with its arrival when checked.

    checked: false for runs after the last daily check (stats eta_live); arrival, error and
    interrupted are then null.
    """

    scored_at: datetime
    position_ts: datetime
    distance_nm: float | None
    sog: float | None
    eta: datetime
    minutes_to_arrival: float
    method: str | None
    range_min: float | None
    crew_eta: datetime | None
    checked: bool
    arrival: datetime | None
    error_min: float | None
    interrupted: bool | None
    inside_range: bool | None


class VesselEtaHistory(BaseModel):
    mmsi: int
    # The time of the last daily check; rows after it are not checked yet.
    checked_until: datetime | None
    rows: list[VesselEta]


class StatDocument(BaseModel):
    """One document of dashboard_stats (spark/jobs/build_dashboard_stats.py)."""

    name: str
    updated_at: datetime
    data: dict
