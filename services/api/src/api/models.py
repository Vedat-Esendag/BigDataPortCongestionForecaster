"""Response models. They are the contract with the dashboard (services/dashboard/src/types.ts).

`Visit` has the columns of the visits table, in the same order: `VISITS_SCHEMA` in
spark/common/visits.py, described in docs/spark-milestones.md (V1). Both stores (the fixture
file and Cassandra) give rows with these columns, so the same model reads both.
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


class HorizonForecast(BaseModel):
    """Expected arrivals within the next `horizon_h` hours, and ships in port then."""

    horizon_h: int
    arrivals: float
    large_arrivals: float
    # Empty when the congestion model was trained without the stays (no survival curves).
    in_port: float | None
    large_in_port: float | None


class ShipForecast(BaseModel):
    """One ship in view at the forecast hour (spark/jobs/score_live.py)."""

    mmsi: int
    name: str | None
    ship_type: str | None
    large: bool | None
    lat: float
    lon: float
    sog: float | None
    distance_nm: float | None
    # esbjerg, offshore, elsewhere or none (spark/common/destination.py)
    destination: str | None
    p_arrive_6h: float | None
    p_arrive_12h: float | None
    p_arrive_24h: float | None
    # When the ship arrives if it comes, and the 70 % range around it.
    eta: datetime | None
    eta_lower: datetime | None
    eta_upper: datetime | None


class WeatherHour(BaseModel):
    """One hour of the weather outlook (weather_outlook_by_port), from Open-Meteo's forecast."""

    hour: datetime
    wind_speed_kn: float | None
    wind_gust_kn: float | None
    wind_dir_deg: float | None
    wave_height_m: float | None
    wave_period_s: float | None
    # Whether the hour reaches weather_limits (config/thresholds.yaml); None without a value.
    gust_over: bool | None
    wave_over: bool | None


class WeatherLimits(BaseModel):
    """The limits the outlook was flagged with: gusts that stop cranes, waves that stop crew boats
    (weather_limits in config/thresholds.yaml)."""

    gust_kn: float
    wave_m: float


class PortForecast(BaseModel):
    """The newest live forecast for a port: one hour t, three horizons, the ships in view."""

    port: str
    forecast_ts: datetime
    in_port_now: int
    large_in_port_now: int
    ships_in_view: int
    # Recent arrivals against the training period (1.0 = usual).
    level: float | None
    eta_version: str | None
    congestion_version: str | None
    horizons: list[HorizonForecast]
    # Most likely to arrive first.
    ships: list[ShipForecast]
    # The next 48 hours, oldest first; empty when no weather forecast was recorded.
    weather: list[WeatherHour] = []
    weather_issued_at: datetime | None = None
    weather_limits: WeatherLimits | None = None


def port_forecast(
    port: str,
    horizon_rows: list[dict],
    ship_rows: list[dict],
    weather_rows: list[dict] | None = None,
) -> PortForecast:
    """Build a PortForecast from rows of port_forecast_by_port (one t), ship_forecast_by_port and
    weather_outlook_by_port."""
    first = horizon_rows[0]
    weather = sorted((WeatherHour(**row) for row in weather_rows or []), key=lambda w: w.hour)
    head = (weather_rows or [{}])[0]
    limits = (
        WeatherLimits(gust_kn=head["gust_limit_kn"], wave_m=head["wave_limit_m"])
        if head.get("gust_limit_kn") is not None and head.get("wave_limit_m") is not None
        else None
    )
    ships = sorted(
        (ShipForecast(**row) for row in ship_rows),
        key=lambda s: -(s.p_arrive_24h or 0.0),
    )
    return PortForecast(
        port=port,
        forecast_ts=first["forecast_ts"],
        in_port_now=first["in_port_now"],
        large_in_port_now=first["large_in_port_now"],
        ships_in_view=first["ships_in_view"],
        level=first.get("level"),
        eta_version=first.get("eta_version"),
        congestion_version=first.get("congestion_version"),
        horizons=sorted(
            (HorizonForecast(**row) for row in horizon_rows), key=lambda h: h.horizon_h
        ),
        ships=ships,
        weather=weather,
        weather_issued_at=head.get("issued_at"),
        weather_limits=limits,
    )
