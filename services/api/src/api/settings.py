"""Settings from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[4]
# Shipped inside the package, so it is in the image too.
DEFAULT_FIXTURE = Path(__file__).resolve().parent / "fixtures" / "visits_sample.json"
DEFAULT_FORECAST_FIXTURE = Path(__file__).resolve().parent / "fixtures" / "forecast_sample.json"
DEFAULT_DASHBOARD_FIXTURE = Path(__file__).resolve().parent / "fixtures" / "dashboard_sample.json"
VISITS_SOURCES = ("fixture", "cassandra")


@dataclass(frozen=True)
class Settings:
    visits_source: str
    visits_fixture: Path
    forecast_fixture: Path
    dashboard_fixture: Path
    cassandra_contact_points: tuple[str, ...]
    cassandra_port: int
    cassandra_keyspace: str
    cassandra_local_dc: str
    ports_config: Path
    dashboard_config: Path
    cors_origins: tuple[str, ...]


def load_settings() -> Settings:
    source = os.environ.get("VISITS_SOURCE", "fixture")
    if source not in VISITS_SOURCES:
        raise ValueError(
            f"VISITS_SOURCE must be one of {', '.join(VISITS_SOURCES)}, not {source!r}"
        )
    fixture = os.environ.get("VISITS_FIXTURE")
    forecast_fixture = os.environ.get("FORECAST_FIXTURE")
    ports_config = os.environ.get("PORTS_CONFIG")
    dashboard_fixture = os.environ.get("DASHBOARD_FIXTURE")
    dashboard_config = os.environ.get("DASHBOARD_CONFIG")
    ports = Path(ports_config) if ports_config else _REPO_ROOT / "config" / "ports.yaml"
    return Settings(
        visits_source=source,
        visits_fixture=Path(fixture) if fixture else DEFAULT_FIXTURE,
        forecast_fixture=Path(forecast_fixture) if forecast_fixture else DEFAULT_FORECAST_FIXTURE,
        dashboard_fixture=(
            Path(dashboard_fixture) if dashboard_fixture else DEFAULT_DASHBOARD_FIXTURE
        ),
        cassandra_contact_points=tuple(
            os.environ.get("CASSANDRA_CONTACT_POINTS", "localhost").split(",")
        ),
        cassandra_port=int(os.environ.get("CASSANDRA_PORT", "9042")),
        cassandra_keyspace=os.environ.get("CASSANDRA_KEYSPACE", "portcongestion"),
        cassandra_local_dc=os.environ.get("CASSANDRA_LOCAL_DC", "datacenter1"),
        ports_config=ports,
        # Next to ports.yaml (in the image: /app/config, as PORTS_CONFIG says)
        dashboard_config=Path(dashboard_config)
        if dashboard_config
        else ports.parent / "dashboard.yaml",
        cors_origins=tuple(
            os.environ.get("CORS_ORIGINS", "http://localhost:5173,http://localhost:8080").split(",")
        ),
    )
