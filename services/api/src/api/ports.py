"""Ports come from config/ports.yaml, never from code."""

from __future__ import annotations

from itertools import pairwise
from pathlib import Path

import yaml
from fastapi import HTTPException

from api.models import PortInfo


def load_ports(path: Path) -> list[PortInfo]:
    raw = yaml.safe_load(path.read_text())["ports"]
    ports = [
        PortInfo(
            id=item["id"],
            placeholder=item.get("placeholder", True),
            sea_limit=item.get("sea_limit", []),
            vessel_limit=item.get("vessel_limit"),
            name=item["name"],
            country=item["country"],
            center=item["center"],
            bbox=item["bbox"],
            approach_zone=item["approach_zone"],
            anchorage=item["anchorage"],
            berth_area=item["berth_area"],
        )
        for item in raw
    ]
    for port in ports:
        if port.id == "dkebj":
            # Mirror spark/common/esbjerg_r1.py PORT_ZONE without importing Spark.
            port.scoring_zone = [
                [8.405, 55.440],
                [8.490, 55.440],
                [8.490, 55.490],
                [8.405, 55.490],
                [8.405, 55.440],
            ]
        port.zone_issues = zone_checks(port)
    return ports


def require_port(ports: list[PortInfo], port_id: str) -> PortInfo:
    for port in ports:
        if port.id == port_id:
            return port
    raise HTTPException(status_code=404, detail=f"unknown port: {port_id}")


def zone_checks(port: PortInfo) -> list[str]:
    """Fail closed on unusable geometry. Keep reference discrepancies visible."""
    box = port.bbox
    issues = []
    for name in ("approach_zone", "anchorage", "berth_area", "sea_limit"):
        points = getattr(port, name)
        if name == "sea_limit" and not points:
            continue
        if any(
            len(p) != 2
            or not box["min_lon"] <= p[0] <= box["max_lon"]
            or not box["min_lat"] <= p[1] <= box["max_lat"]
            for p in points
        ):
            raise ValueError(f"{port.id} {name} has invalid coordinates or exceeds the AIS box")
        if name == "sea_limit":
            if len(points) < 2:
                raise ValueError("Sea limit needs at least two points")
            continue
        edges = pairwise(points)
        area = sum(a[0] * b[1] - b[0] * a[1] for a, b in edges)
        if len(points) < 4 or points[0] != points[-1] or abs(area) < 1e-12:
            raise ValueError(f"{port.id} {name} needs a closed polygon with nonzero area")
    if port.id == "dkebj" and port.sea_limit:
        # PORT_ZONE in spark/common/esbjerg_r1.py. This audit never redefines training labels.
        outside = sum(not in_polygon(lon, lat, port.scoring_zone) for lon, lat in port.sea_limit)
        if outside:
            issues.append(
                f"{outside} of {len(port.sea_limit)} published sea-limit points fall outside "
                "the rectangular scoring area. In-port counts are estimates."
            )
    return issues


def in_polygon(lon: float, lat: float, ring: list[list[float]]) -> bool:
    """Ray crossing, including the boundary of the configured berth polygon."""
    inside = False
    for (x, y), (a, b) in pairwise(ring):
        cross = (lon - x) * (b - y) - (lat - y) * (a - x)
        if abs(cross) < 1e-12 and min(x, a) <= lon <= max(x, a) and min(y, b) <= lat <= max(y, b):
            return True
        if (y > lat) != (b > lat) and lon < x + (a - x) * (lat - y) / (b - y):
            inside = not inside
    return inside
