"""config/dashboard.yaml: the dashboard's fixed choices, shared with the API (M2)."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml

from common.config import config_dir


@dataclass(frozen=True)
class EtaRange:
    minutes: float
    method: str
    max_lead_min: float

    def applies(self, method: str | None, minutes_to_arrival: float | None) -> bool:
        """Whether a row with this method and lead gets the range."""
        return (
            method == self.method
            and minutes_to_arrival is not None
            and minutes_to_arrival <= self.max_lead_min
        )


def load_eta_range(path: Path | None = None) -> EtaRange:
    raw = yaml.safe_load((path or config_dir() / "dashboard.yaml").read_text())["eta_range"]
    return EtaRange(float(raw["minutes"]), str(raw["method"]), float(raw["max_lead_min"]))


@dataclass(frozen=True)
class Override:
    """A vessel classified by hand (vessel_groups.overrides)."""

    mmsi: int
    name: str
    group: str
    reason: str


@dataclass(frozen=True)
class VesselGroups:
    merchant_types: tuple[str, ...]
    merchant_min_length_m: float
    by_type: dict[str, str]
    order: tuple[str, ...]
    overrides: tuple[Override, ...] = ()


def load_vessel_groups(path: Path | None = None) -> VesselGroups:
    raw = yaml.safe_load((path or config_dir() / "dashboard.yaml").read_text())["vessel_groups"]
    overrides = tuple(
        Override(int(o["mmsi"]), str(o["name"]), str(o["group"]), str(o["reason"]))
        for o in raw.get("overrides") or []
    )
    order = tuple(raw["order"])
    for o in overrides:
        if o.group not in order:
            raise ValueError(f"override for {o.name} ({o.mmsi}): unknown group {o.group!r}")
    if len({o.mmsi for o in overrides}) != len(overrides):
        raise ValueError("an MMSI is listed twice in vessel_groups.overrides")
    return VesselGroups(
        tuple(raw["merchant_types"]),
        float(raw["merchant_min_length_m"]),
        dict(raw["by_type"]),
        order,
        overrides,
    )
