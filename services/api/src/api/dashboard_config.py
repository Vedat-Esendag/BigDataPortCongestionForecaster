"""config/dashboard.yaml: the dashboard's fixed choices, the same file Spark reads (M2).

eta_range       the range shown around a distance/speed ETA (served as range_min)
vessel_groups   the group rule; the API applies it only to a vessel without a profile yet,
                every other vessel's group comes from vessel_profiles
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml

MERCHANT = "merchant"
OTHER = "offshore_service"


@dataclass(frozen=True)
class DashboardConfig:
    range_minutes: float
    range_method: str
    range_max_lead_min: float
    merchant_types: tuple[str, ...]
    merchant_min_length_m: float
    by_type: dict[str, str]
    group_order: tuple[str, ...]
    # MMSI -> group, for the vessels classified by hand (vessel_groups.overrides)
    overrides: dict[int, str]

    def range_min(self, method: str | None, minutes_to_arrival: float | None) -> float | None:
        """The ETA range for a row, or None when no range applies."""
        if (
            method == self.range_method
            and minutes_to_arrival is not None
            and minutes_to_arrival <= self.range_max_lead_min
        ):
            return self.range_minutes
        return None

    def group_of(self, ship_type: str | None, length: float | None, mmsi: int | None = None) -> str:
        """spark/common/vessel_groups.group_of, from the same config: the vessels classified by
        hand first, then the rule."""
        if mmsi is not None and mmsi in self.overrides:
            return self.overrides[mmsi]
        if (
            ship_type in self.merchant_types
            and length is not None
            and length >= self.merchant_min_length_m
        ):
            return MERCHANT
        return self.by_type.get(ship_type or "", OTHER)


def load_dashboard_config(path: Path) -> DashboardConfig:
    raw = yaml.safe_load(path.read_text())
    r, g = raw["eta_range"], raw["vessel_groups"]
    return DashboardConfig(
        range_minutes=float(r["minutes"]),
        range_method=str(r["method"]),
        range_max_lead_min=float(r["max_lead_min"]),
        merchant_types=tuple(g["merchant_types"]),
        merchant_min_length_m=float(g["merchant_min_length_m"]),
        by_type=dict(g["by_type"]),
        group_order=tuple(g["order"]),
        overrides={int(o["mmsi"]): str(o["group"]) for o in g.get("overrides") or []},
    )
