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
