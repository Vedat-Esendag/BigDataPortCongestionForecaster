"""The dashboard draws Spark's harbour zones (M2): the numbers in its zones.ts must be Spark's."""

from __future__ import annotations

import re
from pathlib import Path

from common import esbjerg_r1 as r1

ZONES_TS = Path(__file__).resolve().parents[2] / "services" / "dashboard" / "src" / "zones.ts"


def _box(name: str) -> tuple[float, float, float, float]:
    text = ZONES_TS.read_text()
    m = re.search(
        rf"{name} = {{ latMin: ([\d.]+), lonMin: ([\d.]+), latMax: ([\d.]+), lonMax: ([\d.]+) }}",
        text,
    )
    assert m, f"{name} missing from zones.ts"
    return tuple(float(x) for x in m.groups())


def test_the_map_draws_the_zones_the_analysis_uses():
    assert _box("HARBOUR_ZONE") == r1.PORT_ZONE
    assert _box("NORDBY_ZONE") == r1.NORDBY_ZONE
