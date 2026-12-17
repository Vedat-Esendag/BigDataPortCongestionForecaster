"""How the live ETAs did: every heading_in prediction since the first run, with its arrival (M2).

The method of the M2 ETA report (eta-report.md, 16 Dec 2026), as tested code:

* Input: the runs (eta_runs_by_port), their ships near port (eta_ships_by_run) and their live
  positions (live_positions_by_run), as written by jobs/score_eta.py.
* Actual arrival of a heading_in row (run R, vessel M): the position_ts of M's first in_port
  row in a run after R. No such row: "no arrival seen" (the row is left out of the figures).
* error = actual arrival - ETA, in minutes. Positive: the vessel came in after the ETA.
* Interrupted approach: in a run between R and the arrival run, M is missing or has a status
  other than heading_in (it waited off port, left, or fell out of the feed). These rows count
  as misses in the figures, and are also shown apart.
* Lead (minutes_to_arrival at the prediction): under 30, 30 to 120, over 120.
* Inside the range: the row's method and lead get the dashboard's range
  (config/dashboard.yaml) and |error| is at most its minutes.
* Percentiles are nearest-rank, as in the report.

Plain Python, so it runs in the stats job's driver and in the tests without Spark.
"""

from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Iterable, Sequence
from datetime import datetime, timezone
from itertools import pairwise
from typing import Any

from common.dashboard_config import EtaRange

HEADING_IN = "heading_in"
IN_PORT = "in_port"
LEADS = ("under_30", "30_120", "over_120")
WIDTHS = (5, 10, 13, 15, 20, 30)  # coverage of ETA +- w, for the table on the page
BIN_MIN = 5  # histogram bin width, minutes
BIN_LOW, BIN_HIGH = -30, 45  # errors outside go to the two open-ended bins


def lead_of(minutes_to_arrival: float) -> str:
    if minutes_to_arrival < 30:
        return LEADS[0]
    return LEADS[1] if minutes_to_arrival <= 120 else LEADS[2]


def percentile(values: Sequence[float], p: float) -> float | None:
    """Nearest-rank percentile."""
    s = sorted(values)
    return s[max(0, math.ceil(p / 100 * len(s)) - 1)] if s else None


def median(values: Sequence[float]) -> float | None:
    s, n = sorted(values), len(values)
    if not n:
        return None
    return s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2


def _minutes(a: datetime, b: datetime) -> float:
    return (a - b).total_seconds() / 60


def predictions(
    runs: Iterable[dict], ships: Iterable[dict], live: Iterable[dict], eta_range: EtaRange
) -> list[dict]:
    """One dict per heading_in row, oldest run first, with its arrival and error."""
    run_times = sorted(r["scored_at"] for r in runs)
    by_vessel: dict[int, list[dict]] = defaultdict(list)
    for row in live:
        by_vessel[row["mmsi"]].append(row)
    status_at: dict[int, dict[datetime, str]] = {}
    for mmsi, rows in by_vessel.items():
        rows.sort(key=lambda r: r["scored_at"])
        status_at[mmsi] = {r["scored_at"]: r["status"] for r in rows}

    out = []
    heading = (s for s in ships if s["status"] == HEADING_IN and s.get("eta") is not None)
    for s in sorted(heading, key=lambda s: (s["scored_at"], s["mmsi"])):
        later = (r for r in by_vessel.get(s["mmsi"], []) if r["scored_at"] > s["scored_at"])
        arrived = next((r for r in later if r["status"] == IN_PORT), None)
        mta = s["minutes_to_arrival"]
        row = {
            "scored_at": s["scored_at"],
            "mmsi": s["mmsi"],
            "name": s.get("name"),
            "ship_type": s.get("ship_type"),
            "position_ts": s["position_ts"],
            "distance_nm": s.get("distance_nm"),
            "sog": s.get("sog"),
            "eta": s["eta"],
            "minutes_to_arrival": mta,
            "lead": lead_of(mta),
            "method": s.get("method"),
            "crew_eta": s.get("crew_eta"),
            "crew_eta_passed": (
                s["crew_eta"] <= s["position_ts"] if s.get("crew_eta") is not None else None
            ),
            "range_min": eta_range.minutes if eta_range.applies(s.get("method"), mta) else None,
            "arrival": None,
            "arrival_run": None,
            "error_min": None,
            "crew_error_min": None,
            "interrupted": None,
            "inside_range": None,
        }
        if arrived is not None:
            between = [t for t in run_times if s["scored_at"] < t < arrived["scored_at"]]
            seen = status_at[s["mmsi"]]
            error = _minutes(arrived["position_ts"], s["eta"])
            row |= {
                "arrival": arrived["position_ts"],
                "arrival_run": arrived["scored_at"],
                "error_min": error,
                "crew_error_min": (
                    _minutes(arrived["position_ts"], s["crew_eta"])
                    if s.get("crew_eta") is not None
                    else None
                ),
                "interrupted": any(seen.get(t) != HEADING_IN for t in between),
                "inside_range": (
                    abs(error) <= row["range_min"] if row["range_min"] is not None else None
                ),
            }
        out.append(row)
    return out


def _figures(rows: list[dict]) -> dict:
    errors = [r["error_min"] for r in rows]
    absolute = [abs(e) for e in errors]
    ranged = [r for r in rows if r["inside_range"] is not None]
    return {
        "n": len(rows),
        "vessels": len({r["mmsi"] for r in rows}),
        "median_error_min": median(errors),
        "median_abs_error_min": median(absolute),
        "p70_abs_error_min": percentile(absolute, 70),
        "p90_abs_error_min": percentile(absolute, 90),
        "with_range": len(ranged),
        "inside_range": sum(1 for r in ranged if r["inside_range"]),
    }


def histogram(rows: list[dict]) -> list[dict]:
    """Bins of the error, BIN_MIN wide from BIN_LOW to BIN_HIGH, plus two open-ended bins.

    A bin holds the indexes (into the rows list) of its predictions, so the page can list them.
    """
    edges = list(range(BIN_LOW, BIN_HIGH + 1, BIN_MIN))
    bins = [{"lo": None, "hi": float(BIN_LOW)}]
    bins += [{"lo": float(a), "hi": float(b)} for a, b in pairwise(edges)]
    bins += [{"lo": float(BIN_HIGH), "hi": None}]
    for b in bins:
        b |= {"n": 0, "interrupted": 0, "rows": []}
    for i, r in enumerate(rows):
        e = r["error_min"]
        if e is None:
            continue
        if e < BIN_LOW:
            b = bins[0]
        elif e >= BIN_HIGH:
            b = bins[-1]
        else:
            b = bins[1 + int((e - BIN_LOW) // BIN_MIN)]
        b["n"] += 1
        b["interrupted"] += 1 if r["interrupted"] else 0
        b["rows"].append(i)
    return bins


def summarize(rows: list[dict], eta_range: EtaRange) -> dict:
    """The figures for the page: all, by lead, without interrupted approaches, the coverage of
    fixed widths, and the histogram. `rows` is predictions()' output."""
    arrived = [r for r in rows if r["error_min"] is not None]
    ranged = [r for r in arrived if r["range_min"] is not None]
    return {
        "range": {
            "minutes": eta_range.minutes,
            "method": eta_range.method,
            "max_lead_min": eta_range.max_lead_min,
        },
        "first_run": min((r["scored_at"] for r in rows), default=None),
        "predictions": len(rows),
        "no_arrival_yet": len(rows) - len(arrived),
        "interrupted": sum(1 for r in arrived if r["interrupted"]),
        "methods": {
            m: sum(1 for r in rows if r["method"] == m) for m in ("distance_speed", "model")
        },
        "all": _figures(arrived),
        "clean": _figures([r for r in arrived if not r["interrupted"]]),
        "by_lead": {lead: _figures([r for r in arrived if r["lead"] == lead]) for lead in LEADS},
        "coverage": [
            {
                "minutes": w,
                "n": len(ranged),
                "inside": sum(abs(r["error_min"]) <= w for r in ranged),
            }
            for w in WIDTHS
        ],
        "histogram": histogram(rows),
    }


def jsonable(value: Any) -> Any:
    """Datetimes (naive ones are UTC) -> ISO text ending in Z, recursively."""
    if isinstance(value, datetime):
        aware = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return aware.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    if isinstance(value, dict):
        return {k: jsonable(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [jsonable(v) for v in value]
    return value
