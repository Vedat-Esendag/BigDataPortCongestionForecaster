"""How the ETA model is judged (#75): frozen splits, lead bands, baselines and intervals.

The settings live in config/eta_eval.yaml. This module is plain Python and NumPy (no Spark), so
the same numbers come out of the Spark harness (training/evaluate_eta.py) and of the check on the
review's frozen snapshot file (training/check_frozen_snapshots.py).

    bands       lead-time bands by the TRUE minutes to arrival (hindsight): how far out the ship
                really was. Used to report errors, never to choose an answer.
    crew ETA    the crew's broadcast ETA, kept only when it is not in the past and at most
                crew_eta.max_ahead_min ahead (crew_eta_minutes)
    intervals   95 % percentile bootstrap that resamples ships (MMSI), paired: every method is
                scored on the same resampled ships (band_rows)
    tie rule    pick_simplest: among the settings within tie_rel of the lowest validation MAE,
                the simplest one
"""

from __future__ import annotations

import math
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import numpy as np
import yaml

from common.config import config_dir


@dataclass(frozen=True)
class EvalConfig:
    first_arrival_day: str
    last_arrival_day: str
    validation_from: datetime
    test_from: datetime
    backtest_origins: tuple[datetime, ...]
    bands_min: tuple[float, ...]
    crew_max_ahead_min: float
    resamples: int
    seed: int
    level: float
    tie_rel: float
    feature_groups: tuple[str, ...]
    hybrid_cutoffs_min: tuple[float, ...]
    hybrid_gates: tuple[str, ...]
    heading_in_min_closing_kn: float
    fallback_margins: tuple[float, ...]
    # The full-year monthly backtest (monthly_backtest in the config)
    year_first_arrival_day: str
    year_last_arrival_day: str
    test_months: tuple[str, ...]

    def as_dict(self) -> dict:
        """JSON-ready, for the model metadata and the result files."""
        out = {}
        for k, v in self.__dict__.items():
            if isinstance(v, datetime):
                out[k] = v.isoformat()
            elif isinstance(v, tuple):
                out[k] = [x.isoformat() if isinstance(x, datetime) else x for x in v]
            else:
                out[k] = v
        return out


def load_eta_eval(path: Path | None = None) -> EvalConfig:
    path = path or config_dir() / "eta_eval.yaml"
    raw = yaml.safe_load(path.read_text())
    cfg = EvalConfig(
        first_arrival_day=str(raw["data"]["first_arrival_day"]),
        last_arrival_day=str(raw["data"]["last_arrival_day"]),
        validation_from=datetime.fromisoformat(raw["splits"]["validation_from"]),
        test_from=datetime.fromisoformat(raw["splits"]["test_from"]),
        backtest_origins=tuple(datetime.fromisoformat(o) for o in raw["backtest"]["origins"]),
        bands_min=tuple(float(b) for b in raw["bands_min"]),
        crew_max_ahead_min=float(raw["crew_eta"]["max_ahead_min"]),
        resamples=int(raw["bootstrap"]["resamples"]),
        seed=int(raw["bootstrap"]["seed"]),
        level=float(raw["bootstrap"]["level"]),
        tie_rel=float(raw["selection"]["tie_rel"]),
        feature_groups=tuple(raw["selection"]["feature_groups"]),
        hybrid_cutoffs_min=tuple(float(c) for c in raw["selection"]["hybrid_cutoffs_min"]),
        hybrid_gates=tuple(raw["selection"]["hybrid_gates"]),
        heading_in_min_closing_kn=float(raw["selection"]["heading_in_min_closing_kn"]),
        fallback_margins=tuple(float(m) for m in raw["selection"]["fallback_margins"]),
        year_first_arrival_day=str(raw["monthly_backtest"]["first_arrival_day"]),
        year_last_arrival_day=str(raw["monthly_backtest"]["last_arrival_day"]),
        test_months=tuple(str(m) for m in raw["monthly_backtest"]["test_months"]),
    )
    if not cfg.validation_from < cfg.test_from:
        raise ValueError("validation_from must be before test_from")
    if cfg.backtest_origins[-1] != cfg.test_from:
        raise ValueError("the last backtest origin must be test_from (the last fold is the test)")
    if list(cfg.backtest_origins) != sorted(cfg.backtest_origins):
        raise ValueError("backtest origins must be in order")
    if list(cfg.bands_min) != sorted(cfg.bands_min) or cfg.bands_min[0] != 0:
        raise ValueError("bands_min must start at 0 and go up")
    check_test_months(cfg)
    return cfg


def month_start(month: str) -> datetime:
    """'2026-03' -> 2026-03-01 00:00."""
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", month):
        raise ValueError(f"not a YYYY-MM month: {month!r}")
    return datetime(int(month[:4]), int(month[5:]), 1)


def shift_month(month: str, by: int) -> str:
    """The month `by` months after (negative: before) `month`, as YYYY-MM."""
    start = month_start(month)
    k = start.year * 12 + start.month - 1 + by
    return f"{k // 12:04d}-{k % 12 + 1:02d}"


def check_test_months(cfg: EvalConfig) -> None:
    """Test months in order, each with a validation month and some training data before it."""
    months = list(cfg.test_months)
    if not months:
        raise ValueError("monthly_backtest.test_months is empty")
    for m in months:
        month_start(m)
    if months != sorted(set(months)):
        raise ValueError("monthly_backtest.test_months must be in order, each once")
    first = datetime.fromisoformat(cfg.year_first_arrival_day)
    last = datetime.fromisoformat(cfg.year_last_arrival_day)
    if month_start(shift_month(months[0], -1)) <= first:
        raise ValueError(
            f"the first test month {months[0]} leaves no training month before its validation "
            f"month (data from {cfg.year_first_arrival_day})"
        )
    if month_start(months[-1]) > last:
        raise ValueError(
            f"the last test month {months[-1]} starts after {cfg.year_last_arrival_day}"
        )


# ------------------------------------------------------------------------------- bands
def _minutes_label(m: float) -> str:
    if m < 60:
        return f"{m:g} min"
    return f"{m / 60:g} h"


def band_labels(edges: Sequence[float]) -> list[str]:
    """["0-30 min", "30 min-1 h", "1-3 h", ..., "24 h+"] for edges [0, 30, 60, 180, ..., 1440]."""
    out = []
    for lo, hi in zip(edges, [*edges[1:], math.inf], strict=True):
        if math.isinf(hi):
            out.append(f"{_minutes_label(lo)}+")
        elif hi < 60:
            out.append(f"{lo:g}-{_minutes_label(hi)}")
        elif lo >= 60:
            out.append(f"{lo / 60:g}-{_minutes_label(hi)}")
        else:
            out.append(f"{_minutes_label(lo)}-{_minutes_label(hi)}")
    return out


def band_index(minutes: np.ndarray, edges: Sequence[float]) -> np.ndarray:
    """The band of each true lead (index into edges), -1 below the first edge or for NaN."""
    m = np.asarray(minutes, dtype=float)
    idx = np.searchsorted(np.asarray(edges, dtype=float), m, side="right") - 1
    return np.where(np.isnan(m) | (m < edges[0]), -1, idx)


def horizon_mask(truth: np.ndarray, hours: float, spread: float = 0.25) -> np.ndarray:
    """eta_planning.horizon_hours on arrays: h*60*(1-spread) <= truth < h*60*(1+spread)."""
    t = np.asarray(truth, dtype=float)
    return (t >= hours * 60 * (1 - spread)) & (t < hours * 60 * (1 + spread))


# ---------------------------------------------------------------------------- baselines
def crew_eta_minutes(broadcast_minutes: np.ndarray, max_ahead_min: float) -> np.ndarray:
    """The crew's ETA as minutes to arrival, NaN unless 0 <= it <= max_ahead_min.

    broadcast_minutes is eta_dataset's broadcast_minutes_to_arrival: the last ETA the ship had
    sent, minus the snapshot time. Below 0 the ETA has already passed; far above, it is stale
    (DMA dates some old ETAs into the next year).
    """
    b = np.asarray(broadcast_minutes, dtype=float)
    return np.where((b >= 0) & (b <= max_ahead_min), b, np.nan)


# ---------------------------------------------------------------------------- tie rule
def pick_simplest(
    trials: Sequence[Mapping],
    mae: Callable[[Mapping], float],
    complexity: Callable[[Mapping], tuple],
    tie_rel: float,
) -> Mapping:
    """The simplest trial whose MAE is within tie_rel of the lowest (ties on MAE: the lower)."""
    if not trials:
        raise ValueError("no trials")
    best = min(mae(t) for t in trials)
    close = [t for t in trials if mae(t) <= best * (1 + tie_rel)]
    return min(close, key=lambda t: (complexity(t), mae(t)))


# ---------------------------------------------------------------------------- bootstrap
def _weighted_median(sorted_values: np.ndarray, sorted_weights: np.ndarray) -> float:
    """np.median of the values repeated by their (integer) weights, without repeating them."""
    cw = np.cumsum(sorted_weights)
    total = int(cw[-1])
    if total == 0:
        return math.nan
    lo = sorted_values[np.searchsorted(cw, (total - 1) // 2, side="right")]
    hi = sorted_values[np.searchsorted(cw, total // 2, side="right")]
    return float((lo + hi) / 2)


@dataclass(frozen=True)
class Stat:
    n: int  # snapshots
    arrivals: int
    ships: int
    median: float
    median_lo: float
    median_hi: float
    mean: float
    mean_lo: float
    mean_hi: float


def ship_bootstrap(
    errors: Mapping[str, np.ndarray],
    ships: np.ndarray,
    arrivals: np.ndarray,
    resamples: int,
    seed: int,
    level: float = 0.95,
) -> dict[str, Stat]:
    """Median and mean absolute error per method, with paired ship-level bootstrap intervals.

    errors: method -> |prediction - truth| per row, NaN where the method has no answer (the crew
    ETA outside its window). ships, arrivals: the ship and arrival id of each row. Every
    resample draws ships with replacement and weighs each row by how often its ship was drawn;
    all methods use the same draws.
    """
    ship_ids, ship_of_row = np.unique(np.asarray(ships), return_inverse=True)
    n_ships = len(ship_ids)
    rng = np.random.default_rng(seed)
    tail = (1 - level) / 2
    out: dict[str, Stat] = {}
    draws = (
        [
            np.bincount(rng.integers(0, n_ships, n_ships), minlength=n_ships)
            for _ in range(resamples)
        ]
        if n_ships
        else []
    )
    for name, err in errors.items():
        e = np.asarray(err, dtype=float)
        ok = ~np.isnan(e)
        if not ok.any():
            out[name] = Stat(0, 0, 0, *([math.nan] * 6))
            continue
        e_ok, s_ok = e[ok], ship_of_row[ok]
        order = np.argsort(e_ok, kind="stable")
        e_sorted, s_sorted = e_ok[order], s_ok[order]
        medians, means = [], []
        for counts in draws:
            w = counts[s_sorted]
            total = w.sum()
            if total == 0:
                continue
            medians.append(_weighted_median(e_sorted, w))
            means.append(float((e_sorted * w).sum() / total))
        q = [tail, 1 - tail]
        mlo, mhi = np.quantile(medians, q) if medians else (math.nan, math.nan)
        alo, ahi = np.quantile(means, q) if means else (math.nan, math.nan)
        out[name] = Stat(
            n=int(ok.sum()),
            arrivals=len(np.unique(np.asarray(arrivals)[ok])),
            ships=len(np.unique(s_ok)),
            median=float(np.median(e_ok)),
            median_lo=float(mlo),
            median_hi=float(mhi),
            mean=float(np.mean(e_ok)),
            mean_lo=float(alo),
            mean_hi=float(ahi),
        )
    return out


def band_rows(
    truth: np.ndarray,
    predictions: Mapping[str, np.ndarray],
    ships: np.ndarray,
    arrivals: np.ndarray,
    cfg: EvalConfig,
    edges: Sequence[float] | None = None,
    only: np.ndarray | None = None,
) -> list[dict]:
    """One row per band (and "all"): Stat of every method on the band's rows.

    predictions: method -> predicted minutes to arrival (NaN = no answer on that row).
    only: an optional row mask applied first (for example the rows with a valid crew ETA).
    """
    edges = list(edges if edges is not None else cfg.bands_min)
    t = np.asarray(truth, dtype=float)
    keep = np.ones(len(t), bool) if only is None else np.asarray(only, bool)
    band = band_index(t, edges)
    labels = band_labels(edges)
    ships, arrivals = np.asarray(ships), np.asarray(arrivals)
    rows = []
    for k, label in [*enumerate(labels), (None, "all")]:
        sel = keep & (band >= 0 if k is None else band == k)
        errs = {m: np.abs(np.asarray(p, dtype=float)[sel] - t[sel]) for m, p in predictions.items()}
        stats = ship_bootstrap(errs, ships[sel], arrivals[sel], cfg.resamples, cfg.seed, cfg.level)
        rows.append({"band": label, **{m: s.__dict__ for m, s in stats.items()}})
    return rows


# ---------------------------------------------------------------------------- markdown
def fmt_ci(point: float, lo: float, hi: float) -> str:
    if math.isnan(point):
        return "n/a"
    return f"{point:,.0f} [{lo:,.0f}, {hi:,.0f}]"


def markdown_table(rows: list[dict], methods: Sequence[tuple[str, str]]) -> str:
    """Band | n per method | median [CI] · mean [CI] per method. methods: (key, column title)."""
    head = ["Band (true lead)", "Snapshots / arrivals / ships"]
    head += [f"{title}: median · mean" for _, title in methods]
    lines = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    first = methods[0][0]
    for r in rows:
        f = r[first]
        cells = [r["band"], f"{f['n']:,} / {f['arrivals']:,} / {f['ships']:,}"]
        for key, _ in methods:
            s = r[key]
            if s["n"] == 0:
                cells.append("n/a")
                continue
            cell = (
                f"{fmt_ci(s['median'], s['median_lo'], s['median_hi'])} · "
                f"{fmt_ci(s['mean'], s['mean_lo'], s['mean_hi'])}"
            )
            if s["n"] != f["n"]:
                cell += f" (n {s['n']:,} / {s['arrivals']:,} / {s['ships']:,})"
            cells.append(cell)
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)
