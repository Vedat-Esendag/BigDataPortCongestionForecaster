"""ETA evaluation harness (#75): frozen splits, choices on validation, one test score, backtest.

Input:  an ETA training table (jobs/build_eta_dataset.py, common.eta_dataset.OUTPUT_COLUMNS)
Config: config/eta_eval.yaml (splits, bands, crew-ETA window, bootstrap, tie rule)
Output: --out-dir (default docs/eta/results): selection.json/.md, test.json/.md, backtest.md

Two stages, run in this order:

    select  Trains on the train split and scores the validation split only. Picks the feature
            groups (destination, weather) and the tree setting (train_eta.TUNING_GRID) by the
            tie rule: the simplest setting within 1 % of the lowest validation MAE. Then, with
            that model, the hybrid cutoff (#76: distance / speed below it, the model above) and
            whether a fallback margin helps (cells fitted on the first half of the validation
            arrivals, judged on the second half). Writes selection.json; nothing here reads
            the test split.
    test    Reads selection.json, refits that setting on train + validation and scores the test
            split ONCE: it refuses to run when test.json already exists (--rerun only to
            reproduce the committed numbers). Then the rolling-origin backtest
            (config backtest.origins, expanding window, the same setting) and the final model,
            saved with the splits and the choices in its metadata.

            With --other-input the test stage also runs on a table that is not the one
            selection.json was made on (the same days rebuilt elsewhere, #77: the school Job
            job-train-eta.yaml). It applies the committed choices unchanged, records both
            fingerprints, writes its files to an --out-dir other than docs/eta/results and saves
            them next to the model (<model>/evaluation), so a check never touches the
            committed results.

Fixed, not tuned: the label (minutes_to_arrival), the target ("residual": the trees learn the
correction to distance / speed, as in the #64 and PR #65 models) and the loss (squared).

Every method is scored on the same snapshots: the model, distance / speed, and the crew ETA
(only "not passed and at most 72 h ahead", so it has fewer rows; its n is shown). Bands are by
the true minutes to arrival; intervals resample ships (common.eta_eval).

Run: make eta-select ETA_INPUT=<table>  then  make eta-test ETA_INPUT=<table>
"""

from __future__ import annotations

import argparse
import hashlib
import itertools
import json
import logging
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from common import eta_dataset as eta
from common import eta_eval as ev
from common import eta_planning as plan
from common import weather as wx
from training import train_eta as TE

log = logging.getLogger("evaluate_eta")

LABEL = "minutes_to_arrival"
TARGET = "residual"
REPO = Path(__file__).resolve().parents[2]
DEFAULT_OUT = REPO / "docs" / "eta" / "results"
TS_FMT = "yyyy-MM-dd'T'HH:mm:ss"
# Columns of the result tables: (key, title)
METHODS = [
    ("hybrid", "Hybrid"),
    ("model", "Model"),
    ("distance_speed", "Distance ÷ speed"),
    ("crew_eta", "Crew ETA ≤ 72 h"),
]


# ------------------------------------------------------------------------------ data
def load_table(spark: SparkSession, path: str, cfg: ev.EvalConfig) -> DataFrame:
    """Snapshots of arrivals on the configured days, with a label."""
    return TE.load_training_data(spark, cfg.first_arrival_day, cfg.last_arrival_day, LABEL, path)


def _ts(value: datetime) -> Column:
    return F.lit(value.isoformat(sep=" ")).cast("timestamp")


def between(df: DataFrame, start: datetime | None, end: datetime | None) -> DataFrame:
    """Rows whose arrival is in [start, end); None means open on that side."""
    cond = F.lit(True)
    if start is not None:
        cond = cond & (F.col("arrival") >= _ts(start))
    if end is not None:
        cond = cond & (F.col("arrival") < _ts(end))
    return df.where(cond)


def frozen_splits(df: DataFrame, cfg: ev.EvalConfig) -> tuple[DataFrame, DataFrame, DataFrame]:
    """(train, validation, test) by arrival time, at the configured boundaries."""
    return (
        between(df, None, cfg.validation_from),
        between(df, cfg.validation_from, cfg.test_from),
        between(df, cfg.test_from, None),
    )


def backtest_folds(cfg: ev.EvalConfig) -> list[tuple[datetime, datetime | None]]:
    """(origin, end) per fold: train on arrivals before origin, score [origin, end)."""
    ends = [*cfg.backtest_origins[1:], None]
    return list(zip(cfg.backtest_origins, ends, strict=True))


def describe(df: DataFrame) -> dict:
    sources = [
        F.sort_array(F.collect_set(name)).alias(name)
        for name in ("position_sources", "visit_sources")
        if name in df.columns
    ]
    r = df.agg(
        *sources,
        F.count("*").alias("snapshots"),
        F.count_distinct("mmsi", "arrival").alias("arrivals"),
        F.count_distinct("mmsi").alias("ships"),
        F.date_format(F.min("arrival"), TS_FMT).alias("first_arrival"),
        F.date_format(F.max("arrival"), TS_FMT).alias("last_arrival"),
    ).first()
    return r.asDict()


def _git(*args: str) -> str:
    cmd = ["git", "-C", str(REPO), *args]
    return subprocess.run(cmd, capture_output=True, text=True, check=True).stdout


def build_info() -> dict:
    """The code and image a model was made with: GIT_SHA and SPARK_IMAGE in the image and the
    school Job, else the checkout's commit ("-dirty" with uncommitted changes)."""
    sha = os.environ.get("GIT_SHA")
    if not sha:
        try:
            sha = _git("rev-parse", "HEAD").strip()
            sha += "-dirty" if _git("status", "--porcelain").strip() else ""
        except (OSError, subprocess.CalledProcessError):
            sha = None
    return {"git_sha": sha, "image": os.environ.get("SPARK_IMAGE")}


def keys_sha256(df: DataFrame) -> str:
    """SHA-256 of the sorted (mmsi, arrival, snapshot_ts) keys: which rows were used."""
    keys = df.select(
        F.concat_ws(
            ",",
            F.col("mmsi").cast("string"),
            F.date_format("arrival", TS_FMT),
            F.date_format("snapshot_ts", TS_FMT),
        ).alias("k")
    )
    lines = sorted(r.k for r in keys.collect())
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()


# -------------------------------------------------------------------------- features
def feature_options(train: DataFrame, cfg: ev.EvalConfig) -> tuple[list[dict], dict]:
    """Every on/off combination of the optional feature groups that have values in train.

    Returns (options, skipped): option = {groups, numeric, categorical}; skipped = group ->
    why it was not tried.
    """
    base_cat = [c for c in eta.CATEGORICAL_FEATURES if c != "destination"]
    groups: dict[str, dict] = {}
    skipped: dict[str, str] = {}
    for g in cfg.feature_groups:
        if g == "destination":
            cols, kind = ["destination"], "categorical"
        elif g == "weather":
            cols, kind = list(wx.WEATHER_FEATURES), "numeric"
        else:
            raise ValueError(f"unknown feature group {g!r}")
        missing = [c for c in cols if c not in train.columns]
        if missing:
            skipped[g] = f"columns missing from the table: {missing}"
            continue
        counts = train.agg(*[F.count(c).alias(c) for c in cols]).first().asDict()
        if not any(counts.values()):
            skipped[g] = "no values in the training rows"
            continue
        groups[g] = {"cols": cols, "kind": kind}
    base_num = TE.usable_numeric_features(train, eta.NUMERIC_FEATURES)
    options = []
    for k in range(len(groups) + 1):
        for combo in itertools.combinations(groups, k):
            numeric = base_num + [
                c for g in combo if groups[g]["kind"] == "numeric" for c in groups[g]["cols"]
            ]
            categorical = base_cat + [
                c for g in combo if groups[g]["kind"] == "categorical" for c in groups[g]["cols"]
            ]
            options.append({"groups": list(combo), "numeric": numeric, "categorical": categorical})
    return options, skipped


def fit(train: DataFrame, setting: dict, features: dict):
    return TE.fit_model(
        train,
        LABEL,
        features["numeric"],
        categorical=features["categorical"],
        target=TARGET,
        max_depth=setting["max_depth"],
        max_iter=setting["max_iter"],
        weighted=setting["weighted"],
    )


def scored_minutes(model, df: DataFrame) -> DataFrame:
    """The model alone (no near-port switch): predicted_minutes on every row."""
    return TE.in_minutes(TE.predict(model, df, TARGET, switch=False), LABEL)


def trial_complexity(t: dict) -> tuple:
    return (len(t["groups"]), *TE.setting_complexity(t["setting"]))


GATES = ("plain", "heading_in")


def gate_closing_kn(gate: str, cfg_or_kn) -> float | None:
    """The minimum closing speed of a gate (None for the plain gate)."""
    if gate not in GATES:
        raise ValueError(f"unknown hybrid gate {gate!r}")
    if gate == "plain":
        return None
    return float(getattr(cfg_or_kn, "heading_in_min_closing_kn", cfg_or_kn))


def choose_cutoff(scored_val: DataFrame, cfg: ev.EvalConfig) -> dict:
    """Validation MAE of the hybrid for every gate and cutoff (one pass); the tie rule picks.

    Cutoff 0 is the model alone, the same for every gate, so it is tried once (gate "plain").
    """
    combos = [("plain", 0.0)] if 0 in cfg.hybrid_cutoffs_min else []
    combos += [(g, c) for g in cfg.hybrid_gates for c in cfg.hybrid_cutoffs_min if c > 0]

    def gated(g: str, c: float) -> Column:
        return TE.hybrid_answer(c, gate_closing_kn(g, cfg))

    row = scored_val.agg(
        *[
            F.avg(F.abs(gated(g, c) - F.col(plan.TRUTH))).alias(f"mae_{i}")
            for i, (g, c) in enumerate(combos)
        ],
        *[
            F.avg((gated(g, c) != F.col(plan.PREDICTED)).cast("double")).alias(f"share_{i}")
            for i, (g, c) in enumerate(combos)
        ],
    ).first()
    trials = [
        {
            "gate": g,
            "cutoff_min": c,
            "mae": row[f"mae_{i}"],
            "share_distance_speed": row[f"share_{i}"] or 0.0,
        }
        for i, (g, c) in enumerate(combos)
    ]
    rank = {g: k for k, g in enumerate(GATES)}
    # The best on validation; an exact tie goes to the smaller cutoff, then the plain gate.
    chosen = min(trials, key=lambda t: (t["mae"], t["cutoff_min"], rank[t["gate"]]))
    # What the first test scoring used (smallest cutoff within tie_rel), kept for the record.
    first_rule = ev.pick_simplest(
        trials, lambda t: t["mae"], lambda t: (t["cutoff_min"], rank[t["gate"]]), cfg.tie_rel
    )
    return {
        "rule": "distance / speed (capped) when its own prediction is below cutoff_min "
        "(gate heading_in: and the ship closes on the port at min_closing_kn or more), "
        "else the model",
        "chosen_on": "validation split, lowest mean absolute error (an exact tie: the smaller "
        "cutoff, then the plain gate); the 1 % tie rule does not apply to the cutoff",
        "first_scoring_rule": {
            "rule": "smallest cutoff within tie_rel of the lowest validation MAE",
            "gate": first_rule["gate"],
            "min_closing_kn": gate_closing_kn(first_rule["gate"], cfg),
            "cutoff_min": first_rule["cutoff_min"],
            "validation_mae": first_rule["mae"],
        },
        "trials": trials,
        "lowest_validation_mae": min(t["mae"] for t in trials),
        "gate": chosen["gate"],
        "min_closing_kn": gate_closing_kn(chosen["gate"], cfg),
        "cutoff_min": chosen["cutoff_min"],
        "validation_mae": chosen["mae"],
    }


def choose_fallback(scored_val: DataFrame, hybrid: dict, cfg: ev.EvalConfig) -> dict:
    """Does a fallback margin help on top of the hybrid? Cells fitted on the first half of the
    validation arrivals, judged on the second half; then refitted on all of validation."""
    cut, kn = hybrid["cutoff_min"], hybrid["min_closing_kn"]
    first, second, half_from = eta.time_split(scored_val, 0.5)
    first, second = TE.with_hybrid(first, cut, kn), TE.with_hybrid(second, cut, kn)
    trials = [{"margin": None, "cells": [], "mae_second_half": TE.mae_min(second)}]
    for m in cfg.fallback_margins:
        cells = TE.fit_fallbacks(first, m)
        trials.append(
            {
                "margin": m,
                "cells": cells,
                "mae_second_half": TE.mae_min(TE.with_fallbacks(second, cells)),
            }
        )
    order = sorted(cfg.fallback_margins)  # the stricter (smaller) margin takes fewer cells
    chosen = ev.pick_simplest(
        trials,
        lambda t: t["mae_second_half"],
        lambda t: (0,) if t["margin"] is None else (1 + order.index(t["margin"]),),
        cfg.tie_rel,
    )
    cells = (
        []
        if chosen["margin"] is None
        else TE.fit_fallbacks(TE.with_hybrid(scored_val, cut, kn), chosen["margin"])
    )
    return {
        "chosen_on": "cells fitted on validation arrivals before second_half_from, judged on "
        "the ones from it; tie rule (none, then the stricter margin)",
        "second_half_from": str(half_from),
        "trials": trials,
        "lowest_mae_second_half": min(t["mae_second_half"] for t in trials),
        "margin": chosen["margin"],
        "cells": cells,
    }


def validation_methods(sel: dict) -> list[tuple[str, str]]:
    h, f = sel["hybrid"], sel["hybrid"]["first_scoring_rule"]
    return [
        ("model", "Model alone"),
        ("hybrid_first", f"Hybrid {f['gate']} {f['cutoff_min']:g} min (first scoring)"),
        ("hybrid", f"Hybrid {h['gate']} {h['cutoff_min']:g} min (chosen)"),
        ("distance_speed", "Distance ÷ speed"),
    ]


def validation_bands(scored_val: DataFrame, sel: dict, cfg: ev.EvalConfig) -> list[dict]:
    """Per-band errors on validation: model alone, both hybrids, distance / speed."""
    f = sel["hybrid"]["first_scoring_rule"]
    df = scored_val.withColumn(
        "hybrid_first", TE.hybrid_answer(f["cutoff_min"], f["min_closing_kn"])
    )
    df = final_answer(df, sel)
    cols = {
        "hybrid": F.col(plan.PREDICTED),
        "hybrid_first": F.col("hybrid_first"),
        "model": F.col("model_minutes"),
        "distance_speed": F.col("distance_speed_minutes"),
    }
    data = collect(df, cols)
    preds = {k: data[k] for k, _ in validation_methods(sel)}
    return ev.band_rows(data["truth"], preds, data["mmsi"], data["arrival_id"], cfg)


def final_answer(scored: DataFrame, sel: dict) -> DataFrame:
    """model_minutes (the model alone) and predicted_minutes (the hybrid, plus any fallback)."""
    out = scored.withColumn("model_minutes", F.col(plan.PREDICTED))
    out = TE.with_hybrid(out, sel["hybrid"]["cutoff_min"], sel["hybrid"]["min_closing_kn"])
    return TE.with_fallbacks(out, sel["fallback"]["cells"])


# --------------------------------------------------------------------------- scoring
def answers(selection: dict) -> dict[str, Column]:
    """The prediction columns scored in the tables, from a scored frame."""
    return {
        "hybrid": F.col(plan.PREDICTED),
        "model": F.col("model_minutes"),
        "distance_speed": F.col("distance_speed_minutes"),
        "crew_raw": F.col("broadcast_minutes_to_arrival"),
    }


def collect(scored: DataFrame, cols: dict[str, Column]) -> dict[str, np.ndarray]:
    """The rows the tables need, on the driver (a few thousand per split)."""
    rows = scored.select(
        F.col("mmsi").cast("string").alias("mmsi"),
        F.concat_ws("|", F.col("mmsi").cast("string"), F.date_format("arrival", TS_FMT)).alias(
            "arrival_id"
        ),
        F.col(plan.TRUTH).alias("truth"),
        *[c.cast("double").alias(n) for n, c in cols.items()],
    ).collect()
    out: dict[str, np.ndarray] = {
        "mmsi": np.array([r.mmsi for r in rows], dtype=object),
        "arrival_id": np.array([r.arrival_id for r in rows], dtype=object),
        "truth": np.array([r.truth for r in rows], dtype=float),
    }
    for n in cols:
        out[n] = np.array([np.nan if r[n] is None else r[n] for r in rows], dtype=float)
    return out


def predictions(data: dict[str, np.ndarray], cfg: ev.EvalConfig, keys: list[str]) -> dict:
    preds = {k: data[k] for k in keys if k != "crew_eta"}
    preds["crew_eta"] = ev.crew_eta_minutes(data["crew_raw"], cfg.crew_max_ahead_min)
    return {k: preds[k] for k in keys}


def tables(data: dict, cfg: ev.EvalConfig, keys: list[str]) -> dict:
    """All rows, and the rows with a valid crew ETA (every method on the same rows)."""
    preds = predictions(data, cfg, keys)
    crew_ok = ~np.isnan(preds["crew_eta"])
    args = (data["truth"], preds, data["mmsi"], data["arrival_id"], cfg)
    return {
        "all_rows": ev.band_rows(*args),
        "crew_rows": ev.band_rows(*args, only=crew_ok),
    }


# ---------------------------------------------------------------------------- stages
def stage_select(spark: SparkSession, args, cfg: ev.EvalConfig) -> dict:
    data = load_table(spark, args.input, cfg)
    train, validation, _ = frozen_splits(data, cfg)
    train, validation = train.cache(), validation.cache()
    options, skipped = feature_options(train, cfg)
    for g, why in skipped.items():
        log.info("feature group %s not tried: %s", g, why)

    trials, models = [], []
    for features in options:
        for setting in TE.TUNING_GRID:
            model = fit(train, setting, features)
            mae = TE.mae_min(scored_minutes(model, validation))
            trials.append({"groups": features["groups"], "setting": setting, "mae": mae})
            models.append((model, features))
            log.info("trial %s", trials[-1])
    chosen = ev.pick_simplest(trials, lambda t: t["mae"], trial_complexity, cfg.tie_rel)
    k = trials.index(chosen)
    model, features = models[k]
    scored_val = scored_minutes(model, validation).cache()
    hybrid = choose_cutoff(scored_val, cfg)
    fallback = choose_fallback(scored_val, hybrid, cfg)

    selection = {
        "stage": "select",
        "created": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "input": {
            "label": args.input_label or args.input,
            "rows_sha256": keys_sha256(data),
            **describe(data),
        },
        "config": cfg.as_dict(),
        "fixed": {"label": LABEL, "target": TARGET, "loss": "squared", "near_port_switch": False},
        "splits": {"train": describe(train), "validation": describe(validation)},
        "feature_groups_skipped": skipped,
        "trials": trials,
        "lowest_validation_mae": min(t["mae"] for t in trials),
        "chosen": {
            "groups": chosen["groups"],
            "setting": chosen["setting"],
            "validation_mae": chosen["mae"],
            "numeric": features["numeric"],
            "categorical": features["categorical"],
        },
        "hybrid": hybrid,
        "fallback": fallback,
    }
    selection["validation_bands"] = validation_bands(scored_val, selection, cfg)
    return selection


def score_fold(train: DataFrame, test: DataFrame, chosen: dict, keys: list[str], sel: dict):
    model = fit(train, chosen["setting"], chosen)
    scored = final_answer(scored_minutes(model, test), sel)
    return model, collect(scored, answers(sel))


def stage_test(spark: SparkSession, args, cfg: ev.EvalConfig, sel: dict) -> dict:
    data = load_table(spark, args.input, cfg)
    rows_sha256 = keys_sha256(data)
    same_input = rows_sha256 == sel["input"]["rows_sha256"]
    if not same_input and not args.other_input:
        raise SystemExit("the input is not the table selection.json was made on")
    the_input = {
        "path": args.input,
        "label": args.input_label or args.input,
        "rows_sha256": rows_sha256,
        "same_as_selection_input": same_input,
        **describe(data),
    }
    chosen = sel["chosen"]
    keys = [k for k, _ in METHODS]
    _, _, test = frozen_splits(data, cfg)
    train_val = between(data, None, cfg.test_from).cache()
    model, test_rows = score_fold(train_val, test, chosen, keys, sel)
    result = {
        "stage": "test",
        "created": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "input": the_input,
        "selection_input": sel["input"],
        "build": build_info(),
        "trained_on": describe(train_val),
        "test": describe(test),
        **tables(test_rows, cfg, keys),
    }

    folds = []
    for origin, end in backtest_folds(cfg):
        fold_train = between(data, None, origin)
        fold_test = between(data, origin, end)
        if origin == cfg.test_from:
            rows = test_rows  # the last fold is the test split: scored once, above
        else:
            _, rows = score_fold(fold_train, fold_test, chosen, keys, sel)
        folds.append(
            {
                "origin": origin.isoformat(),
                "end": end.isoformat() if end else None,
                "trained_on": describe(fold_train),
                "overlaps_validation": bool(
                    origin < cfg.test_from and (end is None or end > cfg.validation_from)
                ),
                "rows": rows,
            }
        )
    pooled = {k: np.concatenate([f["rows"][k] for f in folds]) for k in test_rows}
    result["backtest"] = {
        "folds": [
            {**{k: v for k, v in f.items() if k != "rows"}, **tables(f["rows"], cfg, keys)}
            for f in folds
        ],
        "pooled": tables(pooled, cfg, keys),
    }

    metadata = {
        "label": LABEL,
        "target": TARGET,
        "numeric_features": chosen["numeric"],
        "categorical_features": chosen["categorical"],
        "tree_settings": chosen["setting"],
        # the hybrid (#76): distance / speed below the cutoff, the model above; how it was chosen
        "hybrid": {
            "cutoff_min": sel["hybrid"]["cutoff_min"],
            "gate": sel["hybrid"]["gate"],
            "min_closing_kn": sel["hybrid"]["min_closing_kn"],
            "rule": sel["hybrid"]["rule"],
            "chosen_on": sel["hybrid"]["chosen_on"],
            "validation_trials": sel["hybrid"]["trials"],
        },
        "fallbacks": sel["fallback"]["cells"],
        "fallback_margin": sel["fallback"]["margin"],
        # the code and image (#77), the table it was trained from and the one the choices were
        # made on (the same table, unless --other-input), and its own data range
        "build": result["build"],
        "input": the_input,
        "selection_input": sel["input"],
        "trained_on": result["trained_on"],
        # the frozen boundaries (config/eta_eval.yaml) and how every choice was made
        "splits": {
            "validation_from": cfg.validation_from.isoformat(),
            "test_from": cfg.test_from.isoformat(),
            "backtest_origins": [o.isoformat() for o in cfg.backtest_origins],
            "final_model_trained_on": "every arrival before test_from (train + validation)",
        },
        "selection": {k: v for k, v in sel.items() if k not in ("config",)},
        "evaluation_config": cfg.as_dict(),
    }
    if args.model_root:
        evaluation = json.dumps({**result, "model_metadata": metadata}, default=str)
        path = TE.save_model(
            spark,
            model,
            metadata,
            args.model_root,
            datetime.now(timezone.utc),
            texts={"evaluation": evaluation},
        )
        result["model_path"] = path
        log.info("saved the final model to %s", path)
    result["model_metadata"] = metadata
    return result


# ---------------------------------------------------------------------------- output
def _json(obj, path: Path) -> None:
    path.write_text(json.dumps(obj, indent=2, default=str) + "\n")


def selection_markdown(sel: dict) -> str:
    lines = [
        "# ETA selection on the validation split",
        "",
        "Generated by `spark/training/evaluate_eta.py select`; do not edit by hand.",
        "",
        f"- Input: {sel['input']['label']}: {sel['input']['snapshots']:,} snapshots, "
        f"{sel['input']['arrivals']:,} arrivals, {sel['input']['ships']:,} ships, "
        f"arrivals {sel['input']['first_arrival']} to {sel['input']['last_arrival']} "
        f"(rows SHA-256 `{sel['input']['rows_sha256'][:16]}…`)",
    ]
    for name in ("train", "validation"):
        s = sel["splits"][name]
        lines.append(
            f"- {name.capitalize()}: {s['snapshots']:,} snapshots, {s['arrivals']:,} arrivals, "
            f"{s['ships']:,} ships, arrivals {s['first_arrival']} to {s['last_arrival']}"
        )
    for g, why in sel["feature_groups_skipped"].items():
        lines.append(f"- Feature group `{g}` not tried: {why}")
    lines += [
        f"- Tie rule: the simplest setting within {sel['config']['tie_rel']:.0%} of the lowest "
        "validation MAE (fewer feature groups, then fewer trees x depth, then unweighted)",
        "",
        "## Model settings (the model alone, validation MAE in minutes)",
        "",
        "| Feature groups | Depth | Trees | Lead weighting | Validation MAE | Within tie "
        "| Chosen |",
        "|---|---|---|---|---|---|---|",
    ]
    best = sel["lowest_validation_mae"]
    tie = sel["config"]["tie_rel"]
    for t in sel["trials"]:
        s = t["setting"]
        is_chosen = t["groups"] == sel["chosen"]["groups"] and s == sel["chosen"]["setting"]
        lines.append(
            f"| {', '.join(t['groups']) or 'none'} | {s['max_depth']} | {s['max_iter']} | "
            f"{'yes' if s['weighted'] else 'no'} | {t['mae']:,.1f} | "
            f"{'yes' if t['mae'] <= best * (1 + sel['config']['tie_rel']) else 'no'} | "
            f"{'**yes**' if is_chosen else ''} |"
        )
    h = sel["hybrid"]
    lines += [
        "",
        "## Hybrid cutoff (#76), with the chosen model",
        "",
        "Distance ÷ speed answers when its own prediction is below the cutoff; the model answers "
        "the rest. Cutoff 0 is the model alone. Gate `heading_in` also needs the ship to close "
        f"on the port at {sel['config']['heading_in_min_closing_kn']:g} kn or more; it was "
        "added after the first validation run (config/eta_eval.yaml), before any test score.",
        "",
        "The chosen cutoff is the best on validation (lowest MAE). The first test scoring took "
        f'the smallest cutoff within {tie:.0%} of the best instead (column "First scoring"); '
        'that was an interpretation of the tie rule, which doesn\'t define "simpler" for a '
        "cutoff (config/eta_eval.yaml).",
        "",
        "| Gate | Cutoff (min) | Validation rows answered by distance ÷ speed | Validation MAE "
        f"| Within {tie:.0%} of best | First scoring | Chosen |",
        "|---|---|---|---|---|---|---|",
    ]
    first = h["first_scoring_rule"]
    for t in h["trials"]:
        is_chosen = t["cutoff_min"] == h["cutoff_min"] and t["gate"] == h["gate"]
        was_first = t["cutoff_min"] == first["cutoff_min"] and t["gate"] == first["gate"]
        lines.append(
            f"| {t['gate'] if t['cutoff_min'] else 'none (model alone)'} | {t['cutoff_min']:g} | "
            f"{t['share_distance_speed']:.1%} | {t['mae']:,.1f} | "
            f"{'yes' if t['mae'] <= h['lowest_validation_mae'] * (1 + tie) else 'no'} | "
            f"{'yes' if was_first else ''} | {'**yes**' if is_chosen else ''} |"
        )
    fb = sel["fallback"]
    lines += [
        "",
        "## Fallback margin, on top of the hybrid",
        "",
        f"Cells fitted on the validation arrivals before {fb['second_half_from']}, "
        "judged on the ones from then on.",
        "",
        "| Margin | Cells | MAE, second half of validation | Within tie | Chosen |",
        "|---|---|---|---|---|",
    ]
    for t in fb["trials"]:
        cells = ", ".join(f"{c['group']} {c['band']}" for c in t["cells"]) or "none"
        lines.append(
            f"| {'none' if t['margin'] is None else t['margin']} | {cells} | "
            f"{t['mae_second_half']:,.1f} | "
            f"{'yes' if t['mae_second_half'] <= fb['lowest_mae_second_half'] * (1 + tie) else 'no'}"
            f" | {'**yes**' if t['margin'] == fb['margin'] else ''} |"
        )
    lines += [
        "",
        "## Validation per band (true lead)",
        "",
        "The chosen model on the validation split, with the chosen hybrid (and fallback, if "
        'any), the first scoring\'s hybrid and distance ÷ speed, on the same rows. The "all" '
        "row's mean is the overall validation MAE: it barely moves between the hybrids, while "
        "the near-port bands change a lot. Minutes off, median [95 % CI] · mean [95 % CI], "
        "intervals resampling ships.",
        "",
        ev.markdown_table(sel["validation_bands"], validation_methods(sel)),
    ]
    return "\n".join(lines) + "\n"


def results_markdown(res: dict, methods: list[tuple[str, str]]) -> tuple[str, str]:
    """(test.md, backtest.md)."""
    t = res["test"]
    test = [
        "# ETA test results",
        "",
        "Generated by `spark/training/evaluate_eta.py test`; do not edit by hand. The test split "
        "is scored once per final setting, chosen on validation (selection.md). This is the "
        "second scoring: the first, with the smallest cutoff within 1 % instead of the "
        "validation-best cutoff, is kept in [scoring1/](scoring1/).",
        "",
        f"- Test: {t['snapshots']:,} snapshots, {t['arrivals']:,} arrivals, {t['ships']:,} ships, "
        f"arrivals {t['first_arrival']} to {t['last_arrival']}",
        f"- Final model trained on {res['trained_on']['arrivals']:,} arrivals "
        f"({res['trained_on']['first_arrival']} to {res['trained_on']['last_arrival']})",
        "- Cells: minutes off, median [95 % CI] · mean [95 % CI]; intervals resample ships",
        "",
        "## All test snapshots",
        "",
        ev.markdown_table(res["all_rows"], methods),
        "",
        "The crew ETA counts only when it is not passed and at most 72 h ahead, so it has fewer "
        "rows (its n is in brackets).",
        "",
        "## Only the snapshots with a valid crew ETA (every method on the same rows)",
        "",
        ev.markdown_table(res["crew_rows"], methods),
        "",
    ]
    bt = res["backtest"]
    back = [
        "# ETA rolling-origin backtest",
        "",
        "Generated by `spark/training/evaluate_eta.py test`; do not edit by hand. Each fold "
        "trains the chosen setting on every arrival before its origin and scores the arrivals "
        "up to the next origin. The last fold is the test split (the same numbers as test.md).",
        "",
    ]
    for f in bt["folds"]:
        note = (
            " This fold contains validation arrivals, where the setting was chosen: optimistic."
            if f["overlaps_validation"]
            else ""
        )
        back += [
            f"## Fold from {f['origin'][:10]}" + (f" to {f['end'][:10]}" if f["end"] else ""),
            "",
            f"Trained on {f['trained_on']['arrivals']:,} arrivals.{note}",
            "",
            ev.markdown_table(f["all_rows"], methods),
            "",
        ]
    back += [
        "## All folds pooled",
        "",
        "Every snapshot of every fold, each scored by the model of its own fold.",
        "",
        ev.markdown_table(bt["pooled"]["all_rows"], methods),
        "",
        "### Pooled, only the snapshots with a valid crew ETA",
        "",
        ev.markdown_table(bt["pooled"]["crew_rows"], methods),
        "",
    ]
    return "\n".join(test), "\n".join(back)


DOC_START = "<!-- eta-results:start (generated by evaluate_eta.py test) -->"
DOC_END = "<!-- eta-results:end -->"


def update_doc(path: Path, res: dict, sel: dict) -> None:
    """Replace the generated section of docs/eta-model.md with the final test table."""
    text = path.read_text()
    if DOC_START not in text or DOC_END not in text:
        raise SystemExit(f"{path}: no {DOC_START} ... {DOC_END} section")
    t = res["test"]
    fb = sel["fallback"]["margin"]
    block = "\n".join(
        [
            DOC_START,
            "",
            f"Test weeks: arrivals {t['first_arrival']} to {t['last_arrival']}, "
            f"{t['snapshots']:,} snapshots, {t['arrivals']:,} arrivals, {t['ships']:,} ships. "
            f"Hybrid: distance ÷ speed below {sel['hybrid']['cutoff_min']:g} min "
            f"(gate {sel['hybrid']['gate']}, the best on validation), the model above; "
            f"fallback {'none' if fb is None else fb}, chosen on validation. "
            "Minutes off, median [95 % CI] · mean [95 % CI], intervals resampling ships.",
            "",
            ev.markdown_table(res["all_rows"], METHODS),
            "",
            "Details, the like-for-like table on crew-ETA rows and the backtest: "
            "[eta/results/test.md](eta/results/test.md), "
            "[eta/results/backtest.md](eta/results/backtest.md).",
            "",
            DOC_END,
        ]
    )
    head, rest = text.split(DOC_START, 1)
    path.write_text(head + block + rest.split(DOC_END, 1)[1])


def print_check(res: dict, test_md: str) -> None:
    """The check's result in the driver log, each line marked [train-eta] (run-dma.sh greps it)."""
    tag = "[train-eta]"
    inp = res["input"]
    print(
        f"{tag} input {inp['path']}: {inp['snapshots']} snapshots, {inp['arrivals']} arrivals,"
        f" {inp['first_arrival']} to {inp['last_arrival']}",
        flush=True,
    )
    print(
        f"{tag} rows_sha256 {inp['rows_sha256']}, same as the selection's: "
        f"{inp['same_as_selection_input']}",
        flush=True,
    )
    print(f"{tag} build {res['build']}", flush=True)
    print(f"{tag} model {res.get('model_path', 'not saved (no --model-root)')}", flush=True)
    for line in test_md.splitlines():
        print(f"{tag} {line}", flush=True)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("stage", choices=("select", "test", "render"))
    p.add_argument("--input", help="the ETA training table (Parquet); not for render")
    p.add_argument("--input-label", help="how the result files name the input")
    p.add_argument("--out-dir", default=str(DEFAULT_OUT))
    p.add_argument("--model-root", default=None, help="test: save the final model here")
    p.add_argument(
        "--selection", help="test: the selection.json to apply (default <out-dir>/selection.json)"
    )
    p.add_argument(
        "--rerun", action="store_true", help="test: overwrite test.json (only to reproduce it)"
    )
    p.add_argument(
        "--other-input",
        action="store_true",
        help="test: allow a table other than the selection's (a check); not into docs/eta/results",
    )
    p.add_argument(
        "--doc",
        default=str(REPO / "docs" / "eta-model.md"),
        help="test: the doc whose generated results section is replaced",
    )
    args = p.parse_args()

    os.environ["TZ"] = "UTC"
    logging.basicConfig(level=logging.INFO)
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    if args.stage == "render":
        # Rebuild the markdown from the saved JSON; scores nothing.
        sel = json.loads((out / "selection.json").read_text())
        res = json.loads((out / "test.json").read_text())
        (out / "selection.md").write_text(selection_markdown(sel))
        test_md, back_md = results_markdown(res, METHODS)
        (out / "test.md").write_text(test_md)
        (out / "backtest.md").write_text(back_md)
        update_doc(Path(args.doc), res, sel)
        return
    if not args.input:
        p.error("--input is needed for select and test")
    if args.other_input and (args.stage != "test" or out.resolve() == DEFAULT_OUT.resolve()):
        p.error("--other-input is for the test stage, with an --out-dir outside docs/eta/results")
    if args.stage == "test" and (out / "test.json").exists() and not args.rerun:
        raise SystemExit(f"{out / 'test.json'} exists: the test split is scored once")
    cfg = ev.load_eta_eval()
    spark = SparkSession.builder.appName(f"evaluate-eta-{args.stage}").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sparkContext.setLogLevel("WARN")

    if args.stage == "select":
        sel = stage_select(spark, args, cfg)
        _json(sel, out / "selection.json")
        (out / "selection.md").write_text(selection_markdown(sel))
    else:
        sel = json.loads(Path(args.selection or out / "selection.json").read_text())
        res = stage_test(spark, args, cfg, sel)
        _json(res, out / "test.json")
        test_md, back_md = results_markdown(res, METHODS)
        (out / "test.md").write_text(test_md)
        (out / "backtest.md").write_text(back_md)
        if args.other_input:  # a check: the log keeps the result, the committed doc stays
            print_check(res, test_md)
        else:
            update_doc(Path(args.doc), res, sel)
    spark.stop()


if __name__ == "__main__":
    main()
