"""M3: does weather make the ETA model better, by more than noise?

Input:  an ETA training table with the weather columns (jobs/build_eta_dataset.py --weather-dir)
        and the two Open-Meteo files it was built from (--weather-dir), for the placebo
Config: config/eta_eval.yaml (the frozen splits, bands and bootstrap) and the committed
        docs/eta/results/selection.json (the tree setting and hybrid of the model that runs live)
Output: --out-dir: weather_experiment.json (every number), bands.csv, differences.csv and
        weather_experiment.md (the tables)

Three models per fold, fitted on exactly the same training rows and scored on exactly the same
rows, with the same tree setting:

    without   the live model's features
    with      the same plus common.weather.WEATHER_FEATURES (wind, gusts, wave height, period)
    placebo   the same plus the same four columns taken PLACEBO_SHIFT_HOURS later in the weather
              files (wrapping around), so the values are real weather of the wrong week. If
              `with` is no better than `placebo`, four extra columns moved the trees, not weather.

Folds, all by arrival time (training.evaluate_eta.frozen_splits and backtest_folds):

    validation       train on train, score validation
    test             train on train + validation, score test (also the last backtest fold)
    backtest <day>   train on every arrival before the origin, score up to the next origin

Each answer is scored twice: the model alone, and the hybrid that runs live (distance / speed
when it is below the cutoff and the ship closes on the port, else the model). Errors are per band
of the true lead, with 95 % intervals that resample ships (common.eta_eval). The difference
between two models is paired: the same resampled ships for both.

The rule, written down before the first run (decide()): weather helps only if, for the model
alone,
    1. validation mean absolute error with weather is more than tie_rel (1 %) lower than without,
    2. the 95 % interval of that paired difference lies below 0,
    3. with weather is also lower on the test split and in at least 2 of the 3 backtest folds,
    4. with weather is lower than placebo on validation.

The weather is what happened in that hour at one point at the port (reanalysis), not a forecast
and not the weather where the ship is. A snapshot never gets a later hour (common/weather.py).

Run: make eta-weather ETA_INPUT=<table> ETA_WEATHER_DIR=<folder> ETA_WEATHER_OUT=<dir>
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import eta_eval as ev
from common import eta_planning as plan
from common import weather as wx
from training import evaluate_eta as E
from training import train_eta as TE

log = logging.getLogger("weather_experiment")

MODELS = ("without", "with", "placebo")
PLACEBO_SHIFT_HOURS = 7 * 24
PLACEBO_FEATURES = [f"placebo_{c}" for c in wx.WEATHER_FEATURES]
ANSWERS = ("model", "hybrid")
# (name, the model whose error is subtracted, the model it is subtracted from)
DIFFERENCES = (
    ("with_minus_without", "without", "with"),
    ("with_minus_placebo", "placebo", "with"),
    ("placebo_minus_without", "without", "placebo"),
)
VALIDATION, TEST = "validation", "test"


# ------------------------------------------------------------------------------ data
def with_placebo(df: DataFrame, weather: DataFrame, shift_hours: int) -> DataFrame:
    """Add PLACEBO_FEATURES: the weather of the hour `shift_hours` later, wrapping around.

    weather: common.weather.read_open_meteo's hourly table. The hours are shifted in a circle, so
    every snapshot still gets one hour of real weather and the placebo columns have the same
    values overall as the real ones, only on the wrong days.
    """
    seconds = F.unix_timestamp("hour")
    span = weather.agg(
        F.min(seconds).alias("first"), F.max(seconds).alias("last"), F.count("*").alias("n")
    ).first()
    if not span["n"]:
        raise ValueError("the weather table is empty")
    if (span["last"] - span["first"]) // 3600 + 1 != span["n"]:
        raise ValueError("the weather table must have every hour once, without gaps")
    first = F.lit(span["first"])
    moved = F.pmod(F.floor((seconds - first) / 3600) - F.lit(shift_hours), F.lit(span["n"]))
    shifted = weather.select(
        F.timestamp_seconds(first + moved * 3600).alias("_hour"),
        *[F.col(c).alias(p) for c, p in zip(wx.WEATHER_FEATURES, PLACEBO_FEATURES, strict=True)],
    )
    out = df.withColumn("_hour", F.date_trunc("hour", F.col("snapshot_ts"))).join(
        F.broadcast(shifted), "_hour", "left"
    )
    return out.drop("_hour")


def features_of(chosen: dict) -> dict[str, dict]:
    """The numeric and categorical features of the three models, from the live model's choice."""
    base = {"numeric": list(chosen["numeric"]), "categorical": list(chosen["categorical"])}
    return {
        "without": base,
        "with": {**base, "numeric": base["numeric"] + wx.WEATHER_FEATURES},
        "placebo": {**base, "numeric": base["numeric"] + PLACEBO_FEATURES},
    }


def folds_of(data: DataFrame, cfg: ev.EvalConfig) -> list[dict]:
    """name, role, train and score frames of every fold (see the module docstring)."""
    train, validation, test = E.frozen_splits(data, cfg)
    folds = [
        {"name": VALIDATION, "role": VALIDATION, "train": train, "score": validation},
        {"name": TEST, "role": TEST, "train": E.between(data, None, cfg.test_from), "score": test},
    ]
    for origin, end in E.backtest_folds(cfg)[:-1]:  # the last backtest fold is the test split
        folds.append(
            {
                "name": f"backtest {origin.date().isoformat()}",
                "role": "backtest",
                "train": E.between(data, None, origin),
                "score": E.between(data, origin, end),
            }
        )
    return folds


# --------------------------------------------------------------------------- scoring
def score_all(models: dict, df: DataFrame, sel: dict) -> DataFrame:
    """df with model_<name> and hybrid_<name> for every model, all on the same rows."""
    keep = list(df.columns)
    out = df
    for name, model in models.items():
        scored = E.final_answer(E.scored_minutes(model, out), sel)
        scored = scored.withColumn(f"model_{name}", F.col("model_minutes")).withColumn(
            f"hybrid_{name}", F.col(plan.PREDICTED)
        )
        keep = [*keep, f"model_{name}", f"hybrid_{name}"]
        out = scored.select(*keep)
    return out


def paired_difference(
    errors_a: np.ndarray,
    errors_b: np.ndarray,
    ships: np.ndarray,
    resamples: int,
    seed: int,
    level: float = 0.95,
) -> dict:
    """Mean and median absolute error of b minus a on the same rows, with paired intervals.

    Negative: b is better. Each resample draws ships with replacement (the same draws as
    eta_eval.ship_bootstrap with this seed) and both methods are scored on that draw, so the
    interval is of the difference, not of two separate errors.
    """
    a, b = np.asarray(errors_a, dtype=float), np.asarray(errors_b, dtype=float)
    if len(a) == 0:
        return {k: None for k in ("mean", "mean_lo", "mean_hi", "median", "median_lo", "median_hi")}
    ship_ids, ship_of_row = np.unique(np.asarray(ships), return_inverse=True)
    n_ships = len(ship_ids)
    rng = np.random.default_rng(seed)
    oa, ob = np.argsort(a, kind="stable"), np.argsort(b, kind="stable")
    diff = b - a
    means, medians = [], []
    for _ in range(resamples):
        counts = np.bincount(rng.integers(0, n_ships, n_ships), minlength=n_ships)
        w = counts[ship_of_row]
        total = w.sum()
        if total == 0:
            continue
        means.append(float((diff * w).sum() / total))
        medians.append(ev._weighted_median(b[ob], w[ob]) - ev._weighted_median(a[oa], w[oa]))
    tail = (1 - level) / 2
    mean_lo, mean_hi = np.quantile(means, [tail, 1 - tail])
    median_lo, median_hi = np.quantile(medians, [tail, 1 - tail])
    return {
        "mean": float(diff.mean()),
        "mean_lo": float(mean_lo),
        "mean_hi": float(mean_hi),
        "median": float(np.median(b) - np.median(a)),
        "median_lo": float(median_lo),
        "median_hi": float(median_hi),
    }


def band_tables(data: dict[str, np.ndarray], cfg: ev.EvalConfig) -> dict:
    """Per answer (model, hybrid): the error of every model per band, and the paired differences."""
    truth, ships, arrivals = data["truth"], data["mmsi"], data["arrival_id"]
    band = ev.band_index(truth, cfg.bands_min)
    labels = ev.band_labels(cfg.bands_min)
    out = {}
    for answer in ANSWERS:
        preds = {m: data[f"{answer}_{m}"] for m in MODELS}
        preds["distance_speed"] = data["distance_speed"]
        rows = ev.band_rows(truth, preds, ships, arrivals, cfg)
        diffs = []
        for k, label in [*enumerate(labels), (None, "all")]:
            sel = band >= 0 if k is None else band == k
            row = {"band": label, "n": int(sel.sum())}
            for name, a, b in DIFFERENCES:
                ea = np.abs(preds[a][sel] - truth[sel])
                eb = np.abs(preds[b][sel] - truth[sel])
                row[name] = paired_difference(
                    ea, eb, ships[sel], cfg.resamples, cfg.seed, cfg.level
                )
                row[name]["share_b_closer"] = float((eb < ea).mean()) if sel.any() else None
            diffs.append(row)
        out[answer] = {"bands": rows, "differences": diffs}
    return out


def run_fold(fold: dict, setting: dict, features: dict[str, dict], sel: dict, cfg) -> dict:
    train, score = fold["train"].cache(), fold["score"].cache()
    models = {m: E.fit(train, setting, features[m]) for m in MODELS}
    scored = score_all(models, score, sel)
    cols = {f"{a}_{m}": F.col(f"{a}_{m}") for a in ANSWERS for m in MODELS}
    cols["distance_speed"] = F.col("distance_speed_minutes")
    data = E.collect(scored, cols)
    result = {
        "name": fold["name"],
        "role": fold["role"],
        "train": {**E.describe(train), "rows_sha256": E.keys_sha256(train)},
        "score": {**E.describe(score), "rows_sha256": E.keys_sha256(score)},
        **band_tables(data, cfg),
    }
    train.unpersist()
    score.unpersist()
    return result


# -------------------------------------------------------------------------- decision
def _all(fold: dict, answer: str, kind: str) -> dict:
    return next(r for r in fold[answer][kind] if r["band"] == "all")


def decide(folds: list[dict], tie_rel: float, answer: str = "model") -> dict:
    """The four checks of the module docstring on `answer`, and whether weather helps (all four)."""
    by_role: dict[str, list[dict]] = {}
    for f in folds:
        by_role.setdefault(f["role"], []).append(f)
    val, test = by_role[VALIDATION][0], by_role[TEST][0]

    def mae(fold: dict, model: str) -> float:
        return _all(fold, answer, "bands")[model]["mean"]

    def better(fold: dict) -> bool:
        return mae(fold, "with") < mae(fold, "without")

    diff = _all(val, answer, "differences")["with_minus_without"]
    backtest = [*by_role.get("backtest", []), test]  # the test split is the last backtest fold
    wins = [f["name"] for f in backtest if better(f)]
    lower_by_more_than_tie = mae(val, "with") < mae(val, "without") * (1 - tie_rel)
    checks = {
        "1_validation_more_than_tie_rel_lower": lower_by_more_than_tie,
        "2_validation_interval_below_zero": diff["mean_hi"] < 0,
        "3_test_and_two_of_three_backtest_folds": better(test) and len(wins) >= 2,
        "4_better_than_placebo_on_validation": mae(val, "with") < mae(val, "placebo"),
    }
    return {
        "answer": answer,
        "tie_rel": tie_rel,
        "validation_mae": {m: mae(val, m) for m in MODELS},
        "validation_relative_change": mae(val, "with") / mae(val, "without") - 1,
        "validation_with_minus_without": diff,
        "test_mae": {m: mae(test, m) for m in MODELS},
        "backtest_folds_where_with_is_lower": wins,
        "backtest_folds": [f["name"] for f in backtest],
        "checks": {k: bool(v) for k, v in checks.items()},
        "weather_helps": all(checks.values()),
    }


# ---------------------------------------------------------------------------- output
def _ci(point: float | None, lo: float | None, hi: float | None, digits: int = 0) -> str:
    if point is None or np.isnan(point):
        return "n/a"
    return f"{point:+,.{digits}f} [{lo:+,.{digits}f}, {hi:+,.{digits}f}]"


def fold_markdown(fold: dict, answer: str) -> str:
    """One table: per band n, the median [95 %] and mean of each model, and with minus without."""
    head = [
        "Band (true lead)",
        "Snapshots / arrivals / ships",
        "Without weather: median · mean",
        "With weather: median · mean",
        "Placebo: median · mean",
        "With minus without: median",
        "With minus without: mean",
        "With minus placebo: mean",
    ]
    lines = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    rows = zip(fold[answer]["bands"], fold[answer]["differences"], strict=True)
    for r, d in rows:
        base = r["without"]
        cells = [r["band"], f"{base['n']:,} / {base['arrivals']:,} / {base['ships']:,}"]
        for m in MODELS:
            s = r[m]
            cells.append(
                f"{ev.fmt_ci(s['median'], s['median_lo'], s['median_hi'])} · "
                f"{ev.fmt_ci(s['mean'], s['mean_lo'], s['mean_hi'])}"
            )
        w = d["with_minus_without"]
        p = d["with_minus_placebo"]
        cells.append(_ci(w["median"], w["median_lo"], w["median_hi"]))
        cells.append(_ci(w["mean"], w["mean_lo"], w["mean_hi"]))
        cells.append(_ci(p["mean"], p["mean_lo"], p["mean_hi"]))
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def markdown(result: dict) -> str:
    out = ["# Weather experiment tables", ""]
    out.append("Generated by `spark/training/weather_experiment.py`; do not edit by hand.")
    out.append("")
    out.append(
        "Minutes off, median [95 % interval] · mean [95 % interval]; differences are with "
        "minus the other model on the same snapshots (negative: weather is better), intervals "
        "resampling ships."
    )
    for fold in result["folds"]:
        t, s = fold["train"], fold["score"]
        for answer in ANSWERS:
            out += [
                "",
                f"## {fold['name']}, {answer}",
                "",
                f"Trained on {t['snapshots']:,} snapshots / {t['arrivals']:,} arrivals "
                f"({t['first_arrival']} to {t['last_arrival']}), scored on {s['snapshots']:,} "
                f"snapshots / {s['arrivals']:,} arrivals / {s['ships']:,} ships "
                f"({s['first_arrival']} to {s['last_arrival']}).",
                "",
                fold_markdown(fold, answer),
            ]
    return "\n".join(out) + "\n"


def write_csv(result: dict, out_dir: Path) -> None:
    stats = ("n", "arrivals", "ships", "median", "median_lo", "median_hi", "mean", "mean_lo")
    stats = (*stats, "mean_hi")
    with (out_dir / "bands.csv").open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["fold", "answer", "band", "method", *stats])
        for fold in result["folds"]:
            for answer in ANSWERS:
                for r in fold[answer]["bands"]:
                    for m in (*MODELS, "distance_speed"):
                        w.writerow([fold["name"], answer, r["band"], m, *[r[m][k] for k in stats]])
    keys = ("mean", "mean_lo", "mean_hi", "median", "median_lo", "median_hi", "share_b_closer")
    with (out_dir / "differences.csv").open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["fold", "answer", "band", "n", "difference", *keys])
        for fold in result["folds"]:
            for answer in ANSWERS:
                for r in fold[answer]["differences"]:
                    for name, _, _ in DIFFERENCES:
                        w.writerow(
                            [fold["name"], answer, r["band"], r["n"], name]
                            + [r[name][k] for k in keys]
                        )


def run(spark: SparkSession, args, cfg: ev.EvalConfig, sel: dict) -> dict:
    table = TE.with_weather_only(E.load_table(spark, args.input, cfg))
    base = args.weather_dir.rstrip("/")
    weather = wx.read_open_meteo(spark, f"{base}/wind.json", f"{base}/waves.json")
    data = with_placebo(table, weather, PLACEBO_SHIFT_HOURS).cache()
    missing = data.where(" or ".join(f"{c} is null" for c in PLACEBO_FEATURES)).count()
    if missing:
        raise SystemExit(f"{missing} snapshots have no placebo weather: wrong --weather-dir?")
    chosen = sel["chosen"]
    features = features_of(chosen)
    result = {
        "stage": "weather_experiment",
        "created": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "build": E.build_info(),
        "input": {
            "path": args.input,
            "label": args.input_label or args.input,
            "rows_sha256": E.keys_sha256(data),
            "same_rows_as_selection_input": None,
            **E.describe(data),
        },
        "config": cfg.as_dict(),
        "setting": chosen["setting"],
        "features": features,
        "hybrid": {k: sel["hybrid"][k] for k in ("gate", "cutoff_min", "min_closing_kn")},
        "placebo_shift_hours": PLACEBO_SHIFT_HOURS,
        "folds": [],
    }
    result["input"]["same_rows_as_selection_input"] = (
        result["input"]["rows_sha256"] == sel["input"]["rows_sha256"]
    )
    for fold in folds_of(data, cfg):
        log.info("fold %s", fold["name"])
        result["folds"].append(run_fold(fold, chosen["setting"], features, sel, cfg))
    result["decision"] = decide(result["folds"], cfg.tie_rel, "model")
    result["decision_hybrid"] = decide(result["folds"], cfg.tie_rel, "hybrid")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="ETA model with vs without weather")
    parser.add_argument("--input", required=True, help="ETA training table with weather")
    parser.add_argument("--input-label", help="how to name the input in the result files")
    parser.add_argument("--weather-dir", required=True, help="folder with wind.json and waves.json")
    parser.add_argument("--out-dir", required=True, type=Path)
    parser.add_argument(
        "--selection",
        type=Path,
        default=E.DEFAULT_OUT / "selection.json",
        help="the committed selection: the tree setting and hybrid of the live model",
    )
    args = parser.parse_args()

    os.environ["TZ"] = "UTC"  # as evaluate_eta: no local time zone in anything collected
    logging.basicConfig(level=logging.INFO)
    spark = SparkSession.builder.appName("weather-experiment").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    cfg = ev.load_eta_eval()
    sel = json.loads(args.selection.read_text())
    result = run(spark, args, cfg, sel)
    args.out_dir.mkdir(parents=True, exist_ok=True)
    (args.out_dir / "weather_experiment.json").write_text(json.dumps(result, indent=1) + "\n")
    (args.out_dir / "weather_experiment.md").write_text(markdown(result))
    write_csv(result, args.out_dir)
    for d in (result["decision"], result["decision_hybrid"]):
        log.info("decision (%s): %s", d["answer"], json.dumps(d, indent=1))
    spark.stop()


if __name__ == "__main__":
    main()
