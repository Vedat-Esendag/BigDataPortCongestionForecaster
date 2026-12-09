"""Train and test the congestion forecast: arrivals at the port in the next 6, 12 and 24 hours.

Input:  /lake/curated/congestion_ships and congestion_counts (jobs/build_congestion_dataset.py)
Model:  per horizon h, a GBTClassifier gives every ship in view its chance of arriving within h.
        The forecast for an hour is the sum of those chances plus the usual number of arrivals
        from ships not in view yet, per hour of the day (unseen_rates), scaled by how busy the
        last LEVEL_DAYS days were against the training period (recent_level): traffic moves
        from month to month (August 15.5 arrivals a day, October 10). common/congestion.py
        explains the two parts. The chances are calibrated (fit_calibrator) before they are
        summed: the raw GBT chances are far too high for the many ships that won't arrive.
Split:  by forecast hour. The latest --test-fraction of hours is the test period; training hours
        whose horizon reaches into it are dropped, so no test arrival is seen in training. Of the
        training hours, the latest CALIBRATION_FRACTION fit the calibrator, the rest the
        classifier (with the same gap).
Checks: on the test hours, the error of the counts (all ships, and large ships) against two
        baselines: the average for that hour of the day, and the ships in view heading in
        fast enough to make it by distance / closing speed.
Output: <model root>/v=<UTC timestamp>/model_<h>h        one PipelineModel per horizon
        <model root>/v=<UTC timestamp>/calibrator_<h>h   its IsotonicRegressionModel
        <model root>/v=<UTC timestamp>/metadata/         one JSON line: features, unseen rates,
                                                         the test errors with and without
                                                         calibration, the calibration table
"""

from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timedelta, timezone

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.feature import Imputer, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.regression import IsotonicRegression, IsotonicRegressionModel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import congestion as C
from common import eta_dataset as eta
from common import eta_planning as plan
from common import occupancy as O
from common.config import lake_path, model_root
from training.train_eta import SWITCH_MIN_CLOSING_KN, save_model

log = logging.getLogger("train_congestion")

P = "p_arrive"
P_RAW = "p_arrive_raw"
LEVEL_DAYS = 7  # recent_level looks back this many days, all known at the forecast hour
# The latest share of the training hours fits the calibrator, not the classifier.
CALIBRATION_FRACTION = 0.15


def default_model_root() -> str:
    """The ETA model root's sibling folder `congestion` (…/models/congestion)."""
    return model_root().rsplit("/", 1)[0] + "/congestion"


def split_hours(
    ships: DataFrame, counts: DataFrame, test_fraction: float, horizons=C.HORIZONS_H
) -> tuple[DataFrame, DataFrame, DataFrame, DataFrame, object]:
    """(train ships, train counts, test ships, test counts, first test hour).

    Training hours whose longest horizon reaches the first test hour are left out.
    """
    _, _, test_from = eta.time_split(counts, test_fraction, column="forecast_ts")
    last_train = F.lit(test_from - timedelta(hours=max(horizons)))
    is_train = F.col("forecast_ts") <= last_train
    is_test = F.col("forecast_ts") >= F.lit(test_from)
    return (
        ships.where(is_train),
        counts.where(is_train),
        ships.where(is_test),
        counts.where(is_test),
        test_from,
    )


def fit_classifier(
    train: DataFrame, h: int, *, max_depth: int = 5, max_iter: int = 50
) -> PipelineModel:
    """GBTClassifier for arrives_within_<h>h on the ships in view."""
    numeric = [c for c in C.NUMERIC_FEATURES if train.where(F.col(c).isNotNull()).limit(1).count()]
    imputed = [f"{c}_imp" for c in numeric]
    indexed = [f"{c}_idx" for c in C.CATEGORICAL_FEATURES]
    stages = [
        StringIndexer(inputCols=C.CATEGORICAL_FEATURES, outputCols=indexed, handleInvalid="keep"),
        Imputer(inputCols=numeric, outputCols=imputed, strategy="median"),
        VectorAssembler(inputCols=imputed + indexed, outputCol="features"),
        GBTClassifier(
            featuresCol="features",
            labelCol=C.label(h),
            maxDepth=max_depth,
            maxIter=max_iter,
            maxBins=64,
            seed=42,
        ),
    ]
    return Pipeline(stages=stages).fit(_prepared(train))


def _prepared(df: DataFrame) -> DataFrame:
    out = df.fillna("unknown", subset=C.CATEGORICAL_FEATURES)
    for c in C.NUMERIC_FEATURES:
        out = out.withColumn(c, F.col(c).cast("double"))
    return out


def probability(model: PipelineModel, ships: DataFrame) -> DataFrame:
    """Add p_arrive, the model's chance that the ship arrives within the horizon."""
    scored = model.transform(_prepared(ships))
    return scored.withColumn(P, vector_to_array("probability")[1]).drop(
        "features", "rawPrediction", "probability", "prediction"
    )


def fit_calibrator(scored: DataFrame, h: int) -> IsotonicRegressionModel:
    """A monotone map from the classifier's p_arrive to how often ships with it arrived within h.

    Spark's GBT starts every row at a 50 % chance and 50 small steps don't bring the thousands of
    ships that plainly won't arrive down to near 0: they keep about 1-2 % each. Summed over the
    ~250 ships in view of the history box that is several ships too many per hour. Fit it on
    hours the classifier did not see (split_hours on the training hours).
    """
    return IsotonicRegression(featuresCol=P_RAW, labelCol=C.label(h), predictionCol=P).fit(
        scored.select(F.col(P).alias(P_RAW), C.label(h))
    )


def calibrated(calibrator: IsotonicRegressionModel, scored: DataFrame) -> DataFrame:
    """p_arrive becomes the calibrated chance; the classifier's own one stays as p_arrive_raw."""
    return calibrator.transform(scored.withColumnRenamed(P, P_RAW))


DISTANCE_BANDS_NM = (10, 30, 60)  # calibration cells: <10, 10-30, 30-60, 60+ nm from the port


def distance_band(nm):
    names = ["<10nm", "10-30nm", "30-60nm"]
    out = F.lit("60nm+")
    for edge, name in reversed(list(zip(DISTANCE_BANDS_NM, names, strict=True))):
        out = F.when(nm < edge, name).otherwise(out)
    return out


def calibration(scored: DataFrame, h: int) -> list[dict]:
    """Expected against actual arrivals within h, per ship group and distance band.

    expected is the sum of p_arrive and arrived the sum of the label, both per forecast hour, so
    they read as ships per hour. A calibrated classifier has the two about equal in every cell; a
    cell where expected is much larger is where a forecast that runs high comes from.
    """
    hours = scored.select("forecast_ts").distinct().count() or 1
    df = scored.withColumn("group", plan.ship_group(F.col("type"))).withColumn(
        "band", distance_band(F.col("distance_to_port_nm"))
    )
    df = df.unionByName(df.withColumn("band", F.lit("all")))
    rows = (
        df.groupBy("group", "band")
        .agg(
            F.count("*").alias("rows"),
            (F.sum(P) / hours).alias("expected"),
            (F.sum(C.label(h)) / hours).alias("arrived"),
        )
        .orderBy("group", "band")
        .collect()
    )
    return [r.asDict() for r in rows]


# Settings tried by --tune per horizon, picked on the calibration hours (Brier score of the
# calibrated chances: the mean squared difference between chance and outcome).
TUNING_GRID: list[dict] = [{"max_depth": 5, "max_iter": 50}, {"max_depth": 7, "max_iter": 100}]


def brier(scored: DataFrame, h: int) -> float:
    return scored.agg(F.avg(F.pow(F.col(P) - F.col(C.label(h)), 2))).first()[0]


def fit_tuned(
    fit_s: DataFrame, cal_s: DataFrame, h: int, grid: list[dict]
) -> tuple[PipelineModel, IsotonicRegressionModel, dict, list[dict]]:
    """Fit each setting on fit_s, calibrate it on cal_s; keep the lowest Brier score on cal_s.

    The calibrator is fitted and scored on the same hours, which flatters every setting alike.
    """
    best, trials = None, []
    for setting in grid:
        model = fit_classifier(fit_s, h, **setting)
        cal_scored = probability(model, cal_s)
        calibrator = fit_calibrator(cal_scored, h)
        score = brier(calibrated(calibrator, cal_scored), h)
        trials.append({**setting, "calibration_brier": score})
        log.info("tuning next %dh %s", h, trials[-1])
        if best is None or score < best[3]:
            best = (model, calibrator, setting, score)
    return best[0], best[1], best[2], trials


def weekday_factors(ships: DataFrame, counts: DataFrame, h: int) -> dict[str, dict[int, float]]:
    """Per day of the week (1 = Sunday), unseen arrivals within h against the mean (all, large).

    Crew boats work shifts and cargo calls follow schedules, so a Monday morning sees other
    unseen arrivals than a Sunday morning. A factor and not a rate per weekday and hour: four
    months hold only ~17 of each weekday, too few for 168 separate rates.
    """
    unseen = _unseen_per_hour(ships, counts, h)
    mean = unseen.agg(F.avg("a").alias("a"), F.avg("l").alias("l")).first()
    rows = (
        unseen.groupBy(F.dayofweek("forecast_ts").alias("d"))
        .agg(F.avg("a").alias("a"), F.avg("l").alias("l"))
        .collect()
    )
    return {
        "all": {r.d: (r.a / mean["a"] if mean["a"] else 1.0) for r in rows},
        "large": {r.d: (r.l / mean["l"] if mean["l"] else 1.0) for r in rows},
    }


def _unseen_per_hour(ships: DataFrame, counts: DataFrame, h: int) -> DataFrame:
    """forecast_ts, a, l: arrivals within h by ships not in view at t (all, large)."""
    seen = ships.groupBy("forecast_ts").agg(
        F.sum(C.label(h)).alias("_seen"),
        F.sum(F.when(F.col("large"), F.col(C.label(h))).otherwise(0.0)).alias("_seen_large"),
    )
    j = counts.join(seen, "forecast_ts", "left").fillna(0.0, subset=["_seen", "_seen_large"])
    return j.select(
        "forecast_ts",
        F.greatest(F.col(C.count_column(h)) - F.col("_seen"), F.lit(0.0)).alias("a"),
        F.greatest(F.col(C.count_column(h, True)) - F.col("_seen_large"), F.lit(0.0)).alias("l"),
    )


def unseen_rates(ships: DataFrame, counts: DataFrame, h: int) -> dict[str, dict[int, float]]:
    """Per hour of day, the mean arrivals within h by ships that were not in view (all, large)."""
    rows = (
        _unseen_per_hour(ships, counts, h)
        .groupBy(F.hour("forecast_ts").alias("hour"))
        .agg(F.avg("a").alias("a"), F.avg("l").alias("l"))
        .collect()
    )
    return {"all": {r.hour: r.a for r in rows}, "large": {r.hour: r.l for r in rows}}


def hour_of_day_means(counts: DataFrame, h: int) -> dict[str, dict[int, float]]:
    """The baseline: mean arrivals within h per hour of day (all, large)."""
    rows = (
        counts.groupBy(F.hour("forecast_ts").alias("hour"))
        .agg(F.avg(C.count_column(h)).alias("a"), F.avg(C.count_column(h, True)).alias("l"))
        .collect()
    )
    return {"all": {r.hour: r.a for r in rows}, "large": {r.hour: r.l for r in rows}}


def recent_level(counts: DataFrame, times: DataFrame, fit_counts: DataFrame) -> DataFrame:
    """forecast_ts, level, large_level: recent traffic against the training mean (1.0 = usual).

    The recent mean is the 24 h arrival count of the hours whose 24 h ended by t, over the
    LEVEL_DAYS days before that, so every arrival used is known at t. `counts` must cover those
    days (pass all hours, not only the ones being forecast). No history yet: 1.0.
    """
    mean = fit_counts.agg(
        F.avg(C.count_column(24)).alias("a"), F.avg(C.count_column(24, True)).alias("l")
    ).first()
    t = times.select("forecast_ts").alias("t")
    d = counts.select("forecast_ts", C.count_column(24), C.count_column(24, True)).alias("d")
    window = (
        F.col("d.forecast_ts") >= F.col("t.forecast_ts") - F.expr(f"INTERVAL {LEVEL_DAYS + 1} DAYS")
    ) & (F.col("d.forecast_ts") <= F.col("t.forecast_ts") - F.expr("INTERVAL 1 DAYS"))
    level = (
        t.join(d, window)
        .groupBy(F.col("t.forecast_ts").alias("forecast_ts"))
        .agg(
            (F.avg(C.count_column(24)) / F.lit(mean["a"])).alias("level"),
            (F.avg(C.count_column(24, True)) / F.lit(mean["l"] or 1.0)).alias("large_level"),
        )
    )
    return (
        times.select("forecast_ts")
        .join(level, "forecast_ts", "left")
        .fillna(1.0, subset=["level", "large_level"])
    )


def _by_weekday(factors: dict[int, float] | None):
    """A column with the factor of forecast_ts's day of the week (1 without factors)."""
    out = F.lit(1.0)
    for day, value in sorted((factors or {}).items()):
        out = F.when(F.dayofweek("forecast_ts") == int(day), F.lit(float(value))).otherwise(out)
    return out


def _by_hour(rates: dict[int, float]):
    """A column with the rate of forecast_ts's hour of day (0 for an hour never seen)."""
    out = F.lit(0.0)
    for hour, value in sorted(rates.items()):
        out = F.when(F.hour("forecast_ts") == hour, F.lit(float(value))).otherwise(out)
    return out


def forecast(
    scored: DataFrame,
    counts: DataFrame,
    h: int,
    unseen: dict[str, dict[int, float]],
    baseline: dict[str, dict[int, float]],
    level: DataFrame | None = None,
    weekday: dict[str, dict[int, float]] | None = None,
) -> DataFrame:
    """Per forecast hour: the actual counts, the model's forecast and both baselines.

    model         sum of p_arrive over ships in view + unseen rate x recent level (1 without)
                  x the weekday factor (weekday_factors; 1 without)
    hour_of_day   mean count for that hour of day
    heading_in    ships in view closing at >= SWITCH_MIN_CLOSING_KN that reach the port within
                  h by distance / closing speed + unseen rate
    Each comes for all ships and for large ships (prefix large_).
    """
    fast = (F.col("closing_speed_kn") >= SWITCH_MIN_CLOSING_KN) & (
        F.col("closing_minutes") <= h * 60
    )
    per_hour = scored.groupBy("forecast_ts").agg(
        F.sum(P).alias("_p"),
        F.sum(F.when(F.col("large"), F.col(P)).otherwise(0.0)).alias("_p_large"),
        F.sum(fast.cast("double")).alias("_fast"),
        F.sum((fast & F.col("large")).cast("double")).alias("_fast_large"),
    )
    j = counts.join(per_hour, "forecast_ts", "left").fillna(
        0.0, subset=["_p", "_p_large", "_fast", "_fast_large"]
    )
    if level is None:
        j = j.withColumn("level", F.lit(1.0)).withColumn("large_level", F.lit(1.0))
    else:
        j = j.join(level, "forecast_ts", "left").fillna(1.0, subset=["level", "large_level"])
    out = j.select(
        "forecast_ts",
        F.col(C.count_column(h)).alias("actual"),
        F.col(C.count_column(h, True)).alias("large_actual"),
        (F.col("_p") + unseen_now(unseen, weekday, "all")).alias("model"),
        (F.col("_p_large") + unseen_now(unseen, weekday, "large")).alias("large_model"),
        _by_hour(baseline["all"]).alias("hour_of_day"),
        _by_hour(baseline["large"]).alias("large_hour_of_day"),
        (F.col("_fast") + _by_hour(unseen["all"])).alias("heading_in"),
        (F.col("_fast_large") + _by_hour(unseen["large"])).alias("large_heading_in"),
    )
    return out


def unseen_now(unseen: dict, weekday: dict | None, ships: str):
    """Expected arrivals within h from ships not in view yet: rate x recent level x weekday.

    Needs the columns forecast_ts and level / large_level.
    """
    level = F.col("level" if ships == "all" else "large_level")
    return _by_hour(unseen[ships]) * level * _by_weekday((weekday or {}).get(ships))


def count_errors(
    fc: DataFrame, names: tuple[str, ...] = ("model", "hour_of_day", "heading_in")
) -> list[dict]:
    """Mean absolute error and bias (forecast - actual) of each forecast, all and large ships."""
    rows = []
    for prefix in ("", "large_"):
        actual = F.col(f"{prefix}actual")
        for name in names:
            col = F.col(f"{prefix}{name}")
            r = fc.agg(
                F.count("*").alias("n"),
                F.avg(actual).alias("mean_actual"),
                F.avg(F.abs(col - actual)).alias("mae"),
                F.avg(col - actual).alias("bias"),
            ).first()
            rows.append(
                {
                    "ships": "large" if prefix else "all",
                    "forecast": name,
                    "hours": r["n"],
                    "mean_actual": r["mean_actual"],
                    "mae": r["mae"],
                    "bias": r["bias"],
                }
            )
    return rows


def occupancy_forecast(
    scored: DataFrame,
    occ: DataFrame,
    stay: DataFrame,
    level: DataFrame,
    h: int,
    unseen: dict,
    weekday: dict | None,
    curves: dict[str, list[float]],
    occ_baseline: dict[str, dict[int, float]],
) -> DataFrame:
    """Per forecast hour: ships in port at t + h, actual and forecast (common.occupancy).

    model         expected still in port (O.still_there) + expected arrivals within h that are
                  still in port at t + h: each ship in view's p_arrive x the mean survival of its
                  group, and the unseen arrivals x the mean survival of all (large: cargo/tanker)
    persistence   the ships in port at t (nothing changes)
    hour_of_day   mean ships in port at that hour of day in the training period
    """
    weight = O.group_weight(curves, h, F.col("type"))
    new = scored.groupBy("forecast_ts").agg(
        F.sum(F.col(P) * weight).alias("_new"),
        F.sum(F.when(F.col("large"), F.col(P) * weight).otherwise(0.0)).alias("_new_large"),
    )
    j = (
        occ.join(stay, "forecast_ts", "left")
        .join(new, "forecast_ts", "left")
        .join(level, "forecast_ts", "left")
        .fillna(0.0, subset=["_stay", "_stay_large", "_new", "_new_large"])
        .fillna(1.0, subset=["level", "large_level"])
    )
    s_all = F.lit(O.mean_survival(curves["all"], h))
    s_large = F.lit(O.mean_survival(curves["cargo_tanker"], h))
    return j.select(
        "forecast_ts",
        F.col(f"in_port_{h}h").alias("actual"),
        F.col(f"large_in_port_{h}h").alias("large_actual"),
        (F.col("_stay") + F.col("_new") + unseen_now(unseen, weekday, "all") * s_all).alias(
            "model"
        ),
        (
            F.col("_stay_large")
            + F.col("_new_large")
            + unseen_now(unseen, weekday, "large") * s_large
        ).alias("large_model"),
        F.col("in_port_now").alias("persistence"),
        F.col("large_in_port_now").alias("large_persistence"),
        _by_hour(occ_baseline["all"]).alias("hour_of_day"),
        _by_hour(occ_baseline["large"]).alias("large_hour_of_day"),
    )


def occupancy_hour_means(occ: DataFrame, h: int) -> dict[str, dict[int, float]]:
    """The baseline: mean ships in port at t + h per hour of day of t (all, large)."""
    rows = (
        occ.groupBy(F.hour("forecast_ts").alias("hour"))
        .agg(F.avg(f"in_port_{h}h").alias("a"), F.avg(f"large_in_port_{h}h").alias("l"))
        .collect()
    )
    return {"all": {r.hour: r.a for r in rows}, "large": {r.hour: r.l for r in rows}}


def main() -> None:
    p = argparse.ArgumentParser(description="Train and test the congestion forecast")
    p.add_argument("--start", required=True, help="first forecast day, yyyy-MM-dd")
    p.add_argument("--end", required=True, help="last forecast day, yyyy-MM-dd")
    p.add_argument("--ships", default=lake_path("curated", "congestion_ships"))
    p.add_argument("--counts", default=lake_path("curated", "congestion_counts"))
    p.add_argument(
        "--stays",
        default=lake_path("curated", "congestion_stays"),
        help="stays in port (common.occupancy); the ships-in-port forecast is skipped without",
    )
    p.add_argument("--test-fraction", type=float, default=0.15)
    p.add_argument("--model-root", default=default_model_root())
    p.add_argument("--tune", action="store_true", help="pick tree settings from TUNING_GRID")
    args = p.parse_args()

    logging.basicConfig(level=logging.INFO)
    spark = SparkSession.builder.appName("train-congestion").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    day = F.to_date("forecast_ts")
    in_range = (day >= F.lit(args.start).cast("date")) & (day <= F.lit(args.end).cast("date"))
    ships = spark.read.parquet(args.ships).where(in_range)
    counts = spark.read.parquet(args.counts).where(in_range)
    train_s, train_c, test_s, test_c, test_from = split_hours(ships, counts, args.test_fraction)
    train_s, train_c, test_s, test_c = (d.cache() for d in (train_s, train_c, test_s, test_c))
    log.info(
        "train %d hours (%d ship rows), test %d hours from %s",
        train_c.count(),
        train_s.count(),
        test_c.count(),
        test_from,
    )

    # The classifier learns on the earlier training hours, the calibrator on the later ones.
    fit_s, fit_c, cal_s, cal_c, cal_from = split_hours(train_s, train_c, CALIBRATION_FRACTION)
    log.info("classifier hours before %s, calibration hours from it", cal_from)
    level = recent_level(counts, test_c, train_c).cache()
    cal_level = recent_level(counts, cal_c, fit_c).cache()

    # Ships in port: stays known before the test period give the survival curves.
    occ = stays = curves = in_port_now = None
    if args.stays:
        stays = spark.read.parquet(args.stays).select(*O.STAY_COLUMNS).cache()
        curves = O.survival(stays, until=test_from)
        in_port_now = O.in_port(test_c, stays).cache()
        occ = O.counts(counts.select("forecast_ts"), stays, C.HORIZONS_H).cache()
    models, errors, raw_errors, rates, calib, settings, occ_errors = {}, {}, {}, {}, {}, {}, {}
    for h in C.HORIZONS_H:
        grid = TUNING_GRID if args.tune else [{}]
        model, calibrator, setting, trials = fit_tuned(fit_s, cal_s, h, grid)
        settings[f"{h}h"] = {"chosen": setting, "trials": trials}
        unseen = unseen_rates(train_s, train_c, h)
        baseline = hour_of_day_means(train_c, h)
        # Weekday factors only when they help on the calibration hours (rates from the fit hours).
        cal_scored = calibrated(calibrator, probability(model, cal_s)).cache()
        fit_unseen, fit_base = unseen_rates(fit_s, fit_c, h), hour_of_day_means(fit_c, h)
        fit_weekday = weekday_factors(fit_s, fit_c, h)
        mae = {}
        for name, wd in (("without", None), ("with", fit_weekday)):
            fc_cal = forecast(cal_scored, cal_c, h, fit_unseen, fit_base, cal_level, wd)
            mae[name] = fc_cal.agg(F.avg(F.abs(F.col("model") - F.col("actual")))).first()[0]
        weekday = weekday_factors(train_s, train_c, h) if mae["with"] < mae["without"] else None
        log.info("weekday factors next %dh: calibration MAE %s, used %s", h, mae, bool(weekday))
        cal_scored.unpersist()
        scored_test = calibrated(calibrator, probability(model, test_s)).cache()
        fc = forecast(scored_test, test_c, h, unseen, baseline, level, weekday)
        errors[f"{h}h"] = count_errors(fc)
        if weekday is not None:
            plain = forecast(scored_test, test_c, h, unseen, baseline, level)
            errors[f"{h}h_without_weekday"] = count_errors(plain, ("model",))
        if occ is not None:
            ofc = occupancy_forecast(
                scored_test,
                occ.join(test_c.select("forecast_ts"), "forecast_ts"),
                O.still_there(in_port_now, curves, h),
                level,
                h,
                unseen,
                weekday,
                curves,
                occupancy_hour_means(occ.join(train_c.select("forecast_ts"), "forecast_ts"), h),
            )
            occ_errors[f"{h}h"] = count_errors(ofc, ("model", "persistence", "hour_of_day"))
            for row in occ_errors[f"{h}h"]:
                log.info("test ships in port in %dh %s", h, row)
        raw = scored_test.drop(P).withColumnRenamed(P_RAW, P)
        raw_errors[f"{h}h"] = count_errors(forecast(raw, test_c, h, unseen, baseline, level))
        for row in errors[f"{h}h"]:
            log.info("test next %dh %s", h, row)
        for row in raw_errors[f"{h}h"]:
            if row["forecast"] == "model":
                log.info("test without calibration next %dh %s", h, row)
        calib[f"{h}h"] = {"test_raw": calibration(raw, h), "test": calibration(scored_test, h)}
        for part, rows in calib[f"{h}h"].items():
            for row in rows:
                log.info("calibration %s next %dh %s", part, h, row)
        scored_test.unpersist()
        models[f"calibrator_{h}h"] = calibrator
        models[f"model_{h}h"] = model
        rates[f"{h}h"] = {"unseen": unseen, "hour_of_day": baseline, "weekday": weekday}

    metadata = {
        "horizons_h": list(C.HORIZONS_H),
        "numeric_features": C.NUMERIC_FEATURES,
        "categorical_features": C.CATEGORICAL_FEATURES,
        "train_days": [args.start, args.end],
        "test_from": test_from,
        "rates": rates,
        # the live job scales the unseen rates by recent_level over the last LEVEL_DAYS days
        "level_days": LEVEL_DAYS,
        "train_mean_24h": train_c.agg(
            F.avg(C.count_column(24)), F.avg(C.count_column(24, True))
        ).first()[:],
        "calibration_from": cal_from,
        "tree_settings": settings,
        # ships in port: survival curves per ship group (S[k] = share of stays > k x step) and
        # the test errors of the forecast against persistence and the hour-of-day mean
        "occupancy": {
            "step_min": O.STEP_MIN,
            "survival": curves,
            "test_errors": occ_errors,
        }
        if curves
        else None,
        "test_errors": errors,
        "test_errors_without_calibration": raw_errors,
        "calibration": calib,
    }
    path = save_model(
        spark,
        None,
        json.loads(json.dumps(metadata, default=str)),
        args.model_root,
        datetime.now(timezone.utc),
        models,
    )
    log.info("saved models to %s", path)
    spark.stop()


if __name__ == "__main__":
    main()
