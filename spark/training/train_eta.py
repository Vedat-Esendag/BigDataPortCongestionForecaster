"""F7: train the ETA model with MLlib, on the table jobs/build_eta_dataset.py writes.

Input:  /lake/curated/eta_training (common.eta_dataset.OUTPUT_COLUMNS), arrivals in [--start, --end]
Label:  minutes_to_arrival (default; known for every snapshot) or delay_minutes (only snapshots
        with a broadcast ETA; the live job would add it to the crew's ETA)
Split:  by arrival time (eta_dataset.time_split): the last 20% of arrivals validate
Model:  an MLlib Pipeline: StringIndexer for the text features, Imputer (median) for the
        numbers, VectorAssembler, GBTRegressor.
Tuning: --tune fits every TUNING_GRID setting (tree depth and count, with or without weighting
        snapshots by how far out the ship is) and keeps, by the tie rule of
        config/eta_eval.yaml, the simplest one within 1 % of the lowest validation error. A loop
        of our own rather than CrossValidator or TrainValidationSplit: those split rows at
        random, so snapshots of one voyage would land on both sides; this validates on the
        latest arrivals.
Fallback: --fallback --fallback-margin M answers with distance / speed in the cells (ship group x
        predicted band) where its median error was below M x the model's on validation. Choose
        M on validation only (training/evaluate_eta.py does), never on the test weeks.
Weather: --weather off (default) leaves the weather columns out; on adds them as features;
        compare keeps only snapshots that have weather and fits two models on exactly the same
        train and validation rows, one without and one with weather, so the difference in their
        errors is the effect of weather alone. The weather model is saved as `model`, the other
        as `model_without_weather`.
Switch: --near-port-switch answers ships heading in close to port with distance / closing speed
        (heading_in_close); the model answers the rest.
Test:   --test-fraction holds out the latest arrivals; the model never sees them and nothing is
        tuned on them, so their errors (metadata test_errors) are the honest ones.
Target: --target time (default) learns the minutes directly; residual learns the correction to
        distance / speed (capped at the longest lead), which is already good close to port.
Output: <model root>/v=<UTC timestamp>/model       the fitted PipelineModel
        <model root>/v=<UTC timestamp>/metadata/   one JSON line: label, features, the 70%
                                                   residual window, split cutoff, and the
                                                   validation errors of the model and both
                                                   baselines
The folder is written under a temporary name and renamed when complete, so the live job never
loads half a model (common.model_paths picks the newest complete v=... folder).
"""

from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timezone

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import Imputer, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from common import eta_dataset as eta
from common import eta_eval as ev
from common import eta_planning as plan
from common import weather as wx
from common.config import lake_path, load_thresholds, model_root
from common.model_paths import version_dir_name

log = logging.getLogger("train_eta")

PREDICTION = "prediction"


def load_training_data(
    spark: SparkSession, start: str, end: str, label: str, path: str | None = None
) -> DataFrame:
    """Snapshots of arrivals between start and end (inclusive days), with a non-null label."""
    if label not in eta.LABELS:
        raise ValueError(f"label must be one of {eta.LABELS}")
    df = spark.read.parquet(path or lake_path("curated", "eta_training"))
    day = F.to_date("arrival")
    return df.where(
        (day >= F.lit(start).cast("date"))
        & (day <= F.lit(end).cast("date"))
        & F.col(label).isNotNull()
    )


def usable_numeric_features(train: DataFrame, candidates: list[str] | None = None) -> list[str]:
    """Numeric features with at least one value in `train` (Imputer fails on an all-null column)."""
    candidates = candidates if candidates is not None else eta.NUMERIC_FEATURES
    counts = train.agg(*[F.count(c).alias(c) for c in candidates]).first().asDict()
    dropped = [c for c, n in counts.items() if n == 0]
    if dropped:
        log.warning("no values in %s: left out of this model", dropped)
    return [c for c in candidates if counts[c] > 0]


def with_weather_only(df: DataFrame) -> DataFrame:
    """The snapshots that have every weather feature, for a fair with/without comparison."""
    cond = F.lit(True)
    for c in wx.WEATHER_FEATURES:
        cond = cond & F.col(c).isNotNull()
    return df.where(cond)


# What the trees learn. "time": the label itself. "residual": the label minus distance / speed,
# so close to port, where distance / speed is already good, the model only adds a small correction.
TARGETS = ("time", "residual")
LOSSES = ("squared", "absolute")
# distance / speed of a ship that lies still is huge (distance / 0.5 kn); cap it at the longest lead
BASELINE_CAP_MIN = float(eta.DEFAULT_MAX_LEAD_HOURS * 60)
_TARGET_COL = "_target"
_WEIGHT_COL = "_weight"
# Near-port switch: for a ship that is heading in (closing at SWITCH_MIN_CLOSING_KN or more) and
# at most SWITCH_MAX_MINUTES out by distance / closing speed, use that instead of the model. Close
# to port the plain physics beats the trees; heading keeps ships that just left out of it.
SWITCH_MAX_MINUTES = 180.0  # chosen on validation: 2 h median 44 -> 27 min (120 -> 180)
SWITCH_MIN_CLOSING_KN = 2.0


def baseline(df_col: str = "distance_speed_minutes") -> Column:
    """The answer the residual model corrects: distance / speed, capped at BASELINE_CAP_MIN."""
    cap = F.lit(BASELINE_CAP_MIN)
    return F.least(F.coalesce(F.col(df_col), cap), cap)


# The row key of the training table, and how many partitions every fit reads (#95).
FIT_ORDER_KEY = ("mmsi", "arrival", "snapshot_ts")
FIT_PARTITIONS = 8


def in_fit_order(df: DataFrame) -> DataFrame:
    """The same rows in partitions and an order that depend on the data alone (#95).

    GBT draws the rows it takes its split candidates from per partition, and the Imputer's median
    sketch also follows the partitions. Read as it comes, the order follows how the table's files
    are listed (a Mac folder, a Linux folder or HDFS each list them differently), so the same rows
    gave different models. Hash partitioning on the row key puts every row in a fixed partition
    whatever the input layout; sorting each partition by the key, then by a hash of the whole row
    for rows that share a key, fixes the order inside it.
    """
    key = [c for c in FIT_ORDER_KEY if c in df.columns]
    whole_row = F.xxhash64(*[F.col(f"`{c}`") for c in df.columns])
    return df.repartition(FIT_PARTITIONS, *(key or [whole_row])).sortWithinPartitions(
        *key, whole_row
    )


def _check_target(target: str, label: str) -> None:
    if target not in TARGETS:
        raise ValueError(f"target must be one of {TARGETS}")
    if target == "residual" and label != "minutes_to_arrival":
        raise ValueError("target 'residual' needs label minutes_to_arrival")


def fit_model(
    train: DataFrame,
    label: str,
    numeric: list[str] | None = None,
    *,
    categorical: list[str] | None = None,
    max_depth: int = 5,
    max_iter: int = 50,
    target: str = "time",
    loss: str = "squared",
    weighted: bool = False,
) -> PipelineModel:
    """Index the text features, impute the numbers, assemble, and fit a GBTRegressor, on the rows
    put in_fit_order() first, so the same rows give the same model wherever they are read.

    With target "residual" the trees learn label - baseline(); predict() adds it back, so callers
    always get minutes. With `weighted`, a snapshot weighs lead_weight(): the many far-out
    snapshots of a long approach count less, so the trees spend more of their splits close in.
    """
    _check_target(target, label)
    if loss not in LOSSES:
        raise ValueError(f"loss must be one of {LOSSES}")
    numeric = numeric if numeric is not None else usable_numeric_features(train)
    categorical = categorical if categorical is not None else eta.CATEGORICAL_FEATURES
    indexed = [f"{c}_idx" for c in categorical]
    imputed = [f"{c}_imp" for c in numeric]
    stages = [
        StringIndexer(inputCols=categorical, outputCols=indexed, handleInvalid="keep"),
        Imputer(inputCols=numeric, outputCols=imputed, strategy="median"),
        VectorAssembler(inputCols=imputed + indexed, outputCol="features"),
        GBTRegressor(
            featuresCol="features",
            labelCol=_TARGET_COL,
            predictionCol=PREDICTION,
            maxDepth=max_depth,
            maxIter=max_iter,
            maxBins=64,
            lossType=loss,
            seed=42,
            **({"weightCol": _WEIGHT_COL} if weighted else {}),
        ),
    ]
    # Imputer needs double columns; the categorical ones may be null and become "unknown"
    prepared = train.fillna("unknown", subset=categorical)
    for c in numeric:
        prepared = prepared.withColumn(c, F.col(c).cast("double"))
    goal = F.col(label) - baseline() if target == "residual" else F.col(label)
    prepared = prepared.withColumn(_TARGET_COL, goal.cast("double"))
    if weighted:
        prepared = prepared.withColumn(_WEIGHT_COL, lead_weight())
    return Pipeline(stages=stages).fit(in_fit_order(prepared))


def lead_weight() -> Column:
    """1 within 2 h of arrival, falling as 1 / sqrt(hours / 2) beyond (0.29 at 24 h)."""
    hours = F.greatest(F.col("minutes_to_arrival") / F.lit(60.0), F.lit(2.0))
    return F.lit(1.0) / F.sqrt(hours / F.lit(2.0))


# Settings tried by --tune, picked on the validation arrivals (mean absolute error in minutes),
# simplest first: fewer trees x depth, then unweighted (setting_complexity).
TUNING_GRID: list[dict] = [
    {"max_depth": 5, "max_iter": 50, "weighted": False},
    {"max_depth": 5, "max_iter": 50, "weighted": True},
    {"max_depth": 7, "max_iter": 100, "weighted": False},
    {"max_depth": 7, "max_iter": 100, "weighted": True},
]


def setting_complexity(setting: dict) -> tuple:
    """Order for the tie rule: fewer trees x depth first, then unweighted before weighted."""
    return (setting["max_depth"] * setting["max_iter"], bool(setting["weighted"]))


def mae_min(scored: DataFrame) -> float:
    """Mean absolute error of predicted_minutes against the truth, in minutes."""
    return scored.agg(F.avg(F.abs(F.col(plan.PREDICTED) - F.col(plan.TRUTH)))).first()[0]


def tune(
    train: DataFrame,
    validation: DataFrame,
    label: str,
    numeric: list[str],
    target: str,
    switch: bool,
    tie_rel: float | None = None,
    categorical: list[str] | None = None,
) -> tuple[PipelineModel, dict, list[dict]]:
    """Fit every TUNING_GRID setting on train and score it on validation only.

    Keeps the simplest setting (setting_complexity) whose validation MAE is within tie_rel of
    the lowest: two settings 0.12 min apart are a tie, not a win (PR #65 review). tie_rel
    defaults to config/eta_eval.yaml's.
    """
    if tie_rel is None:
        tie_rel = ev.load_eta_eval().tie_rel
    models, trials = [], []
    for setting in TUNING_GRID:
        model = fit_model(train, label, numeric, categorical=categorical, target=target, **setting)
        mae = mae_min(in_minutes(predict(model, validation, target, switch), label))
        trials.append({**setting, "validation_mae_min": mae})
        models.append(model)
        log.info("tuning %s", trials[-1])
    chosen = ev.pick_simplest(
        trials, lambda t: t["validation_mae_min"], setting_complexity, tie_rel
    )
    k = trials.index(chosen)
    return models[k], {key: chosen[key] for key in TUNING_GRID[0]}, trials


# Fallback: in a cell (ship group x predicted band, eta_planning) where distance / speed had a
# clearly lower median error than the model on the validation arrivals, answer with it instead.
# The margin is not fixed here: PR #65 picked 25 % after looking at the test weeks. It is chosen
# on validation (training/evaluate_eta.py, config/eta_eval.yaml fallback_margins).
FALLBACK_MIN_ROWS = 30


def fit_fallbacks(scored: DataFrame, margin: float) -> list[dict]:
    """The cells where distance / speed's median error is below margin x the model's.

    `scored` must be validation rows (never test). Cells with fewer than FALLBACK_MIN_ROWS rows
    are never taken.
    """
    if not 0 < margin <= 1:
        raise ValueError("margin must be in (0, 1]")
    df = scored.where(F.col(plan.PREDICTED).isNotNull()).select(
        plan.predicted_band(F.col(plan.PREDICTED)).alias("band"),
        plan.ship_group(F.col("type")).alias("group"),
        F.abs(F.col(plan.PREDICTED) - F.col(plan.TRUTH)).alias("model"),
        F.abs(baseline() - F.col(plan.TRUTH)).alias("distance_speed"),
    )
    rows = (
        df.groupBy("band", "group")
        .agg(
            F.count("*").alias("n"),
            F.percentile("model", F.lit(0.5)).alias("model"),
            F.percentile("distance_speed", F.lit(0.5)).alias("distance_speed"),
        )
        .collect()
    )
    return [
        {
            "band": r.band,
            "group": r.group,
            "n": r.n,
            "model_median_min": r.model,
            "distance_speed_median_min": r.distance_speed,
        }
        for r in sorted(rows, key=lambda r: (r.group, r.band))
        if r.n >= FALLBACK_MIN_ROWS and r.distance_speed < margin * r.model
    ]


def with_fallbacks(scored: DataFrame, cells: list[dict]) -> DataFrame:
    """prediction and predicted_minutes become distance / speed (capped) in the fallback cells.

    The cell is chosen by the model's own prediction, which the live job has too. Only for the
    label minutes_to_arrival (both columns are then minutes to arrival).
    """
    if not cells:
        return scored
    band = plan.predicted_band(F.col(plan.PREDICTED))
    group = plan.ship_group(F.col("type"))
    hit = F.lit(False)
    for c in cells:
        hit = hit | ((band == c["band"]) & (group == c["group"]))
    answer = F.when(F.coalesce(hit, F.lit(False)), baseline()).otherwise(F.col(plan.PREDICTED))
    return scored.withColumn(plan.PREDICTED, answer).withColumn(PREDICTION, F.col(plan.PREDICTED))


def hybrid_answer(cutoff_min: float, min_closing_kn: float | None = None) -> Column:
    """The hybrid ETA (#76): distance / speed when it says less than cutoff_min, else the model.

    The switch reads distance / speed's own prediction (baseline(), capped), which the live job
    has too; the true time to arrival is not known when predicting. With min_closing_kn the ship
    must also be closing on the port at least that fast (a ship lying off the port is near but
    not coming in). cutoff_min 0 is the model alone. Needs predicted_minutes (the model's answer).
    """
    if cutoff_min <= 0:
        return F.col(plan.PREDICTED)
    gate = baseline() < F.lit(float(cutoff_min))
    if min_closing_kn is not None:
        gate = gate & F.coalesce(F.col("closing_speed_kn") >= F.lit(min_closing_kn), F.lit(False))
    return F.when(gate, baseline()).otherwise(F.col(plan.PREDICTED))


def with_hybrid(
    scored: DataFrame, cutoff_min: float, min_closing_kn: float | None = None
) -> DataFrame:
    """predicted_minutes and prediction become the hybrid answer (label minutes_to_arrival)."""
    return scored.withColumn(plan.PREDICTED, hybrid_answer(cutoff_min, min_closing_kn)).withColumn(
        PREDICTION, F.col(plan.PREDICTED)
    )


def heading_in_close() -> Column:
    """True for the snapshots the near-port switch answers with distance / closing speed."""
    return (F.col("closing_minutes") <= F.lit(SWITCH_MAX_MINUTES)) & (
        F.col("closing_speed_kn") >= F.lit(SWITCH_MIN_CLOSING_KN)
    )


def predict(
    model: PipelineModel, df: DataFrame, target: str = "time", switch: bool = False
) -> DataFrame:
    """`prediction` in minutes, whatever the target (a residual model gets baseline() added).

    With `switch`, ships heading in close to port get distance / closing speed instead.
    """
    prepared = df.fillna("unknown", subset=eta.CATEGORICAL_FEATURES)
    for c in eta.NUMERIC_FEATURES + wx.WEATHER_FEATURES:
        if c in df.columns:
            prepared = prepared.withColumn(c, F.col(c).cast("double"))
    scored = model.transform(prepared)
    if target == "residual":
        scored = scored.withColumn(PREDICTION, F.col(PREDICTION) + baseline())
    if switch:
        scored = scored.withColumn(
            PREDICTION,
            F.when(
                F.coalesce(heading_in_close(), F.lit(False)), F.col("closing_minutes")
            ).otherwise(F.col(PREDICTION)),
        )
    return scored


def residual_window(scored: DataFrame, label: str, coverage: float) -> tuple[float, float]:
    """Lower and upper quantiles of (label - prediction) that contain `coverage` of the errors.

    The live job adds them to a prediction to give the range the true value falls in that often.
    """
    tail = (1 - coverage) / 2
    residual = scored.select((F.col(label) - F.col(PREDICTION)).alias("r"))
    lower, upper = residual.approxQuantile("r", [tail, 1 - tail], 0.001)
    return lower, upper


def in_minutes(scored: DataFrame, label: str) -> DataFrame:
    """Add eta_planning.PREDICTED: the prediction as minutes to arrival, whatever the label."""
    if label == "delay_minutes":
        return scored.withColumn(
            plan.PREDICTED, F.col("broadcast_minutes_to_arrival") + F.col(PREDICTION)
        )
    return scored.withColumn(plan.PREDICTED, F.col(PREDICTION))


def validation_errors(
    scored: DataFrame, label: str, name: str = "model_minutes_to_arrival"
) -> list[dict]:
    """The model (as `name`) and both baselines on the validation rows, in minutes.

    The crew's ETA only has the rows where one was sent, so the model is also scored on just
    those rows, as `<name>_on_eta_rows`: that one compares with the crew's ETA like for like.
    """
    if label == "delay_minutes":
        # A predicted delay becomes a time to arrival by adding it to the crew's ETA.
        scored = scored.withColumn(name, F.col("broadcast_minutes_to_arrival") + F.col(PREDICTION))
    else:
        scored = scored.withColumn(name, F.col(PREDICTION))
    on_eta_rows = f"{name}_on_eta_rows"
    scored = scored.withColumn(
        on_eta_rows, F.when(F.col("broadcast_minutes_to_arrival").isNotNull(), F.col(name))
    )
    table = eta.baseline_errors(
        scored,
        predictions=(name, on_eta_rows, "broadcast_minutes_to_arrival", "distance_speed_minutes"),
    )
    return [row.asDict() for row in table.collect()]


def compare_weather(
    train: DataFrame,
    validation: DataFrame,
    label: str,
    target: str = "time",
    switch: bool = False,
) -> tuple[PipelineModel, PipelineModel, list[dict], list[str]]:
    """Fit a model without and one with weather on the same rows; errors of both and baselines.

    Both see only snapshots that have weather (with_weather_only), so they are scored on exactly
    the same validation rows and the difference is the effect of the weather features alone.
    """
    train, validation = with_weather_only(train), with_weather_only(validation)
    base = usable_numeric_features(train)
    with_wx = usable_numeric_features(train, eta.NUMERIC_FEATURES + wx.WEATHER_FEATURES)
    model_base = fit_model(train, label, base, target=target)
    model_wx = fit_model(train, label, with_wx, target=target)
    errors = validation_errors(
        predict(model_base, validation, target, switch), label, "model_without_weather"
    )
    errors += [
        row
        for row in validation_errors(
            predict(model_wx, validation, target, switch), label, "model_with_weather"
        )
        if row["prediction"].startswith("model_with_weather")
    ]
    return model_base, model_wx, errors, with_wx


def _hadoop_fs(spark: SparkSession, path: str):
    jvm = spark.sparkContext._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    return hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), hpath


def save_model(
    spark: SparkSession,
    model: PipelineModel | None,
    metadata: dict,
    root: str,
    moment: datetime,
    extra_models: dict[str, PipelineModel] | None = None,
    texts: dict[str, str] | None = None,
) -> str:
    """Write model and metadata under a temporary name, then rename to <root>/v=<timestamp>.

    `extra_models` are saved next to `model` under their own names (for comparisons). With
    model None only the extra models are saved (the congestion forecast has one per horizon).
    `texts` are saved like the metadata, one text folder each (the evaluation of the model).
    """
    final = f"{root.rstrip('/')}/{version_dir_name(moment)}"
    tmp = f"{root.rstrip('/')}/_tmp-{version_dir_name(moment)}"
    if model is not None:
        model.write().overwrite().save(f"{tmp}/model")
    for name, extra in (extra_models or {}).items():
        extra.write().overwrite().save(f"{tmp}/{name}")
    for name, text in {"metadata": json.dumps(metadata, default=str), **(texts or {})}.items():
        spark.createDataFrame([(text,)], "value string").coalesce(1).write.mode("overwrite").text(
            f"{tmp}/{name}"
        )
    fs, src = _hadoop_fs(spark, tmp)
    _, dst = _hadoop_fs(spark, final)
    if not fs.rename(src, dst):
        raise RuntimeError(f"could not rename {tmp} to {final}")
    return final


def main() -> None:
    parser = argparse.ArgumentParser(description="Train the ETA model")
    parser.add_argument("--start", required=True, help="first arrival day, yyyy-MM-dd")
    parser.add_argument("--end", required=True, help="last arrival day, yyyy-MM-dd")
    parser.add_argument("--label", choices=eta.LABELS, default="minutes_to_arrival")
    parser.add_argument("--validation-fraction", type=float, default=0.2)
    parser.add_argument("--input", default=lake_path("curated", "eta_training"))
    parser.add_argument("--model-root", default=model_root())
    parser.add_argument("--weather", choices=("off", "on", "compare"), default="off")
    parser.add_argument("--target", choices=TARGETS, default="time")
    parser.add_argument(
        "--near-port-switch",
        action="store_true",
        help="answer ships heading in close to port with distance / closing speed",
    )
    parser.add_argument(
        "--test-fraction",
        type=float,
        default=0.0,
        help="hold out the latest arrivals as a test period nothing is tuned on (0 = none)",
    )
    parser.add_argument(
        "--tune", action="store_true", help="pick the tree settings from TUNING_GRID on validation"
    )
    parser.add_argument(
        "--fallback",
        action="store_true",
        help="answer with distance / speed in the cells where it beat the model on validation",
    )
    parser.add_argument(
        "--fallback-margin",
        type=float,
        help="with --fallback: distance / speed must have a median error below this x the "
        "model's; choose it on validation (training/evaluate_eta.py)",
    )
    args = parser.parse_args()
    if args.fallback and args.label != "minutes_to_arrival":
        parser.error("--fallback needs --label minutes_to_arrival")
    if args.fallback and args.fallback_margin is None:
        parser.error("--fallback needs --fallback-margin (chosen on validation)")

    logging.basicConfig(level=logging.INFO)
    spark = SparkSession.builder.appName("train-eta").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    coverage = load_thresholds().window_coverage

    data = load_training_data(spark, args.start, args.end, args.label, args.input)
    test, test_from = None, None
    if args.test_fraction > 0:
        data, test, test_from = eta.time_split(data, args.test_fraction)
    train, validation, cutoff = eta.time_split(data, args.validation_fraction)
    log.info(
        "train %d rows, validation %d rows (arrivals from %s)",
        train.count(),
        validation.count(),
        cutoff,
    )

    extra: dict[str, PipelineModel] = {}
    setting, trials = None, None
    if args.weather == "compare":
        model_base, model, errors, numeric = compare_weather(
            train, validation, args.label, args.target, args.near_port_switch
        )
        extra["model_without_weather"] = model_base
        validation = with_weather_only(validation)
    else:
        candidates = eta.NUMERIC_FEATURES + (wx.WEATHER_FEATURES if args.weather == "on" else [])
        numeric = usable_numeric_features(train, candidates)
        if args.tune:
            model, setting, trials = tune(
                train, validation, args.label, numeric, args.target, args.near_port_switch
            )
        else:
            model = fit_model(train, args.label, numeric, target=args.target)
        errors = validation_errors(
            predict(model, validation, args.target, args.near_port_switch), args.label
        )
    scored_val = in_minutes(
        predict(model, validation, args.target, args.near_port_switch), args.label
    ).cache()
    fallbacks = fit_fallbacks(scored_val, args.fallback_margin) if args.fallback else []
    for cell in fallbacks:
        log.info("fallback to distance / speed %s", cell)
    scored_val = with_fallbacks(scored_val, fallbacks).cache()
    window = residual_window(scored_val, args.label, coverage)
    # Ranges per prediction band and ship group, fitted on validation (eta_planning).
    ranges = plan.fit_ranges(scored_val, coverage)
    planner = plan.planner_errors(scored_val)
    for row in errors:
        log.info("validation %s", row)
    for row in planner:
        log.info("validation planner %s", row)
    test_errors = test_planner = test_coverage = test_planner_without_fallback = None
    if test is not None:
        if args.weather == "compare":
            test = with_weather_only(test)
        scored_test = in_minutes(
            predict(model, test, args.target, args.near_port_switch), args.label
        ).cache()
        if fallbacks:
            test_planner_without_fallback = plan.planner_errors(scored_test)
            scored_test = with_fallbacks(scored_test, fallbacks).cache()
        test_errors = validation_errors(scored_test, args.label)
        test_planner = plan.planner_errors(scored_test)
        test_coverage = plan.range_coverage(scored_test, ranges)
        for row in test_errors:
            log.info("test %s", row)
        for row in test_planner:
            log.info("test planner %s", row)
        for row in test_coverage:
            log.info("test range coverage %s", row)

    metadata = {
        "label": args.label,
        "weather": args.weather,
        # "residual": the model's output is a correction; add baseline() to get minutes
        "target": args.target,
        # true: ships heading in close to port get distance / closing speed (heading_in_close)
        "near_port_switch": {
            "max_minutes": SWITCH_MAX_MINUTES,
            "min_closing_kn": SWITCH_MIN_CLOSING_KN,
        }
        if args.near_port_switch
        else None,
        "numeric_features": numeric,
        "categorical_features": eta.CATEGORICAL_FEATURES,
        # the tree settings (picked by --tune from tuning_trials, else the defaults)
        "tree_settings": setting,
        "tuning_trials": trials,
        # cells (ship group x predicted band) answered with distance / speed (with_fallbacks)
        "fallbacks": fallbacks,
        "fallback_margin": args.fallback_margin if args.fallback else None,
        "coverage": coverage,
        "residual_window_min": window,
        # per prediction band and ship group; eta_planning.with_range applies them
        "ranges": ranges,
        "validation_planner_errors": planner,
        "train_days": [args.start, args.end],
        "validation_from": cutoff,
        "validation_errors": errors,
        "test_from": test_from,
        "test_errors": test_errors,
        "test_planner_errors": test_planner,
        "test_planner_errors_without_fallback": test_planner_without_fallback,
        # share of test arrivals inside the ranges fitted on validation: should be ~coverage
        "test_range_coverage": test_coverage,
    }
    path = save_model(
        spark, model, metadata, args.model_root, datetime.now(timezone.utc), extra or None
    )
    log.info("saved model to %s", path)
    spark.stop()


if __name__ == "__main__":
    main()
