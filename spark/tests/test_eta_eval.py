"""The ETA evaluation harness: common.eta_eval and training.evaluate_eta (#75), and the tuning
and fallback code adapted from PR #65 (training.train_eta)."""

from __future__ import annotations

import itertools
import json
import math
from datetime import datetime, timedelta

import numpy as np
import pytest
from pyspark.sql import functions as F

from common import eta_eval as ev
from common import eta_planning as plan

CFG = ev.load_eta_eval()


def test_config_is_frozen_and_consistent():
    assert CFG.validation_from == datetime(2026, 10, 16)
    assert CFG.test_from == datetime(2026, 11, 9)
    assert CFG.backtest_origins[-1] == CFG.test_from
    assert CFG.crew_max_ahead_min == 72 * 60
    assert CFG.tie_rel == 0.01


def test_band_labels_and_indices():
    assert ev.band_labels(CFG.bands_min) == [
        "0-30 min",
        "30 min-1 h",
        "1-3 h",
        "3-6 h",
        "6-12 h",
        "12-24 h",
        "24 h+",
    ]
    idx = ev.band_index(
        np.array([0, 29.9, 30, 61, 180, 1439, 1440, 9999, -1, np.nan]), CFG.bands_min
    )
    assert idx.tolist() == [0, 0, 1, 2, 3, 5, 6, 6, -1, -1]


def test_horizon_mask_is_half_open_like_eta_planning():
    assert ev.horizon_mask(np.array([89.9, 90, 149.9, 150]), 2).tolist() == [
        False,
        True,
        True,
        False,
    ]


def test_crew_eta_keeps_only_not_passed_and_at_most_72_h():
    got = ev.crew_eta_minutes(np.array([-1, 0, 100, 4320, 4321, np.nan]), 4320)
    assert np.isnan(got[[0, 4, 5]]).all()
    assert got[[1, 2, 3]].tolist() == [0, 100, 4320]


def test_tie_rule_takes_the_simplest_within_one_percent():
    trials = [
        {"name": "big", "mae": 100.0, "c": (2,)},
        {"name": "small", "mae": 100.9, "c": (1,)},  # within 1 %: simpler wins
        {"name": "tiny", "mae": 102.0, "c": (0,)},  # outside 1 %
    ]
    pick = ev.pick_simplest(trials, lambda t: t["mae"], lambda t: t["c"], 0.01)
    assert pick["name"] == "small"
    assert ev.pick_simplest(trials, lambda t: t["mae"], lambda t: t["c"], 0.0)["name"] == "big"


def test_tuning_order_prefers_fewer_trees_then_unweighted():
    from training import train_eta as TE

    order = sorted(TE.TUNING_GRID, key=TE.setting_complexity)
    assert order == TE.TUNING_GRID  # the grid is listed simplest first
    trials = [
        {**s, "validation_mae_min": m}
        for s, m in zip(TE.TUNING_GRID, [309, 308.3, 330, 308.1], strict=True)
    ]
    # PR #65's port box: 308.149 (d7 weighted) beat 308.265 (d5 weighted) by 0.12 min -> a tie
    pick = ev.pick_simplest(
        trials, lambda t: t["validation_mae_min"], TE.setting_complexity, CFG.tie_rel
    )
    assert (pick["max_depth"], pick["weighted"]) == (5, False)


def test_weighted_median_equals_numpy_on_repeated_values():
    rng = np.random.default_rng(1)
    for _ in range(50):
        values = np.sort(rng.integers(0, 100, rng.integers(1, 12)).astype(float))
        weights = rng.integers(0, 4, values.size)
        if weights.sum() == 0:
            continue
        assert ev._weighted_median(values, weights) == np.median(np.repeat(values, weights))


def test_ship_bootstrap_resamples_ships_and_is_repeatable():
    errors = {"a": np.array([1.0, 1.0, 10.0, 10.0]), "b": np.array([2.0, np.nan, 2.0, 2.0])}
    ships = np.array(["s1", "s1", "s2", "s2"])
    arrivals = np.array(["x", "y", "z", "z"])
    one = ev.ship_bootstrap(errors, ships, arrivals, 200, 7)
    two = ev.ship_bootstrap(errors, ships, arrivals, 200, 7)
    assert one == two
    a = one["a"]
    assert (a.n, a.arrivals, a.ships) == (4, 3, 2)
    assert a.median == 5.5 and a.mean == 5.5
    # with two ships, a resample is all s1, all s2, or both
    assert a.median_lo == 1.0 and a.median_hi == 10.0
    b = one["b"]
    assert (b.n, b.arrivals, b.median, b.median_lo, b.median_hi) == (3, 2, 2.0, 2.0, 2.0)


def test_band_rows_score_every_method_on_the_same_rows():
    truth = np.array([10.0, 50.0, 100.0, 2000.0])
    preds = {"m": truth + 5, "crew_eta": np.array([np.nan, 40.0, 100.0, np.nan])}
    rows = ev.band_rows(
        truth, preds, np.array(["a", "b", "c", "d"]), np.array(["1", "2", "3", "4"]), CFG
    )
    by_band = {r["band"]: r for r in rows}
    assert by_band["all"]["m"]["n"] == 4 and by_band["all"]["crew_eta"]["n"] == 2
    assert by_band["0-30 min"]["crew_eta"]["n"] == 0
    assert by_band["30 min-1 h"]["crew_eta"]["median"] == 10.0
    assert by_band["24 h+"]["m"]["median"] == 5.0
    table = ev.markdown_table(rows, [("m", "Model"), ("crew_eta", "Crew")])
    assert "| 0-30 min | 1 / 1 / 1 | 5 [5, 5] · 5 [5, 5] | n/a |" in table


def _table(spark):
    from tests.test_eta_dataset import _training_table

    return _training_table(spark, arrivals=40)


def test_frozen_splits_are_by_arrival_and_never_overlap(spark):
    from training import evaluate_eta as job

    df = _table(spark).withColumn(
        "arrival", F.col("arrival") + F.expr("INTERVAL 20 DAYS")
    )  # 21 Oct to 2 Nov
    cfg = ev.EvalConfig(**{**CFG.__dict__, "validation_from": datetime(2026, 10, 25)})
    train, validation, test = job.frozen_splits(df, cfg)
    assert train.count() + validation.count() + test.count() == df.count()
    assert train.agg(F.max("arrival")).first()[0] < datetime(2026, 10, 25)
    assert validation.agg(F.min("arrival")).first()[0] >= datetime(2026, 10, 25)
    assert test.count() == 0
    # all snapshots of one arrival on one side
    for part in (train, validation):
        other = validation if part is train else train
        assert part.join(other, ["mmsi", "arrival"]).count() == 0


def test_backtest_folds_end_with_the_test_split():
    from training import evaluate_eta as job

    folds = job.backtest_folds(CFG)
    assert folds[-1] == (CFG.test_from, None)
    assert [o for o, _ in folds] == list(CFG.backtest_origins)
    assert all(end == nxt for (_, end), (nxt, _) in itertools.pairwise(folds))


def test_feature_options_skip_a_group_without_values(spark):
    from training import evaluate_eta as job

    options, skipped = job.feature_options(_table(spark), CFG)
    assert skipped == {"weather": "no values in the training rows"}
    assert [o["groups"] for o in options] == [[], ["destination"]]
    assert "destination" not in options[0]["categorical"]
    assert "destination" in options[1]["categorical"]


def test_lead_weight_is_one_near_port_and_falls_further_out(spark):
    from training import train_eta as TE

    df = spark.createDataFrame([(60.0,), (120.0,), (24 * 60.0,)], "minutes_to_arrival double")
    w = [r.w for r in df.select(TE.lead_weight().alias("w")).collect()]
    assert w[0] == 1.0 and w[1] == 1.0
    assert w[2] == pytest.approx(1 / math.sqrt(12))


def _scored(spark, rows):
    return spark.createDataFrame(
        rows,
        f"type string, {plan.PREDICTED} double, {plan.TRUTH} double, distance_speed_minutes double",
    )


def test_fallback_cells_need_the_margin_and_enough_rows(spark):
    from training import train_eta as TE

    # Cargo < 1 h: model 20 min off, distance / speed 5 min off (40 rows). Fishing: 10 rows only.
    rows = [("Cargo", 30.0 + 20, 30.0, 30.0 + 5)] * 40 + [("Fishing", 30.0 + 50, 30.0, 30.0)] * 10
    scored = _scored(spark, rows)
    cells = TE.fit_fallbacks(scored, 0.75)
    assert [(c["group"], c["band"], c["n"]) for c in cells] == [("cargo_tanker", "<1h", 40)]
    assert TE.fit_fallbacks(scored, 0.2) == []  # 5 is not below 0.2 x 20
    with pytest.raises(ValueError):
        TE.fit_fallbacks(scored, 0.0)
    out = TE.with_fallbacks(scored, cells).collect()
    assert {r[plan.PREDICTED] for r in out if r.type == "Cargo"} == {35.0}
    assert {r[plan.PREDICTED] for r in out if r.type == "Fishing"} == {80.0}


def test_the_test_stage_refuses_a_second_run(tmp_path, monkeypatch):
    from training import evaluate_eta as job

    (tmp_path / "test.json").write_text("{}")
    monkeypatch.setattr(
        "sys.argv", ["evaluate_eta", "test", "--input", "x", "--out-dir", str(tmp_path)]
    )
    monkeypatch.setattr(job.SparkSession, "builder", None)  # never reached
    with pytest.raises(SystemExit, match="scored once"):
        job.main()


def test_a_check_on_another_table_never_writes_into_the_committed_results(monkeypatch):
    from training import evaluate_eta as job

    monkeypatch.setattr(
        "sys.argv",
        ["evaluate_eta", "test", "--input", "x", "--other-input"],  # out-dir: the committed one
    )
    monkeypatch.setattr(job.SparkSession, "builder", None)  # never reached
    with pytest.raises(SystemExit):
        job.main()


def test_build_info_takes_the_image_commit_and_name(monkeypatch):
    from training import evaluate_eta as job

    monkeypatch.setenv("GIT_SHA", "a" * 40)
    monkeypatch.setenv("SPARK_IMAGE", "ghcr.io/vedat-esendag/spark-jobs:aaaaaaa")
    assert job.build_info() == {
        "git_sha": "a" * 40,
        "image": "ghcr.io/vedat-esendag/spark-jobs:aaaaaaa",
    }
    monkeypatch.delenv("GIT_SHA")
    monkeypatch.delenv("SPARK_IMAGE")
    local = job.build_info()  # a checkout: its own commit, marked when files are changed
    assert local["image"] is None
    assert local["git_sha"] is None or len(local["git_sha"].removesuffix("-dirty")) == 40


def test_save_model_writes_texts_next_to_the_metadata(spark, tmp_path):
    from training import train_eta as TE

    root = tmp_path / "models"
    saved = TE.save_model(
        spark,
        None,
        {"label": "minutes_to_arrival"},
        f"file://{root}",
        datetime(2026, 12, 12, 9),
        texts={"evaluation": json.dumps({"stage": "test"})},
    )
    version = root / "v=20261212T090000Z"
    assert saved.endswith(version.name)
    want = {"metadata": {"label": "minutes_to_arrival"}, "evaluation": {"stage": "test"}}
    for name in want:
        assert json.loads(next((version / name).glob("part-*")).read_text()) == want[name]


def test_arrival_ids_are_per_ship_and_time(spark):
    from training import evaluate_eta as job

    t0 = datetime(2026, 10, 1)
    df = (
        spark.createDataFrame(
            [("1", t0, 10.0, 5.0, None), ("1", t0 + timedelta(hours=9), 20.0, 21.0, 30.0)],
            f"mmsi string, arrival timestamp, {plan.TRUTH} double, distance_speed_minutes double, "
            "broadcast_minutes_to_arrival double",
        )
        .withColumn(plan.PREDICTED, F.col(plan.TRUTH))
        .withColumn("model_minutes", F.col(plan.TRUTH))
    )
    got = job.collect(df, job.answers({}))
    assert got["arrival_id"].tolist() == ["1|2026-10-01T00:00:00", "1|2026-10-01T09:00:00"]
    assert np.isnan(got["crew_raw"][0]) and got["crew_raw"][1] == 30.0


def test_hybrid_uses_distance_speed_below_the_cutoff_only(spark):
    from training import train_eta as TE

    # ds 20 (below 60): distance / speed; ds 200: the model; ds null: the model (capped -> 2880)
    rows = [
        ("Cargo", 50.0, 25.0, 20.0),
        ("Cargo", 300.0, 250.0, 200.0),
        ("Cargo", 70.0, 60.0, None),
    ]
    scored = _scored(spark, rows)
    got = [r[plan.PREDICTED] for r in TE.with_hybrid(scored, 60).collect()]
    assert got == [20.0, 300.0, 70.0]
    assert [r[plan.PREDICTED] for r in TE.with_hybrid(scored, 0).collect()] == [50.0, 300.0, 70.0]


def test_cutoff_is_the_validation_best_and_an_exact_tie_takes_the_smaller(spark):
    from training import evaluate_eta as job

    # Close in, distance / speed is exact and the model 30 min off; far out, both are 10 min off.
    rows = [("Cargo", 50.0 + 30, 50.0, 50.0)] * 10 + [("Cargo", 500.0 + 10, 500.0, 500.0 + 10)] * 10
    cfg = ev.EvalConfig(
        **{**CFG.__dict__, "hybrid_cutoffs_min": (0.0, 60.0, 1440.0), "hybrid_gates": ("plain",)}
    )
    scored = _scored(spark, rows).withColumn("closing_speed_kn", F.lit(10.0))
    out = job.choose_cutoff(scored, cfg)
    maes = {t["cutoff_min"]: t["mae"] for t in out["trials"]}
    assert maes == {0.0: 20.0, 60.0: 5.0, 1440.0: 5.0}
    assert out["cutoff_min"] == 60.0  # 1440 is exactly as good: the smaller cutoff wins
    assert (out["gate"], out["min_closing_kn"]) == ("plain", None)


def test_heading_in_gate_leaves_ships_not_closing_to_the_model(spark):
    from training import evaluate_eta as job
    from training import train_eta as TE

    # Both near by distance / speed (20 min); only the first is closing on the port.
    scored = spark.createDataFrame(
        [("Cargo", 50.0, 25.0, 20.0, 5.0), ("Cargo", 50.0, 25.0, 20.0, 0.5)],
        f"type string, {plan.PREDICTED} double, {plan.TRUTH} double, "
        "distance_speed_minutes double, closing_speed_kn double",
    )
    got = sorted(r[plan.PREDICTED] for r in TE.with_hybrid(scored, 60, 2.0).collect())
    assert got == [20.0, 50.0]
    # Lying still near port: the plain gate is far off, heading_in keeps the model.
    lying = [("Cargo", 600.0, 620.0, 20.0, 0.1)] * 10
    df = spark.createDataFrame(
        lying,
        f"type string, {plan.PREDICTED} double, {plan.TRUTH} double, "
        "distance_speed_minutes double, closing_speed_kn double",
    )
    out = job.choose_cutoff(
        df, ev.EvalConfig(**{**CFG.__dict__, "hybrid_cutoffs_min": (0.0, 60.0)})
    )
    assert {(t["gate"], t["cutoff_min"]): t["mae"] for t in out["trials"]} == {
        ("plain", 0.0): 20.0,
        ("plain", 60.0): 600.0,
        ("heading_in", 60.0): 20.0,
    }
    assert out["cutoff_min"] == 0.0  # heading_in only ties the model alone exactly


def test_cutoff_takes_the_best_even_when_a_smaller_one_is_within_one_percent(spark):
    from training import evaluate_eta as job

    # MAE 100.5 at cutoff 60 is within 1 % of 100 at 1440, but 1440 is the best: it is chosen.
    rows = [("Cargo", 200.0 + 100.5, 200.0, 200.0 + 100.5)] * 2 + [
        ("Cargo", 300.0 + 100.5, 300.0, 300.0 + 99.5)
    ] * 2
    cfg = ev.EvalConfig(
        **{**CFG.__dict__, "hybrid_cutoffs_min": (0.0, 250.0, 1440.0), "hybrid_gates": ("plain",)}
    )
    out = job.choose_cutoff(_scored(spark, rows).withColumn("closing_speed_kn", F.lit(9.0)), cfg)
    maes = {t["cutoff_min"]: t["mae"] for t in out["trials"]}
    assert maes == {0.0: 100.5, 250.0: 100.5, 1440.0: 100.0}
    assert out["cutoff_min"] == 1440.0
    assert out["first_scoring_rule"]["cutoff_min"] == 0.0  # the old reading: within 1 %


def test_final_answer_keeps_the_model_alone_next_to_the_hybrid(spark):
    from training import evaluate_eta as job

    scored = _scored(spark, [("Cargo", 50.0, 25.0, 20.0)])
    sel = {"hybrid": {"cutoff_min": 60.0, "min_closing_kn": None}, "fallback": {"cells": []}}
    r = job.final_answer(scored, sel).first()
    assert (r["model_minutes"], r[plan.PREDICTED]) == (50.0, 20.0)
