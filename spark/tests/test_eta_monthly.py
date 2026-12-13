"""The full-year monthly backtest (training/evaluate_eta.py monthly, config monthly_backtest)."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from common import eta_eval as ev
from common import eta_live as L

CFG = ev.load_eta_eval()


def test_the_monthly_plan_is_fixed_in_config():
    assert CFG.year_first_arrival_day == "2025-12-01"
    assert CFG.year_last_arrival_day == "2026-11-27"
    assert CFG.test_months == tuple(f"2026-{m:02d}" for m in range(3, 12))


def test_months_shift_across_the_year():
    assert ev.shift_month("2026-01", -1) == "2025-12"
    assert ev.shift_month("2025-12", 1) == "2026-01"
    assert ev.month_start("2026-03") == datetime(2026, 3, 1)
    with pytest.raises(ValueError):
        ev.month_start("2026-3")


@pytest.mark.parametrize(
    "months, why",
    [
        (("2026-01",), "no training month"),  # validation Dec 2025 = the first month
        (("2026-04", "2026-03"), "in order"),
        (("2026-03", "2026-03"), "in order"),
        (("2026-12",), "starts after"),
        ((), "empty"),
    ],
)
def test_test_months_that_cannot_work_are_refused(months, why):
    with pytest.raises(ValueError, match=why):
        ev.check_test_months(ev.EvalConfig(**{**CFG.__dict__, "test_months": months}))


def test_each_fold_validates_on_the_month_before_and_trains_on_the_months_before_that():
    from training import evaluate_eta as job

    folds = job.monthly_folds(CFG)
    assert [f["test_month"] for f in folds] == list(CFG.test_months)
    march, november = folds[0], folds[-1]
    assert march["train"] == (None, datetime(2026, 2, 1))  # Dec 2025 and Jan 2026
    assert march["validation"] == (datetime(2026, 2, 1), datetime(2026, 3, 1))
    assert march["test"] == (datetime(2026, 3, 1), datetime(2026, 4, 1))
    assert november["validation"] == (datetime(2026, 10, 1), datetime(2026, 11, 1))
    assert november["test"] == (datetime(2026, 11, 1), None)  # to the last day
    for f in folds:  # nothing a fold chooses or trains on comes from its test month
        assert f["train"][1] == f["validation"][0] and f["validation"][1] == f["test"][0]


def _fold(groups, depth, iters, weighted, gate, cutoff, margin):
    return {
        "chosen": {
            "groups": groups,
            "setting": {"max_depth": depth, "max_iter": iters, "weighted": weighted},
        },
        "hybrid": {"gate": gate, "cutoff_min": cutoff},
        "fallback": {"margin": margin},
    }


def test_the_final_model_takes_what_the_folds_chose_most_often():
    from training import evaluate_eta as job

    folds = [
        _fold([], 5, 50, True, "heading_in", 240.0, None),
        _fold([], 5, 50, True, "heading_in", 240.0, 0.9),
        _fold(["destination"], 5, 50, False, "plain", 120.0, 0.9),
    ]
    final = job.final_choice(folds, CFG)
    assert (final["groups"], final["setting"]) == (
        [],
        {"max_depth": 5, "max_iter": 50, "weighted": True},
    )
    assert (final["hybrid"]["gate"], final["hybrid"]["cutoff_min"]) == ("heading_in", 240.0)
    assert final["hybrid"]["min_closing_kn"] == CFG.heading_in_min_closing_kn
    assert final["fallback_margin"] == 0.9
    assert final["votes"]["setting"][0]["folds"] == 2


def test_a_draw_goes_to_the_simpler_choice():
    from training import evaluate_eta as job

    folds = [
        _fold(["destination"], 5, 50, False, "heading_in", 240.0, 0.9),
        _fold([], 8, 100, True, "plain", 360.0, None),
        _fold([], 5, 50, True, "plain", 240.0, 0.75),
        _fold(["destination"], 8, 100, False, "heading_in", 360.0, 0.9),
    ]
    final = job.final_choice(folds[:3], CFG)
    # three settings once each: fewer groups first, then fewer trees x depth
    assert (final["groups"], final["setting"]["max_depth"]) == ([], 5)
    # three hybrids once each: the smaller cutoff, then the plain gate
    assert (final["hybrid"]["gate"], final["hybrid"]["cutoff_min"]) == ("plain", 240.0)
    assert final["hybrid"]["min_closing_kn"] is None
    # 0.9, None, 0.75 once each: none
    assert final["fallback_margin"] is None

    final = job.final_choice(folds, CFG)
    # four hybrids once each: still the smaller cutoff; 0.9 twice beats None once
    assert final["hybrid"]["cutoff_min"] == 240.0
    assert final["fallback_margin"] == 0.9


# ---------------------------------------------------------------- the stage, on a tiny year
def _year_table(spark, path: Path) -> None:
    """The ETA test table's rows spread over January to April 2026, one arrival every 20 h, with
    copies of each approach seen 4, 12 and 30 times further out, so every lead band has rows."""
    from tests.test_eta_dataset import _training_table

    base = int(datetime(2026, 1, 1, 6).timestamp())
    n = F.col("mmsi").cast("long") - 219_000_000
    lead = F.col("arrival").cast("long") - F.col("snapshot_ts").cast("long")
    arrival = F.timestamp_seconds(F.lit(base) + n * 20 * 3600)
    near = _training_table(spark, arrivals=140).withColumn("k", F.lit(1))
    df = near
    for k in (4, 12, 30):
        df = df.unionByName(near.withColumn("k", F.lit(k)))
    scaled = ("minutes_to_arrival", "distance_speed_minutes", "distance_to_port_nm")
    for c in scaled:
        df = df.withColumn(c, F.col(c) * F.col("k"))
    df = (
        df.withColumn("snapshot_ts", F.timestamp_seconds(arrival.cast("long") - lead * F.col("k")))
        .withColumn("arrival", arrival)
        .withColumn("month", F.date_format("arrival", "yyyy-MM"))
        .drop("k")
    )
    df.write.partitionBy("month").parquet(str(path))


@pytest.fixture
def tiny_year(spark, tmp_path, monkeypatch):
    from training import train_eta as TE

    monkeypatch.setattr(TE, "TUNING_GRID", [
        {"max_depth": 2, "max_iter": 3, "weighted": False},
        {"max_depth": 3, "max_iter": 5, "weighted": True},
    ])  # fmt: skip
    _year_table(spark, tmp_path / "table")
    cfg = ev.EvalConfig(
        **{
            **CFG.__dict__,
            "year_first_arrival_day": "2026-01-01",
            "year_last_arrival_day": "2026-04-20",
            "test_months": ("2026-03", "2026-04"),
            "resamples": 50,
        }
    )
    return cfg, str(tmp_path / "table"), tmp_path


def test_the_monthly_stage_scores_each_month_with_a_model_that_never_saw_it(spark, tiny_year):
    from training import evaluate_eta as job

    cfg, table, tmp = tiny_year
    args = type("Args", (), {"input": table, "input_label": "tiny", "model_root": str(tmp / "m")})
    res = job.stage_monthly(spark, args, cfg)

    folds = res["folds"]
    assert [f["test_month"] for f in folds] == ["2026-03", "2026-04"]
    for f in folds:
        start = ev.month_start(f["test_month"])
        val_start = ev.month_start(ev.shift_month(f["test_month"], -1))
        assert f["selection"]["splits"]["train"]["last_arrival"] < val_start.isoformat()
        assert f["selection"]["splits"]["validation"]["first_arrival"] >= val_start.isoformat()
        assert f["selection"]["splits"]["validation"]["last_arrival"] < start.isoformat()
        assert f["trained_on"]["last_arrival"] < start.isoformat()
        assert f["test"]["first_arrival"] >= start.isoformat()
        assert f["all_rows"][-1]["band"] == "all"
    assert folds[-1]["test"]["last_arrival"] <= "2026-04-20T23:59:59"
    pooled_n = res["pooled"]["all_rows"][-1]["hybrid"]["n"]
    assert pooled_n == sum(f["all_rows"][-1]["hybrid"]["n"] for f in folds)

    final = res["final"]
    assert final["trained_on"]["first_arrival"] >= "2026-01-01"
    assert final["trained_on"]["last_arrival"] >= folds[-1]["test"]["last_arrival"]
    # the saved model is one score_eta can load: hybrid, bands and typical errors per band
    meta = json.loads(next(Path(res["model_path"]).joinpath("metadata").glob("part-*")).read_text())
    assert meta["label"] == "minutes_to_arrival" and meta["target"] == "residual"
    assert meta["hybrid"]["cutoff_min"] == final["hybrid"]["cutoff_min"]
    errors = L.typical_errors(meta["selection"], meta["evaluation_config"]["bands_min"])
    assert len(errors) == len(cfg.bands_min)
    assert all(e == e for e in errors)  # no NaN: every band had backtest snapshots
    # the report is kept next to the model: on school the driver's own disk goes with its pod
    report = next(Path(res["model_path"]).joinpath("report").glob("part-*")).read_text()
    assert report.startswith("# ETA monthly backtest, full year")
    assert job.saved_versions(spark, str(tmp / "m")) == [Path(res["model_path"]).name]


def test_a_band_without_backtest_snapshots_is_named():
    from training import evaluate_eta as job

    rows = [
        {"band": "0-30 min", "hybrid": {"n": 3}},
        {"band": "24 h+", "hybrid": {"n": 0}},
        {"band": "all", "hybrid": {"n": 3}},
    ]
    # the stage then refuses to save the model: its typical error there would be NaN
    assert job.empty_bands(rows) == ["24 h+"]


def test_the_monthly_stage_never_writes_into_the_committed_results(monkeypatch):
    from training import evaluate_eta as job

    monkeypatch.setattr("sys.argv", ["evaluate_eta", "monthly", "--input", "x"])
    monkeypatch.setattr(job.SparkSession, "builder", None)  # never reached
    with pytest.raises(SystemExit):
        job.main()


def test_no_saved_version_in_a_new_or_empty_model_folder(spark, tmp_path):
    from training import evaluate_eta as job

    assert job.saved_versions(spark, str(tmp_path / "missing")) == []
    (tmp_path / "models" / "_tmp-v=20261213T000000Z").mkdir(parents=True)  # a run that died
    assert job.saved_versions(spark, str(tmp_path / "models")) == []


def test_the_monthly_stage_runs_once(tmp_path, monkeypatch):
    from training import evaluate_eta as job

    (tmp_path / "monthly.json").write_text("{}")
    monkeypatch.setattr(
        "sys.argv", ["evaluate_eta", "monthly", "--input", "x", "--out-dir", str(tmp_path)]
    )
    monkeypatch.setattr(job.SparkSession, "builder", None)  # never reached
    with pytest.raises(SystemExit, match="once"):
        job.main()
