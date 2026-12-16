"""The with / without / placebo weather comparison (training.weather_experiment, M3)."""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pytest
from pyspark.sql import functions as F

from common import eta_eval as ev
from common import weather as wx
from training import weather_experiment as X

CFG = ev.load_eta_eval()
SEL = {"hybrid": {"cutoff_min": 240.0, "min_closing_kn": 2.0}, "fallback": {"cells": []}}


def _hourly(spark, hours: int, start: datetime = datetime(2026, 10, 1)):
    """An hourly weather table whose four values are all the hour's index."""
    rows = [(start + timedelta(hours=k), *[float(k)] * 4) for k in range(hours)]
    return spark.createDataFrame(rows, ["hour", *wx.WEATHER_FEATURES])


def test_placebo_is_the_weather_of_a_later_hour_and_wraps_around(spark):
    weather = _hourly(spark, 48)
    snaps = spark.createDataFrame(
        [(1, datetime(2026, 10, 1, 3, 40)), (2, datetime(2026, 10, 2, 22, 5))],
        "id int, snapshot_ts timestamp",
    )

    out = {r.id: r for r in X.with_placebo(wx.with_weather(snaps, weather), weather, 5).collect()}

    assert out[1].wind_speed_kn == 3.0  # the real weather is untouched
    assert out[1].placebo_wind_speed_kn == 8.0  # hour 3 gets hour 3 + 5
    assert out[2].wind_speed_kn == 46.0
    assert out[2].placebo_wind_speed_kn == 3.0  # hour 46 + 5 wraps to hour 3
    assert out[2].placebo_wave_period_s == 3.0
    assert set(X.PLACEBO_FEATURES) <= set(out[1].asDict())


def test_placebo_keeps_the_values_and_only_moves_them(spark):
    weather = _hourly(spark, 24)
    snaps = spark.createDataFrame(
        [(datetime(2026, 10, 1, h, 30),) for h in range(24)], "snapshot_ts timestamp"
    )

    out = X.with_placebo(wx.with_weather(snaps, weather), weather, 7).collect()

    assert sorted(r.placebo_wave_height_m for r in out) == sorted(r.wave_height_m for r in out)
    assert all(r.placebo_wave_height_m != r.wave_height_m for r in out)


def test_placebo_refuses_weather_with_a_missing_hour(spark):
    weather = _hourly(spark, 24).where(F.hour("hour") != 5)
    with pytest.raises(ValueError, match="every hour once"):
        X.with_placebo(spark.createDataFrame([], "snapshot_ts timestamp"), weather, 7)


def test_the_three_models_differ_only_in_the_four_weather_columns():
    chosen = {"numeric": ["sog", "cog"], "categorical": ["type", "nav"]}

    f = X.features_of(chosen)

    assert f["without"] == chosen
    assert f["with"]["numeric"] == ["sog", "cog", *wx.WEATHER_FEATURES]
    assert f["placebo"]["numeric"] == ["sog", "cog", *X.PLACEBO_FEATURES]
    assert f["with"]["categorical"] == f["placebo"]["categorical"] == ["type", "nav"]
    assert chosen["numeric"] == ["sog", "cog"]  # the selection is not changed in place


def test_folds_train_only_on_arrivals_before_the_ones_they_score(spark):
    days = [datetime(2026, 8, 5) + timedelta(days=4 * k) for k in range(28)]  # 5 Aug to 21 Nov
    df = spark.createDataFrame(
        [(str(k), d) for k, d in enumerate(days)], "mmsi string, arrival timestamp"
    )

    folds = X.folds_of(df, CFG)

    assert [f["name"] for f in folds] == [
        "validation",
        "test",
        "backtest 2026-09-01",
        "backtest 2026-10-01",
    ]
    assert [f["role"] for f in folds] == ["validation", "test", "backtest", "backtest"]
    for f in folds:
        assert f["train"].count() > 0 and f["score"].count() > 0
        last_train = f["train"].agg(F.max("arrival")).first()[0]
        first_score = f["score"].agg(F.min("arrival")).first()[0]
        assert last_train < first_score
    by_name = {f["name"]: f for f in folds}
    assert by_name["test"]["train"].count() == (
        by_name["validation"]["train"].count() + by_name["validation"]["score"].count()
    )


def test_paired_difference_is_of_the_same_rows_and_ships():
    rng = np.random.default_rng(1)
    a = rng.uniform(0, 100, 200)
    ships = np.array([f"s{k % 20}" for k in range(200)], dtype=object)

    same = X.paired_difference(a, a, ships, 200, 7)
    lower = X.paired_difference(a, a - 5.0, ships, 200, 7)

    assert same["mean"] == 0.0 and same["mean_lo"] == 0.0 and same["mean_hi"] == 0.0
    assert lower["mean"] == pytest.approx(-5.0)
    # b is a - 5 on every row, so every resample gives exactly -5: no width at all
    assert lower["mean_lo"] == pytest.approx(-5.0) and lower["mean_hi"] == pytest.approx(-5.0)
    assert lower["median"] == pytest.approx(-5.0)
    assert lower["median_lo"] == pytest.approx(-5.0) and lower["median_hi"] == pytest.approx(-5.0)
    assert X.paired_difference(a, a - 5.0, ships, 200, 7) == lower  # repeatable


def test_paired_difference_of_noise_has_an_interval_around_zero():
    rng = np.random.default_rng(2)
    a = rng.uniform(0, 100, 400)
    b = a + rng.normal(0, 30, 400)
    ships = np.array([f"s{k % 40}" for k in range(400)], dtype=object)

    d = X.paired_difference(np.abs(a), np.abs(b), ships, 500, 7)

    assert d["mean_lo"] < d["mean"] < d["mean_hi"]
    assert d["median_lo"] <= d["median"] <= d["median_hi"]


def _fold(name: str, role: str, without: float, with_: float, placebo: float, hi: float) -> dict:
    stats = {"without": {"mean": without}, "with": {"mean": with_}, "placebo": {"mean": placebo}}
    diff = {"with_minus_without": {"mean": with_ - without, "mean_lo": -99.0, "mean_hi": hi}}
    table = {"bands": [{"band": "all", **stats}], "differences": [{"band": "all", **diff}]}
    return {"name": name, "role": role, "model": table, "hybrid": table}


def test_weather_helps_only_when_all_four_checks_pass():
    def folds(**changes):
        base = {
            "validation": (100.0, 90.0, 100.0, -2.0),
            "test": (100.0, 95.0, 100.0, 1.0),
            "backtest 2026-09-01": (100.0, 99.0, 100.0, 1.0),
            "backtest 2026-10-01": (100.0, 101.0, 100.0, 1.0),
        }
        base.update(changes)
        return [
            _fold(n, "backtest" if n.startswith("backtest") else n, *v) for n, v in base.items()
        ]

    yes = X.decide(folds(), 0.01)
    assert yes["weather_helps"] and all(yes["checks"].values())
    assert yes["backtest_folds_where_with_is_lower"] == ["backtest 2026-09-01", "test"]
    assert yes["validation_relative_change"] == pytest.approx(-0.10)

    within_tie = X.decide(folds(validation=(100.0, 99.5, 100.0, -0.1)), 0.01)
    assert not within_tie["checks"]["1_validation_more_than_tie_rel_lower"]
    assert not within_tie["weather_helps"]

    interval_spans_zero = X.decide(folds(validation=(100.0, 90.0, 100.0, 3.0)), 0.01)
    assert not interval_spans_zero["checks"]["2_validation_interval_below_zero"]
    assert not interval_spans_zero["weather_helps"]

    worse_on_test = X.decide(folds(test=(100.0, 110.0, 100.0, 1.0)), 0.01)
    assert not worse_on_test["checks"]["3_test_and_two_of_three_backtest_folds"]

    one_fold_only = X.decide(folds(**{"backtest 2026-09-01": (100.0, 105.0, 100.0, 1.0)}), 0.01)
    assert not one_fold_only["checks"]["3_test_and_two_of_three_backtest_folds"]

    placebo_as_good = X.decide(folds(validation=(100.0, 90.0, 89.0, -2.0)), 0.01)
    assert not placebo_as_good["checks"]["4_better_than_placebo_on_validation"]
    assert not placebo_as_good["weather_helps"]


def test_every_model_is_scored_on_the_same_rows_and_the_tables_come_out(spark, tmp_path: Path):
    from tests.test_eta_dataset import _training_table

    # Waves add time on top of distance / speed; the placebo column says nothing.
    data = _training_table(spark, arrivals=40)
    wave = (F.col("mmsi").cast("long") % 4).cast("double")
    data = (
        data.withColumn("wave_height_m", wave)
        .withColumn("wind_speed_kn", wave * 8)
        .withColumn("wind_gust_kn", wave * 10)
        .withColumn("wave_period_s", wave + 3)
        .withColumn("minutes_to_arrival", F.col("minutes_to_arrival") + 30 * wave)
    )
    for c in X.PLACEBO_FEATURES:
        data = data.withColumn(c, F.lit(1.0))
    chosen = {
        "numeric": ["distance_to_port_nm", "sog", "distance_speed_minutes"],
        "categorical": ["type", "nav"],
    }
    setting = {"max_depth": 3, "max_iter": 10, "weighted": True}
    cut = datetime(2026, 10, 9)
    fold = {
        "name": "validation",
        "role": "validation",
        "train": data.where(F.col("arrival") < F.lit(cut.isoformat(sep=" ")).cast("timestamp")),
        "score": data.where(F.col("arrival") >= F.lit(cut.isoformat(sep=" ")).cast("timestamp")),
    }
    cfg = ev.EvalConfig(**{**CFG.__dict__, "resamples": 50})

    result = X.run_fold(fold, setting, X.features_of(chosen), SEL, cfg)

    n = fold["score"].count()
    all_rows = next(r for r in result["model"]["bands"] if r["band"] == "all")
    assert {all_rows[m]["n"] for m in X.MODELS} == {n}  # the same rows for all three
    assert result["train"]["rows_sha256"] != result["score"]["rows_sha256"]
    assert all_rows["with"]["mean"] < all_rows["without"]["mean"]  # only it can see the waves
    diff = next(r for r in result["model"]["differences"] if r["band"] == "all")
    assert diff["with_minus_without"]["mean"] < 0
    assert diff["placebo_minus_without"]["mean"] == pytest.approx(0.0, abs=1e-6)
    # the hybrid answers ships near port with distance / speed whatever the model says
    assert set(result["hybrid"]) == {"bands", "differences"}

    whole = {"folds": [result]}
    assert "## validation, model" in X.markdown(whole)
    X.write_csv(whole, tmp_path)
    bands = (tmp_path / "bands.csv").read_text().splitlines()
    assert bands[0].startswith("fold,answer,band,method,n,arrivals,ships,median")
    assert len(bands) == 1 + 2 * 8 * 4  # answers x (7 bands + all) x (3 models + distance/speed)
    assert json.loads(json.dumps(result))["name"] == "validation"  # plain JSON
