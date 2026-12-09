"""Open-Meteo files to hourly weather, the snapshot join, and the with/without comparison."""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from common import weather as wx

HOURS = ["2026-10-03T11:00", "2026-10-03T12:00", "2026-10-03T13:00"]


def _files(tmp_path: Path) -> tuple[str, str]:
    wind = {
        "hourly": {
            "time": HOURS,
            "wind_speed_10m": [10.0, 20.0, 30.0],
            "wind_gusts_10m": [15.0, 25.0, 35.0],
            "wind_direction_10m": [270, 280, 290],
        }
    }
    waves = {
        "hourly": {
            "time": HOURS,
            "wave_height": [0.5, 1.2, 2.5],
            "wave_period": [4.0, 5.0, 6.0],
            "wave_direction": [260, 270, 280],
        }
    }
    (tmp_path / "wind.json").write_text(json.dumps(wind))
    (tmp_path / "waves.json").write_text(json.dumps(waves))
    return str(tmp_path / "wind.json"), str(tmp_path / "waves.json")


def test_open_meteo_files_become_one_row_per_hour(spark, tmp_path: Path):
    weather = wx.read_open_meteo(spark, *_files(tmp_path)).orderBy("hour").collect()

    assert [r.hour for r in weather] == [datetime(2026, 10, 3, h) for h in (11, 12, 13)]
    assert [r.wind_speed_kn for r in weather] == [10.0, 20.0, 30.0]
    assert [r.wave_height_m for r in weather] == [0.5, 1.2, 2.5]


def test_a_snapshot_gets_the_hour_it_falls_in_never_a_later_one(spark, tmp_path: Path):
    weather = wx.read_open_meteo(spark, *_files(tmp_path))
    snaps = spark.createDataFrame(
        [(1, datetime(2026, 10, 3, 12, 0)), (2, datetime(2026, 10, 3, 12, 59)), (3, None)],
        "id int, snapshot_ts timestamp",
    )

    out = {r.id: r for r in wx.with_weather(snaps, weather).collect()}

    assert out[1].wave_height_m == 1.2  # exactly on the hour
    assert out[2].wave_height_m == 1.2  # 12:59 still uses 12:00, not 13:00
    assert out[3].wave_height_m is None
    assert set(wx.WEATHER_FEATURES) <= set(wx.with_weather(snaps, weather).columns)


def test_without_weather_keeps_the_same_columns_as_null(spark):
    df = wx.without_weather(spark.createDataFrame([(1,)], "id int"))

    assert df.columns == ["id", *wx.WEATHER_FEATURES]
    assert all(v is None for v in df.first()[1:])


def test_wave_buckets(spark):
    df = spark.createDataFrame([(h,) for h in (0.2, 1.0, 1.7, 2.0, 4.0, None)], "h double")

    got = [r.b for r in df.select(wx.wave_bucket(F.col("h")).alias("b")).collect()]

    assert got == ["0-1 m", "1-1.5 m", "1.5-2 m", "2-3 m", "3+ m", None]


def test_delay_by_waves_medians_per_bucket(spark):
    rows = [
        ("1", datetime(2026, 10, 3, 12), 0.5, -10.0, 60.0, 50.0),
        ("2", datetime(2026, 10, 3, 13), 0.6, -10.0, 60.0, 50.0),
        ("3", datetime(2026, 10, 3, 14), 2.5, 40.0, 90.0, 50.0),
        ("4", datetime(2026, 10, 3, 15), None, 99.0, 99.0, 0.0),  # no weather: left out
    ]
    df = spark.createDataFrame(
        rows,
        "mmsi string, arrival timestamp, wave_height_m double, delay_minutes double, "
        "minutes_to_arrival double, distance_speed_minutes double",
    )

    out = {r.waves: r for r in wx.delay_by_waves(df).collect()}

    assert set(out) == {"0-1 m", "2-3 m"}
    assert out["0-1 m"].arrivals == 2
    assert out["0-1 m"].crew_eta_late_min == -10.0
    assert out["2-3 m"].slower_than_distance_speed_min == 40.0


def test_compare_weather_fits_both_models_on_the_same_rows(spark):
    from tests.test_eta_dataset import _training_table

    from common import eta_dataset as eta
    from training import train_eta

    # Waves add time on top of distance / speed, so only the weather model can learn it.
    data = _training_table(spark, arrivals=40)
    wave = (F.col("mmsi").cast("long") % 4).cast("double")
    data = (
        data.withColumn("wave_height_m", wave)
        .withColumn("wind_speed_kn", wave * 8)
        .withColumn("wind_gust_kn", wave * 10)
        .withColumn("wave_period_s", wave + 3)
        .withColumn("minutes_to_arrival", F.col("minutes_to_arrival") + 30 * wave)
    )
    train, validation, _ = eta.time_split(data, 0.25)

    model_base, model_wx, errors, numeric = train_eta.compare_weather(
        train, validation, "minutes_to_arrival"
    )

    overall = {r["prediction"]: r for r in errors if r["lead_bucket"] is None}
    assert set(overall) == {
        "model_without_weather",
        "model_without_weather_on_eta_rows",
        "model_with_weather",
        "model_with_weather_on_eta_rows",
        "broadcast_minutes_to_arrival",
        "distance_speed_minutes",
    }
    assert overall["model_without_weather"]["n"] == overall["model_with_weather"]["n"]
    assert "wave_height_m" in numeric
    assert overall["model_with_weather"]["mae_min"] < overall["model_without_weather"]["mae_min"]
    assert model_base is not model_wx


@pytest.mark.parametrize("missing", wx.WEATHER_FEATURES)
def test_with_weather_only_drops_rows_missing_any_feature(spark, missing):
    from training import train_eta

    ddl = ", ".join(f"{c} double" for c in wx.WEATHER_FEATURES)
    full = spark.createDataFrame([tuple(1.0 for _ in wx.WEATHER_FEATURES)], ddl)
    partial = spark.createDataFrame(
        [tuple(None if c == missing else 1.0 for c in wx.WEATHER_FEATURES)], ddl
    )

    assert train_eta.with_weather_only(full).count() == 1
    assert train_eta.with_weather_only(partial).count() == 0


# ------------------------------------------------------------------ live forecasts (outlook)
FC_DDL = "port string, product string, fetched_at timestamp, payload string"


def _response(start: str, values: dict[str, list]) -> str:
    """An Open-Meteo forecast body: hourly arrays from `start`, one hour apart."""
    first = datetime.fromisoformat(start)
    n = len(next(iter(values.values())))
    times = [(first + timedelta(hours=k)).strftime("%Y-%m-%dT%H:%M") for k in range(n)]
    return json.dumps({"hourly_units": {"time": "iso8601"}, "hourly": {"time": times, **values}})


def _forecast_rows(spark, rows):
    return spark.createDataFrame(rows, FC_DDL)


def test_forecast_payloads_become_one_row_per_product_and_hour(spark):
    raw = _forecast_rows(
        spark,
        [
            (
                "dkebj",
                "wind",
                datetime(2026, 12, 9, 9, 18),
                _response(
                    "2026-12-09T00:00",
                    {
                        "wind_speed_10m": [10.0, 12.0],
                        "wind_gusts_10m": [15.0, 41.0],
                        "wind_direction_10m": [200, 210],
                        "pressure_msl": [1010.0, 1011.0],
                    },
                ),
            ),
            (
                "dkebj",
                "marine",
                datetime(2026, 12, 9, 9, 18),
                _response(
                    "2026-12-09T00:00", {"wave_height": [0.9, 1.6], "wave_period": [5.0, 5.5]}
                ),
            ),
        ],
    )
    rows = wx.parse_forecasts(raw).orderBy("product", "hour").collect()

    assert [(r.product, r.hour.hour) for r in rows] == [
        ("marine", 0),
        ("marine", 1),
        ("wind", 0),
        ("wind", 1),
    ]
    assert rows[1].wave_height_m == 1.6 and rows[1].wind_gust_kn is None
    assert rows[3].wind_gust_kn == 41.0 and rows[3].wave_height_m is None
    assert rows[3].wind_dir_deg == 210.0


def test_outlook_takes_the_newest_forecast_issued_by_t_and_flags_the_limits(spark):
    t = datetime(2026, 12, 9, 10)

    def wind(fetched, gusts):
        return (
            "dkebj",
            "wind",
            fetched,
            _response(
                "2026-12-09T09:00",
                {
                    "wind_speed_10m": [10.0] * len(gusts),
                    "wind_gusts_10m": gusts,
                    "wind_direction_10m": [200] * len(gusts),
                },
            ),
        )

    marine = (
        "dkebj",
        "marine",
        datetime(2026, 12, 9, 9, 18),
        _response(
            "2026-12-09T09:00",
            {"wave_height": [1.0, 1.4, 1.5, 2.0], "wave_period": [5.0, 5.0, 6.0, 6.0]},
        ),
    )
    raw = _forecast_rows(
        spark,
        [
            wind(datetime(2026, 12, 9, 8, 18), [99.0, 99.0, 99.0, 99.0]),  # older: not used
            wind(datetime(2026, 12, 9, 9, 18), [20.0, 30.0, 39.0, 45.0]),  # newest by t
            wind(datetime(2026, 12, 9, 10, 18), [1.0, 1.0, 1.0, 1.0]),  # after t: not used
            marine,
        ],
    )
    rows = wx.outlook(wx.parse_forecasts(raw), t, 2, gust_limit_kn=39, wave_limit_m=1.5).collect()

    # hours t and t + 1 only (the 09:00 hour is before t, 12:00 is past the 2 h)
    assert [r.hour for r in rows] == [t, t + timedelta(hours=1)]
    assert [r.wind_gust_kn for r in rows] == [30.0, 39.0]
    assert [r.wave_height_m for r in rows] == [1.4, 1.5]
    assert [(r.gust_over, r.wave_over) for r in rows] == [(False, False), (True, True)]
    assert all(r.issued_at == datetime(2026, 12, 9, 9, 18) for r in rows)
