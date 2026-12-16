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


def test_wind_buckets_follow_the_beaufort_steps(spark):
    df = spark.createDataFrame(
        [(v,) for v in (0.0, 10.9, 11.0, 21.9, 33.9, 34.0, None)], "v double"
    )

    got = [r.b for r in df.select(wx.wind_bucket(F.col("v")).alias("b")).collect()]

    assert got == ["0-11 kn", "0-11 kn", "11-17 kn", "17-22 kn", "28-34 kn", "34+ kn", None]
    assert wx.bucket_labels(wx.WIND_EDGES, "kn") == [
        "0-11 kn",
        "11-17 kn",
        "17-22 kn",
        "22-28 kn",
        "28-34 kn",
        "34+ kn",
    ]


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


# ------------------------------------------------------------------ lateness by weather (M3)
_SNAPSHOT = (
    "mmsi string, arrival timestamp, snapshot_ts timestamp, minutes_to_arrival double, "
    "broadcast_minutes_to_arrival double, delay_minutes double, type string, length double, "
    "wind_speed_kn double, wind_gust_kn double, wave_height_m double, wave_period_s double"
)


def _snapshot(mmsi, lead, delay, *, wind=5.0, wave=0.5, ship_type="Cargo", length=120.0, eta=True):
    """A snapshot `lead` min before an arrival that came `delay` min after the crew ETA."""
    arrival = datetime(2026, 10, 3, 12) + timedelta(days=int(mmsi))
    return (
        str(mmsi),
        arrival,
        arrival - timedelta(minutes=lead),
        float(lead),
        float(lead - delay) if eta else None,  # crew ETA minus snapshot time
        float(delay) if eta else None,
        ship_type,
        length,
        wind,
        wind + 5,
        wave,
        4.0,
    )


def test_one_row_per_arrival_the_snapshot_nearest_the_arrival_with_a_crew_eta(spark):
    rows = [
        _snapshot(1, 5, 20, eta=False),  # nearest, but the crew sent no ETA: skipped
        _snapshot(1, 35, 20, wind=12.0),  # the nearest with a crew ETA: taken
        _snapshot(1, 65, 20, wind=30.0),  # further out
        _snapshot(2, 10, -40),
        _snapshot(3, 90, 15),  # only seen 90 min out: outside the 60 min window
        _snapshot(4, 10, 6000),  # crew ETA 100 h before the arrival: left over, not lateness
        _snapshot(5, 10, 300),  # crew ETA passed 290 min ago: late, stays in
    ]
    df = spark.createDataFrame(rows, _SNAPSHOT)

    out = {r.mmsi: r for r in wx.delay_per_arrival(df).collect()}

    assert set(out) == {"1", "2", "5"}
    assert out["1"].minutes_to_arrival == 35.0 and out["1"].wind_speed_kn == 12.0
    assert out["5"].delay_minutes == 300.0 and out["5"].broadcast_minutes_to_arrival == -290.0


def test_a_lead_reads_the_crew_eta_that_long_before_the_arrival(spark):
    rows = [_snapshot(1, 20, 5), _snapshot(1, 185, 40, wave=2.5), _snapshot(1, 215, 70)]
    df = spark.createDataFrame(rows, _SNAPSHOT)

    out = wx.delay_per_arrival(df, lead_min=180).collect()

    assert [(r.minutes_to_arrival, r.delay_minutes, r.wave_height_m) for r in out] == [
        (185.0, 40.0, 2.5)
    ]


def test_delay_by_bucket_gives_n_mean_median_and_p90_and_lists_empty_buckets(spark):
    calm = [_snapshot(n, 10, d, wave=0.5) for n, d in enumerate([-30, -10, 0, 10, 130], start=1)]
    rough = [_snapshot(9, 10, 50, wave=2.4)]
    arrivals = wx.delay_per_arrival(spark.createDataFrame(calm + rough, _SNAPSHOT))

    rows = wx.delay_by_bucket(arrivals, "wave_height_m", wx.WAVE_EDGES, "m")

    assert [r["bucket"] for r in rows] == ["0-1 m", "1-1.5 m", "1.5-2 m", "2-3 m", "3+ m"]
    assert rows[0] == {
        "bucket": "0-1 m",
        "n": 5,
        "ships": 5,
        "mean_delay_min": 20.0,
        "median_delay_min": 0.0,
        "p90_delay_min": 82.0,  # between 10 and 130, linear: 10 + 0.6 * 120
        "small_n": True,
    }
    assert rows[1]["n"] == 0 and rows[1]["median_delay_min"] is None
    assert rows[3]["n"] == 1 and rows[3]["mean_delay_min"] == 50.0


def test_weather_delay_document_has_all_vessels_and_merchant_only(spark):
    from common.config import get_port, load_ports
    from jobs import weather_delay as job

    rows = [
        _snapshot(1, 10, 20, wind=5.0, ship_type="Cargo", length=120.0),
        _snapshot(2, 10, 60, wind=25.0, ship_type="Tanker", length=50.0),
        _snapshot(3, 10, -90, wind=25.0, ship_type="Cargo", length=49.0),  # too short
        _snapshot(4, 10, -120, wind=5.0, ship_type="HSC", length=25.0),
        _snapshot(5, 10, 5, wind=5.0, ship_type="Passenger", length=None),  # length unknown
    ]
    port = get_port(load_ports(), "dkebj")

    doc = job.document(
        spark.createDataFrame(rows, _SNAPSHOT),
        port,
        source="test",
        lead_min=0.0,
        within_min=60.0,
        eta_window_min=4320.0,
        now=datetime(2026, 12, 17, 12, 0),
    )

    assert json.loads(json.dumps(doc)) == doc  # plain JSON
    assert set(doc["groups"]) == set(job.GROUPS)
    assert doc["groups"]["all"]["arrivals"] == 5
    assert doc["groups"]["merchant"]["arrivals"] == 2
    assert doc["groups"]["merchant"]["median_delay_min"] == 40.0
    wind = {r["bucket"]: r for r in doc["groups"]["merchant"]["wind"]}
    assert wind["0-11 kn"]["n"] == 1 and wind["22-28 kn"]["median_delay_min"] == 60.0
    assert [r["bucket"] for r in doc["groups"]["all"]["waves"]] == wx.bucket_labels(
        wx.WAVE_EDGES, "m"
    )
    assert doc["weather"]["point"] == {"lat": port.open_meteo_lat, "lon": port.open_meteo_lon}
    assert "one Open-Meteo lookup point" in doc["weather"]["note"]
    assert doc["arrivals_in_table"] == 5


def test_weather_delay_writes_one_json_line(spark, tmp_path: Path):
    from jobs import weather_delay as job

    doc = {"name": job.NAME, "groups": {"all": {"arrivals": 3}}}
    job.write(spark, doc, str(tmp_path / "out"))

    parts = list((tmp_path / "out").glob("part-*"))
    assert len(parts) == 1
    assert json.loads(parts[0].read_text()) == doc
