"""The ETA training table (common.eta_dataset) and the training path (training.train_eta)."""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F

from common import eta_dataset as eta
from common.config import get_port, load_ports
from common.model_paths import latest_version

PORT = get_port(load_ports(), "dkebj")
ARRIVAL = datetime(2026, 10, 3, 12, 0, 0)
SEA = (55.40, 8.20)  # outside the harbour zone
IN_HARBOUR = (55.465, 8.44)  # inside esbjerg_r1.PORT_ZONE

POSITION_DDL = (
    "mmsi string, ts timestamp, lat double, lon double, sog double, cog double, nav string, "
    "draught double"
)
ARRIVAL_DDL = (
    "block int, mmsi string, name string, type string, length double, large boolean, "
    "arrival timestamp"
)
ETA_DDL = "mmsi string, eta_ts timestamp, eta_dt timestamp, day string, line_no long"


def _positions(spark: SparkSession, rows: list[tuple]) -> object:
    return spark.createDataFrame(rows, POSITION_DDL)


def _arrivals(spark: SparkSession, rows: list[tuple]) -> object:
    return spark.createDataFrame(rows, ARRIVAL_DDL)


def _approach(mmsi: str, arrival: datetime, hours: float, every_min: int = 10) -> list[tuple]:
    """Positions every `every_min` minutes for `hours` before `arrival`, moving at 10 knots."""
    steps = int(hours * 60 / every_min)
    return [
        (mmsi, arrival - timedelta(minutes=every_min * k), SEA[0], SEA[1], 10.0, 90.0, None, 7.0)
        for k in range(steps, 0, -1)
    ]


def test_one_snapshot_per_bucket_with_the_right_label(spark):
    positions = _positions(spark, _approach("219000001", ARRIVAL, hours=3))
    arrivals = _arrivals(spark, [(1, "219000001", "A", "Cargo", 120.0, True, ARRIVAL)])

    snaps = eta.snapshots(positions, arrivals, PORT, every_minutes=30).orderBy("lead_bucket")
    rows = snaps.collect()

    assert [r.lead_bucket for r in rows] == [0, 1, 2, 3, 4, 5, 6]
    # the latest position in each bucket: 10, 30, 60, ... minutes before the arrival
    assert [(ARRIVAL - r.snapshot_ts).total_seconds() / 60 for r in rows] == [
        10,
        30,
        60,
        90,
        120,
        150,
        180,
    ]
    assert rows[0].distance_to_port_nm == pytest.approx(8.9, abs=0.2)
    assert rows[0].sog_mean_30min == pytest.approx(10.0)


def test_positions_outside_the_lead_window_or_after_arrival_are_ignored(spark):
    rows = _approach("219000001", ARRIVAL, hours=60, every_min=60)
    rows.append(("219000001", ARRIVAL + timedelta(minutes=5), *SEA, 10.0, 90.0, None, 7.0))
    arrivals = _arrivals(spark, [(1, "219000001", "A", "Cargo", 120.0, True, ARRIVAL)])

    snaps = eta.snapshots(_positions(spark, rows), arrivals, PORT, max_lead_hours=48)
    leads = [(ARRIVAL - r.snapshot_ts).total_seconds() / 3600 for r in snaps.collect()]

    assert max(leads) <= 48
    assert min(leads) > 0


def test_a_second_visit_does_not_use_the_stay_in_port(spark):
    first = ARRIVAL
    second = ARRIVAL + timedelta(hours=20)
    rows = _approach("219000001", first, hours=2)
    # in port after the first arrival, then out to sea, then the second approach
    rows += [
        ("219000001", first + timedelta(hours=h), *IN_HARBOUR, 0.0, 0.0, "Moored", 7.0)
        for h in (1, 2, 3)
    ]
    rows += _approach("219000001", second, hours=2)
    arrivals = _arrivals(
        spark,
        [
            (1, "219000001", "A", "Cargo", 120.0, True, first),
            (1, "219000001", "A", "Cargo", 120.0, True, second),
        ],
    )

    snaps = eta.snapshots(_positions(spark, rows), arrivals, PORT).where(
        F.col("arrival") == F.lit(second)
    )
    times = [r.snapshot_ts for r in snaps.collect()]

    assert times
    assert all(t > first + timedelta(hours=3) for t in times)


def test_broadcast_eta_is_never_taken_from_the_future(spark):
    positions = _positions(spark, _approach("219000001", ARRIVAL, hours=2))
    arrivals = _arrivals(spark, [(1, "219000001", "A", "Cargo", 120.0, True, ARRIVAL)])
    eta_early = ARRIVAL - timedelta(hours=1, minutes=45)  # sent 105 minutes before arrival
    eta_late = ARRIVAL - timedelta(minutes=20)  # sent 20 minutes before arrival
    etas = spark.createDataFrame(
        [
            ("219000001", eta_early, ARRIVAL + timedelta(hours=2), "2026-10-03", 1),
            ("219000001", eta_late, ARRIVAL + timedelta(minutes=10), "2026-10-03", 2),
        ],
        ETA_DDL,
    )

    table = eta.build(positions, arrivals, etas, PORT, every_minutes=30)
    by_lead = {r.lead_bucket: r for r in table.collect()}

    # 60 minutes before (bucket 2): only the early ETA had been sent
    assert by_lead[2].eta_broadcast == ARRIVAL + timedelta(hours=2)
    assert by_lead[2].delay_minutes == pytest.approx(-120.0)
    # 30 minutes before (bucket 1): still the early one; the late one is 10 minutes in the future
    assert by_lead[1].eta_broadcast == ARRIVAL + timedelta(hours=2)
    assert by_lead[1].minutes_to_arrival == pytest.approx(30.0)
    assert by_lead[1].broadcast_minutes_to_arrival == pytest.approx(150.0)
    # 10 minutes before (bucket 0): the late one has been sent and replaces it
    assert by_lead[0].eta_broadcast == ARRIVAL + timedelta(minutes=10)
    assert by_lead[0].eta_sent_ts == eta_late
    assert list(table.columns) == eta.OUTPUT_COLUMNS


def test_snapshots_without_any_eta_keep_a_null_delay(spark):
    positions = _positions(spark, _approach("219000001", ARRIVAL, hours=1, every_min=30))
    arrivals = _arrivals(spark, [(1, "219000001", "A", "Cargo", 120.0, True, ARRIVAL)])
    etas = spark.createDataFrame([], ETA_DDL)

    rows = eta.build(positions, arrivals, etas, PORT).collect()

    assert rows
    assert all(r.eta_broadcast is None and r.delay_minutes is None for r in rows)
    assert all(r.minutes_to_arrival > 0 for r in rows)


def test_time_split_keeps_each_arrival_on_one_side_and_validation_later(spark):
    rows = [
        Row(arrival=datetime(2026, 10, d, 12), snapshot=k) for d in range(1, 11) for k in range(3)
    ]
    df = spark.createDataFrame(rows)

    train, validation, cutoff = eta.time_split(df, 0.2)

    train_arrivals = {r.arrival for r in train.collect()}
    validation_arrivals = {r.arrival for r in validation.collect()}
    assert not train_arrivals & validation_arrivals
    assert max(train_arrivals) < min(validation_arrivals) == cutoff
    assert len(validation_arrivals) == 2
    assert train.count() + validation.count() == df.count()


def test_baseline_errors_per_bucket_and_overall(spark):
    df = spark.createDataFrame(
        [(0, 20.0, 30.0, None), (0, 25.0, 15.0, 25.0), (1, 50.0, 60.0, 40.0)],
        "lead_bucket int, minutes_to_arrival double, broadcast_minutes_to_arrival double, "
        "distance_speed_minutes double",
    )

    rows = {(r.prediction, r.lead_bucket): r for r in eta.baseline_errors(df).collect()}

    assert rows[("broadcast_minutes_to_arrival", None)].n == 3
    assert rows[("broadcast_minutes_to_arrival", None)].mae_min == pytest.approx(10.0)
    assert rows[("distance_speed_minutes", 0)].n == 1  # the row without a value is left out
    assert rows[("distance_speed_minutes", 0)].mae_min == pytest.approx(0.0)
    assert rows[("distance_speed_minutes", None)].mae_min == pytest.approx(5.0)


def _training_table(spark: SparkSession, arrivals: int = 30):
    rows = []
    for n in range(arrivals):
        arrival = datetime(2026, 10, 1, 0) + timedelta(hours=7 * n)
        mmsi = str(219000000 + n)
        for bucket in range(4):
            minutes = 30.0 * bucket + 15.0
            row = {c: None for c in eta.OUTPUT_COLUMNS}
            row.update(
                block=1,
                mmsi=mmsi,
                arrival=arrival,
                snapshot_ts=arrival - timedelta(minutes=minutes),
                lead_bucket=bucket,
                distance_to_port_nm=minutes / 6.0,  # 10 knots
                sog=10.0,
                sog_mean_30min=10.0,
                cog=90.0,
                length=100.0 + n,
                draught=None,  # never known: the training job must leave it out
                broadcast_minutes_to_arrival=minutes + 30.0,
                hour_of_day=float(arrival.hour),
                day_of_week=float(arrival.isoweekday() % 7 + 1),
                type="Cargo" if n % 2 else "Tanker",
                nav=None,
                large=True,
                distance_speed_minutes=minutes,
                minutes_to_arrival=minutes,
                delay_minutes=-30.0,
                month="2026-10",
            )
            rows.append(row)
    schema = (
        "block int, mmsi string, name string, arrival timestamp, snapshot_ts timestamp, "
        "lead_bucket int, lat double, lon double, distance_to_port_nm double, sog double, "
        "sog_mean_30min double, cog double, length double, draught double, "
        "broadcast_minutes_to_arrival double, hour_of_day double, day_of_week double, "
        "type string, nav string, large boolean, eta_broadcast timestamp, eta_sent_ts timestamp, "
        "distance_speed_minutes double, minutes_to_arrival double, delay_minutes double, "
        "month string"
    )
    return spark.createDataFrame([tuple(r[c] for c in eta.OUTPUT_COLUMNS) for r in rows], schema)


def test_training_path_fits_scores_and_saves_a_complete_version(spark, tmp_path: Path):
    from training import train_eta

    data = _training_table(spark)
    train, validation, _ = eta.time_split(data, 0.2)

    numeric = train_eta.usable_numeric_features(train)
    assert "draught" not in numeric
    model = train_eta.fit_model(train, "minutes_to_arrival", numeric)
    scored = train_eta.predict(model, validation)
    lower, upper = train_eta.residual_window(scored, "minutes_to_arrival", 0.7)
    errors = train_eta.validation_errors(scored, "minutes_to_arrival")

    assert lower <= upper
    overall = {r["prediction"]: r for r in errors if r["lead_bucket"] is None}
    assert set(overall) == {
        "model_minutes_to_arrival",
        "broadcast_minutes_to_arrival",
        "distance_speed_minutes",
    }
    assert overall["broadcast_minutes_to_arrival"]["mae_min"] == pytest.approx(30.0)

    root = tmp_path / "models"
    saved = train_eta.save_model(
        spark, model, {"label": "minutes_to_arrival"}, f"file://{root}", datetime(2026, 11, 30, 12)
    )
    names = [p.name for p in root.iterdir()]
    assert latest_version(names) == "v=20261130T120000Z"
    assert not [n for n in names if n.startswith("_tmp")]
    assert saved.endswith("v=20261130T120000Z")
    metadata = json.loads(
        next((root / "v=20261130T120000Z" / "metadata").glob("part-*")).read_text()
    )
    assert metadata["label"] == "minutes_to_arrival"


def test_build_works_on_the_arrivals_analysis_output(spark):
    """End to end on standardized rows: the R1 arrival rules, then the training table."""
    from common import esbjerg_r1 as r1

    arrival = datetime(2026, 10, 3, 12, 0)
    rows = []
    start = arrival - timedelta(hours=3)
    for k in range(48):  # every 5 minutes: 3 hours at sea, then in the harbour
        ts = start + timedelta(minutes=5 * k)
        pos = SEA if ts < arrival else IN_HARBOUR
        row = {c: None for c in r1.STANDARDIZED_SCHEMA.fieldNames()}
        row.update(
            ts=ts,
            mobile="Class A",
            mmsi="219000001",
            lat=pos[0],
            lon=pos[1],
            sog=10.0 if ts < arrival else 0.0,
            name="SHIP",
            shiptype="Cargo",
            length=150.0,
            draught=8.0,
            eta="03/10/2026 13:00:00",
            day=ts.strftime("%Y-%m-%d"),
            line_no=k,
            chunk=0,
        )
        rows.append(row)
    std = spark.createDataFrame(rows, r1.STANDARDIZED_SCHEMA)
    days = ["2026-10-03"]

    positions = r1.class_a_thinned(std, days)
    arrivals, _, _ = r1.detect(positions)
    table = eta.build(positions, arrivals, r1.eta_messages(std, days), PORT)
    out = table.orderBy("lead_bucket").collect()

    assert [r.arrival for r in arrivals.collect()] == [arrival]
    assert [r.lead_bucket for r in out] == list(range(7))  # 09:00 is exactly 3 h out: bucket 6
    assert out[0].minutes_to_arrival == pytest.approx(5.0)
    assert out[0].delay_minutes == pytest.approx(-60.0)  # it said 13:00 and came at 12:00
    assert out[0].type == "Cargo"
    assert out[0].month == "2026-10"
