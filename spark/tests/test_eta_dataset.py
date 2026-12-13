"""The ETA training table (common.eta_dataset) and the training path (training.train_eta)."""

from __future__ import annotations

import json
import math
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


def test_model_summary_keeps_both_source_plans(spark):
    from training.evaluate_eta import describe

    df = spark.createDataFrame(
        [(1, ARRIVAL, "dma_history", "dma_history"), (2, ARRIVAL, "dma_history_main", "dma")],
        "mmsi long, arrival timestamp, position_sources string, visit_sources string",
    )
    summary = describe(df)
    assert summary["position_sources"] == ["dma_history", "dma_history_main"]
    assert summary["visit_sources"] == ["dma", "dma_history"]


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
                destination="esbjerg",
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
        "distance_speed_minutes double, minutes_since_departure double, "
        "closing_speed_kn double, closing_minutes double, "
        "type string, nav string, destination string, wind_speed_kn double, wind_gust_kn double, "
        "wave_height_m double, wave_period_s double, "
        "large boolean, eta_broadcast timestamp, eta_sent_ts timestamp, "
        "minutes_to_arrival double, delay_minutes double, month string"
    )
    return spark.createDataFrame([tuple(r[c] for c in eta.OUTPUT_COLUMNS) for r in rows], schema)


def test_residual_target_learns_the_correction_to_distance_speed(spark):
    """Every ship takes 20 min longer than distance / speed: the residual model gets that right,
    and its predictions come back in minutes, not as a correction."""
    from training import train_eta

    data = _training_table(spark, arrivals=40).withColumn(
        "minutes_to_arrival", F.col("distance_speed_minutes") + 20.0
    )
    model = train_eta.fit_model(data, "minutes_to_arrival", target="residual")
    out = train_eta.predict(model, data, "residual").select(
        (F.col("prediction") - F.col("minutes_to_arrival")).alias("err")
    )

    assert max(abs(r.err) for r in out.collect()) < 1.0


def test_near_port_switch_only_answers_ships_heading_in_close(spark):
    """Heading in and close: distance / closing speed. Too far, too slow, sailing away or no
    heading known: the model's answer stays."""
    from training import train_eta

    data = _training_table(spark, arrivals=40)
    model = train_eta.fit_model(data, "minutes_to_arrival")
    probe = spark.createDataFrame(
        [
            (1, 40.0, 8.0),  # heading in, 40 min out: switched
            (2, 300.0, 8.0),  # heading in, but 5 h out: model
            (3, 40.0, 1.0),  # creeping: model
            (4, 2880.0, -9.0),  # sailing away: model
            (5, None, None),  # no course: model
        ],
        "id int, closing_minutes double, closing_speed_kn double",
    )
    rows = (
        data.limit(5)
        .drop("closing_minutes", "closing_speed_kn")
        .withColumn("id", F.monotonically_increasing_id().cast("int") % 5 + 1)
    )
    rows = rows.join(probe, "id")

    plain = {r.id: r.prediction for r in train_eta.predict(model, rows).collect()}
    switched = {r.id: r.prediction for r in train_eta.predict(model, rows, switch=True).collect()}

    assert switched[1] == 40.0
    assert all(switched[i] == plain[i] for i in (2, 3, 4, 5))


def test_residual_target_needs_minutes_to_arrival(spark):
    from training import train_eta

    with pytest.raises(ValueError, match="residual"):
        train_eta.fit_model(_training_table(spark), "delay_minutes", target="residual")


def test_baseline_is_capped_for_ships_lying_still(spark):
    from training import train_eta

    df = spark.createDataFrame([(30.0,), (1e6,), (None,)], "distance_speed_minutes double")
    got = [r.b for r in df.select(train_eta.baseline().alias("b")).collect()]

    assert got == [30.0, train_eta.BASELINE_CAP_MIN, train_eta.BASELINE_CAP_MIN]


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
        "model_minutes_to_arrival_on_eta_rows",
        "broadcast_minutes_to_arrival",
        "distance_speed_minutes",
    }
    assert overall["broadcast_minutes_to_arrival"]["mae_min"] == pytest.approx(30.0)
    # Judged like for like with the crew's ETA: the same rows.
    assert (
        overall["model_minutes_to_arrival_on_eta_rows"]["n"]
        == overall["broadcast_minutes_to_arrival"]["n"]
    )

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


def _std_rows(r1, track: list[tuple[datetime, tuple[float, float]]], mmsi: str, shiptype: str):
    rows = []
    for k, (ts, pos) in enumerate(track):
        row = {c: None for c in r1.STANDARDIZED_SCHEMA.fieldNames()}
        row.update(
            ts=ts,
            mobile="Class A",
            mmsi=mmsi,
            lat=pos[0],
            lon=pos[1],
            sog=0.0 if pos == IN_HARBOUR else 10.0,
            name="SHIP",
            shiptype=shiptype,
            length=150.0,
            draught=8.0,
            day=ts.strftime("%Y-%m-%d"),
            line_no=k,
            chunk=0,
        )
        rows.append(row)
    return rows


def test_every_visit_is_an_arrival_and_harbour_craft_are_left_out(spark):
    """Two visits of one ship on consecutive days both count; a pilot boat and a ship already
    inside at the start do not."""
    from common import esbjerg_r1 as r1
    from common import visits as V

    day1, day2 = datetime(2026, 10, 3, 12), datetime(2026, 10, 4, 12)

    def visit(arrival):  # 2 h at sea, then 3 h inside, then back out at sea
        t0 = arrival - timedelta(hours=2)
        return [
            (t0 + timedelta(minutes=10 * k), SEA if k < 12 else IN_HARBOUR if k < 30 else SEA)
            for k in range(36)
        ]

    in_at_start = [(day1 + timedelta(minutes=10 * k), IN_HARBOUR) for k in range(30)]
    in_at_start += [(day1 + timedelta(hours=6), SEA)]
    rows = (
        _std_rows(r1, visit(day1) + visit(day2), "219000001", "Cargo")
        + _std_rows(r1, visit(day1), "219000002", "Pilot")
        + _std_rows(r1, in_at_start, "219000003", "Cargo")
    )
    std = spark.createDataFrame(rows, r1.STANDARDIZED_SCHEMA)
    days = ["2026-10-03", "2026-10-04"]

    arrivals = eta.arrivals_from_visits(V.find_visits(std, days)).collect()

    assert sorted((r.mmsi, r.arrival) for r in arrivals) == [
        ("219000001", day1),
        ("219000001", day2),
    ]
    assert {r.type for r in arrivals} == {"Cargo"}
    # the second visit knows when the ship left after the first: its last inside row, 14:50
    by_arrival = {r.arrival: r for r in arrivals}
    assert by_arrival[day1].previous_departure is None
    assert by_arrival[day2].previous_departure == day1 + timedelta(hours=2, minutes=50)


def test_bearing_to_port_points_the_right_way(spark):
    # Esbjerg's centre is north-east of SEA, due north of a point south of it
    df = spark.createDataFrame(
        [SEA, (PORT.center_lat - 0.5, PORT.center_lon)], "lat double, lon double"
    )
    got = [
        r.b
        for r in df.select(
            eta.bearing_to_port_deg(F.col("lat"), F.col("lon"), PORT).alias("b")
        ).collect()
    ]
    assert 30 < got[0] < 80
    assert got[1] == pytest.approx(0.0, abs=0.01)


def test_a_ship_sailing_away_is_not_closing_in(spark):
    """Same place and speed: heading for the port closes in at about sog, heading away does not,
    and closing_minutes then falls back to the cap."""
    df = spark.createDataFrame(
        [(10.0, 90.0, 60.0, 30.0), (10.0, 240.0, 60.0, 30.0), (None, None, 60.0, 30.0)],
        "sog double, cog double, bearing double, distance double",
    )
    closing = eta.closing_speed_kn(F.col("sog"), F.col("cog"), F.col("bearing"))
    rows = df.select(
        closing.alias("c"), eta.closing_minutes(F.col("distance"), closing).alias("m")
    ).collect()

    assert rows[0].c == pytest.approx(10.0 * math.cos(math.radians(30)))
    assert rows[0].m == pytest.approx(30.0 / rows[0].c * 60.0)
    assert rows[1].c == pytest.approx(-10.0)
    assert rows[1].m == eta.CLOSING_CAP_MIN
    assert rows[2].c is None
    assert rows[2].m == eta.CLOSING_CAP_MIN


def test_minutes_since_departure_is_counted_from_the_last_departure(spark):
    left = ARRIVAL - timedelta(hours=10)
    arrivals = spark.createDataFrame(
        [(1, "219000001", "SHIP", "HSC", 25.0, False, ARRIVAL, left)],
        ARRIVAL_DDL + ", previous_departure timestamp",
    )
    snaps = eta.snapshots(_positions(spark, _approach("219000001", ARRIVAL, 2)), arrivals, PORT)

    last = snaps.orderBy("lead_bucket").first()
    assert last.minutes_since_departure == pytest.approx(10 * 60 - 10)  # 10 min before arrival

    without = eta.snapshots(
        _positions(spark, _approach("219000001", ARRIVAL, 2)),
        _arrivals(spark, [(1, "219000001", "SHIP", "HSC", 25.0, False, ARRIVAL)]),
        PORT,
    )
    assert without.first().minutes_since_departure is None


def test_build_works_on_the_visits(spark):
    """End to end on standardized rows: the visits, then the training table."""
    from common import esbjerg_r1 as r1
    from common import visits as V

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
    arrivals = eta.arrivals_from_visits(V.find_visits(std, days))
    table = eta.build(positions, arrivals, r1.eta_messages(std, days), PORT)
    out = table.orderBy("lead_bucket").collect()

    assert [r.arrival for r in arrivals.collect()] == [arrival]
    assert [r.lead_bucket for r in out] == list(range(7))  # 09:00 is exactly 3 h out: bucket 6
    assert out[0].minutes_to_arrival == pytest.approx(5.0)
    assert out[0].delay_minutes == pytest.approx(-60.0)  # it said 13:00 and came at 12:00
    assert out[0].type == "Cargo"
    assert out[0].month == "2026-10"


def test_type_and_length_are_what_the_ship_had_reported_by_the_snapshot(spark):
    # Undefined and no length while approaching; it reports Cargo, 120 m only after arriving.
    rows = [
        (*r, "Undefined" if k % 2 else None, None)
        for k, r in enumerate(_approach("219000001", ARRIVAL, hours=2))
    ]
    rows.append(
        ("219000001", ARRIVAL + timedelta(minutes=5), *SEA, 1.0, 90.0, None, 7.0, "Cargo", 120.0)
    )
    positions = spark.createDataFrame(rows, POSITION_DDL + ", shiptype string, length double")
    arrivals = _arrivals(spark, [(1, "219000001", "A", "Cargo", 120.0, True, ARRIVAL)])

    snaps = eta.snapshots(positions, arrivals, PORT).collect()

    assert snaps
    assert {(r.type, r.length, r.large) for r in snaps} == {("Undefined", None, False)}


def test_type_is_the_last_one_reported_before_the_snapshot(spark):
    rows = _approach("219000001", ARRIVAL, hours=2)
    rows = [(*r, "Tanker" if r[1] < ARRIVAL - timedelta(hours=1) else None, 200.0) for r in rows]
    positions = spark.createDataFrame(rows, POSITION_DDL + ", shiptype string, length double")
    arrivals = _arrivals(spark, [(1, "219000001", "A", "Undefined", None, False, ARRIVAL)])

    snaps = eta.snapshots(positions, arrivals, PORT).collect()

    assert {(r.type, r.length, r.large) for r in snaps} == {("Tanker", 200.0, True)}


def test_destination_is_the_last_one_sent_before_the_snapshot(spark):
    # "DK EBJ" from 1 h before arrival; earlier only an empty text, which says nothing.
    rows = _approach("219000001", ARRIVAL, hours=2)
    late = ARRIVAL - timedelta(hours=1)
    rows = [(*r, "Cargo", 150.0, "DK EBJ" if r[1] >= late else "  ") for r in rows]
    after = ARRIVAL + timedelta(minutes=5)  # a text sent after the arrival is never used
    rows.append(("219000001", after, *SEA, 1.0, 90.0, None, 7.0, "Cargo", 150.0, "NLRTM"))
    positions = spark.createDataFrame(
        rows, POSITION_DDL + ", shiptype string, length double, dest string"
    )
    arrivals = _arrivals(spark, [(1, "219000001", "A", "Cargo", 150.0, True, ARRIVAL)])

    snaps = eta.snapshots(positions, arrivals, PORT).collect()

    assert {r.destination for r in snaps if r.snapshot_ts >= late} == {"esbjerg"}
    assert {r.destination for r in snaps if r.snapshot_ts < late} == {"none"}


def test_months_given_are_cleared_even_without_new_rows(spark, tmp_path: Path):
    from common import esbjerg_r1 as r1

    base = f"file://{tmp_path / 'eta_training'}"
    old = spark.createDataFrame([(1, "2026-10"), (2, "2026-11")], "x int, month string")
    old.write.partitionBy("month").parquet(base)

    r1.replace_partitions(spark, None, base, "month", ["2026-10"])

    assert [r.month for r in spark.read.parquet(base).collect()] == ["2026-11"]
    new = spark.createDataFrame([(3, "2026-11")], "x int, month string")
    r1.replace_partitions(spark, new, base, "month", ["2026-11"])
    assert [r.x for r in spark.read.parquet(base).collect()] == [3]


def test_job_reads_the_days_before_and_prints_a_prediction_without_rows():
    from jobs import build_eta_dataset as job

    days = job.days_with_margin(["2026-10-03", "2026-10-05"], max_lead_hours=48)
    # 48 h of snapshots plus 3 days of ETA lookback: 5 days before each
    assert days[0] == "2026-09-28"
    assert days[-1] == "2026-10-05"
    assert len(days) == len(set(days)) == 8

    row = {
        "prediction": "broadcast_minutes_to_arrival",
        "lead_bucket": None,
        "n": 0,
        "mae_min": None,
        "median_ae_min": None,
    }
    assert job.format_error_row(row).endswith("no errors")


def test_job_keeps_only_the_rows_of_ships_that_arrive(spark):
    from jobs import build_eta_dataset as job

    rows = spark.createDataFrame(
        [("111", 1), ("111", 2), ("222", 3), (None, 4)], "mmsi string, n int"
    )
    arrivals = spark.createDataFrame([("111",), ("111",), ("333",)], "mmsi string")
    kept = job.only_ships(rows, arrivals)
    assert sorted(r["n"] for r in kept.collect()) == [1, 2]
    assert kept.columns == ["mmsi", "n"]


def _lake(spark: SparkSession, base: Path, source: str, days_and_ships: dict[str, str]) -> None:
    """One row per day in <base>/source=<source>/day=<day>, its mmsi naming where it came from."""
    rows = [(ship, day) for day, ship in days_and_ships.items()]
    spark.createDataFrame(rows, "mmsi string, day string").write.mode("append").partitionBy(
        "day"
    ).parquet(str(base / f"source={source}"))


def test_two_sources_each_give_their_own_days_and_no_day_twice(spark, tmp_path: Path):
    """#96: Dec 2025-Jul 2026 from source=dma_history, Aug-Nov 2026 from the rebuilt
    source=dma_history_main. dma_history still holds the old Aug-Nov extract; its range leaves
    those days out, so a day in both folders is read once, from the source whose range has it."""
    from jobs import build_eta_dataset as job

    _lake(spark, tmp_path, "dma_history", {"2026-07-31": "jul", "2026-08-01": "old aug"})
    _lake(spark, tmp_path, "dma_history_main", {"2026-08-01": "rebuilt aug"})
    ranges = [
        job.source_range("dma_history:2025-12-01:2026-07-31"),
        job.source_range("dma_history_main:2026-08-01:2026-11-27"),
    ]
    plan = job.days_by_source(ranges, ["2026-07-31", "2026-08-01"])
    assert plan == {"dma_history": ["2026-07-31"], "dma_history_main": ["2026-08-01"]}

    rows = job.read_sources(spark, plan, lambda s: str(tmp_path / f"source={s}"))
    got = sorted((r.day, r.mmsi) for r in rows.select("day", "mmsi").collect())
    assert got == [("2026-07-31", "jul"), ("2026-08-01", "rebuilt aug")]


def test_source_ranges_that_overlap_are_refused():
    from jobs import build_eta_dataset as job

    ranges = [
        job.source_range("dma_history:2025-12-01:2026-08-01"),
        job.source_range("dma_history_main:2026-08-01:2026-11-27"),
    ]
    with pytest.raises(ValueError, match="2026-08-01"):
        job.days_by_source(ranges, ["2026-08-01"])


@pytest.mark.parametrize(
    "bad", ["dma_history", "dma_history:2026-08-01", "../x:2026-08-01:2026-08-02",
            "dma:2026-08-02:2026-08-01", "dma:2026-8-1:2026-08-02"],
)  # fmt: skip
def test_a_source_range_is_name_first_day_last_day(bad):
    import argparse

    from jobs import build_eta_dataset as job

    with pytest.raises(argparse.ArgumentTypeError):
        job.source_range(bad)


def test_a_day_no_source_has_is_reported_not_skipped(spark, tmp_path: Path):
    """A day that no range covers, or whose folder its source lacks, is named: missing in the
    days asked for stops the job; missing among the margin days before them is only reported."""
    from jobs import build_eta_dataset as job

    _lake(spark, tmp_path, "dma_history", {"2025-12-01": "a", "2025-12-03": "c"})
    ranges = [job.source_range("dma_history:2025-12-01:2026-07-31")]
    read_days = ["2025-11-30", "2025-12-01", "2025-12-02", "2025-12-03"]  # 11-30 is a margin day

    plan = job.days_by_source(ranges, read_days)
    assert plan[None] == ["2025-11-30"]
    gaps = job.missing_days(spark, plan, lambda s: str(tmp_path / f"source={s}"))
    assert gaps == ["2025-11-30", "2025-12-02"]

    asked = ["2025-12-01", "2025-12-02", "2025-12-03"]
    with pytest.raises(SystemExit, match="2025-12-02"):
        job.check_days(gaps, asked, "positions")
    job.check_days(gaps, ["2025-12-01", "2025-12-03"], "positions")  # 11-30, 12-02: margin only


def _order_test_table(spark: SparkSession, rows: int = 20_000):
    """`rows` snapshots of 500 ships with continuous features. Above 10,000 rows GBT samples the
    rows it takes its split candidates from (maxBins^2 or 10,000 rows, whichever is larger), so
    which rows each partition holds, and in what order, reaches the model (#95)."""

    def noise(salt: int, scale: float):
        return (F.abs(F.xxhash64("id", F.lit(salt))) % 100_000) / 100_000.0 * scale

    ship = F.col("id") % 500
    arrival = F.timestamp_seconds(F.lit(1_790_000_000) + ship * 7 * 3600)
    lead_min = (F.floor(F.col("id") / 500) * 10 + 5).cast("double")
    sog = noise(2, 12.0) + 3.0
    return (
        spark.range(rows)
        .withColumn("mmsi", (ship + 219_000_000).cast("string"))
        .withColumn("arrival", arrival)
        .withColumn("snapshot_ts", arrival - F.make_interval(mins=lead_min.cast("int")))
        .withColumn("distance_to_port_nm", noise(1, 40.0) + lead_min / 60.0)
        .withColumn("sog", sog)
        .withColumn("length", noise(3, 250.0) + 50.0)
        .withColumn("type", F.when(ship % 3 == 0, "Tanker").otherwise("Cargo"))
        .withColumn(
            "minutes_to_arrival",
            F.col("distance_to_port_nm") / F.col("sog") * 60.0 + lead_min + noise(4, 30.0),
        )
    )


def test_fit_gives_the_same_model_whatever_the_input_row_order(spark):
    """#95: the same rows, read in two different file and partition orders (as on a Mac, in the
    image and on HDFS), give the same trees and the same predictions."""
    from training import train_eta

    table = _order_test_table(spark)
    as_written = table.repartition(4).drop("id")
    shuffled = table.orderBy(F.xxhash64("id", F.lit(7))).repartition(3).drop("id")
    assert as_written.rdd.getNumPartitions() != shuffled.rdd.getNumPartitions()
    first_rows = [
        df.select("mmsi", "snapshot_ts").limit(20).collect() for df in (as_written, shuffled)
    ]
    assert first_rows[0] != first_rows[1]  # the two inputs really arrive in different orders

    numeric = ["distance_to_port_nm", "sog", "length"]
    models = [
        train_eta.fit_model(
            df, "minutes_to_arrival", numeric, categorical=["type"], max_depth=4, max_iter=5
        )
        for df in (as_written, shuffled)
    ]

    trees = [m.stages[-1].toDebugString.split("\n", 1)[1] for m in models]  # without the uid
    assert trees[0] == trees[1]
    probe = _order_test_table(spark, rows=2_000).drop("id")
    predictions = [
        {(r.mmsi, r.snapshot_ts): r.prediction for r in m.transform(probe).collect()}
        for m in models
    ]
    assert len(predictions[0]) == 2_000
    # Equal trees; the predictions agree to the last bit or two only: summing the trees' answers
    # can round differently from one transform to the next, even for one and the same model.
    assert predictions[1] == {k: pytest.approx(v, rel=1e-12) for k, v in predictions[0].items()}
