"""#78: the live feed in the DMA layout (common.live), the ships near port and their features
(common.eta_live), and the scorer with its Cassandra tables (jobs.score_eta).

The live-layout tests follow Ahmed-Deeq Abdi's tests in PR #65. No Cassandra is needed: a fake
session records what the job sends.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from pyspark.sql import Row

from common import esbjerg_r1 as r1
from common import eta_dataset as eta
from common import eta_live as L
from common import eta_planning as plan
from common import live
from common.config import get_port, load_ports
from jobs import score_eta as job
from training import train_eta as TE

PORT = get_port(load_ports(), "dkebj")  # center 55.47 N, 8.43 E
T = datetime(2026, 12, 9, 10, 0, 0)
WEST = (55.45, 8.30)  # about 4.5 nm west of the port, outside the harbour zone
INSIDE = (55.465, 8.45)  # in esbjerg_r1.PORT_ZONE
SCHEMA_CQL = Path(__file__).resolve().parents[2] / "cassandra" / "schema.cql"
POSITION_DDL = (
    "mmsi long, event_time timestamp, lat double, lon double, sog double, cog double, "
    "heading int, nav_status int, message_type int, kafka_offset long, day string"
)
STATIC_DDL = (
    "mmsi long, event_time timestamp, imo long, name string, ship_type int, length_m double, "
    "beam_m double, draught_m double, destination string, eta_broadcast timestamp, day string"
)
SELECTION = {
    "validation_bands": [
        {"band": b, "hybrid": {"median": m}}
        for b, m in [
            ("0-30 min", 5.0),
            ("30 min-1 h", 4.6),
            ("1-3 h", 12.0),
            ("3-6 h", 45.0),
            ("6-12 h", 90.0),
            ("12-24 h", 200.0),
            ("24 h+", 300.0),
            ("all", 50.0),
        ]
    ]
}
EDGES = [0, 30, 60, 180, 360, 720, 1440]
META = {
    "label": "minutes_to_arrival",
    "target": "residual",
    "hybrid": {"gate": "heading_in", "cutoff_min": 240.0, "min_closing_kn": 2.0},
    "fallbacks": [],
    "selection": SELECTION,
    "evaluation_config": {"bands_min": EDGES},
    "build": {"git_sha": "a" * 40, "image": "ghcr.io/x/spark-jobs:aaaaaaa"},
}


def _position(ts, offset, where=WEST, sog=10.0, cog=90.0, mmsi=219000001, nav=0, msg=1):
    return (mmsi, ts, *where, sog, cog, 90, nav, msg, offset, ts.strftime("%Y-%m-%d"))


def _static(ts, mmsi=219000001, ship_type=70, destination="DK EBJ", eta=None, length=150.0):
    return (
        mmsi, ts, 9000001, f"SHIP {mmsi}", ship_type, length, 25.0, 7.0, destination, eta,
        ts.strftime("%Y-%m-%d"),
    )  # fmt: skip


def _std(spark, positions, static):
    return live.standardized(
        live.clean_positions(spark.createDataFrame(positions, POSITION_DDL)),
        spark.createDataFrame(static, STATIC_DDL),
    )


DAYS = ["2026-12-08", "2026-12-09"]


# ------------------------------------------------------------------ the live layout (PR #65)
@pytest.mark.parametrize(
    ("code", "name"),
    [(70, "Cargo"), (89, "Tanker"), (52, "Tug"), (0, "Undefined"), (15, "Reserved"),
     (30, "Fishing"), (40, "HSC"), (99, "Other"), (None, None)],
)  # fmt: skip
def test_ship_type_codes_become_dma_names(spark, code, name):
    df = spark.createDataFrame([(code,)], "c int")
    assert df.select(live.ship_type_name(df.c).alias("n")).first().n == name


def test_nav_status_codes_become_dma_names(spark):
    df = spark.createDataFrame([(0,), (5,), (7,), (None,), (99,)], "c int")
    got = [r.n for r in df.select(live.nav_status_name(df.c).alias("n")).collect()]
    assert got == ["Under way using engine", "Moored", "Engaged in fishing", None, None]


def test_positions_carry_the_static_data_sent_before_them(spark):
    sent_eta = T + timedelta(hours=3)
    rows = (
        _std(
            spark,
            [_position(T - timedelta(minutes=20), 1), _position(T - timedelta(minutes=5), 2)],
            [_static(T - timedelta(minutes=10), eta=sent_eta)],
        )
        .orderBy("ts")
        .collect()
    )

    assert [(r.shiptype, r.dest) for r in rows] == [(None, None), ("Cargo", "DK EBJ")]
    late = rows[1]
    assert (late.mmsi, late.mobile, late.nav, late.length, late.day) == (
        "219000001",
        "Class A",
        "Under way using engine",
        150.0,
        "2026-12-09",
    )
    assert late.eta == sent_eta.strftime("%d/%m/%Y %H:%M:%S")


def test_not_available_values_become_null_and_impossible_positions_go(spark):
    raw = spark.createDataFrame(
        [
            _position(T, 1, sog=102.3, cog=360.0),
            _position(T, 2, where=(91.0, 8.0)),
            _position(T, 3, sog=12.5, cog=359.9),
        ],
        POSITION_DDL,
    )

    rows = live.clean_positions(raw).orderBy("kafka_offset").collect()

    assert [(r.kafka_offset, r.sog, r.cog) for r in rows] == [(1, None, None), (3, 12.5, 359.9)]


# ------------------------------------------------------------------ ships near port
def _near(spark, positions, static, t=T):
    std = _std(spark, positions, static)
    return L.ships_near_port(r1.class_a_thinned(std, DAYS), t, PORT)


def test_a_ship_is_near_port_by_its_last_position_in_the_half_hour_outside_the_harbour(spark):
    a = [_position(T - timedelta(minutes=m), 100 - m, mmsi=1) for m in (25, 5)]  # in view
    b = [_position(T - timedelta(minutes=45), 1, mmsi=2)]  # last seen 45 minutes ago
    c = [  # was outside, now inside: it has arrived
        _position(T - timedelta(minutes=20), 1, mmsi=3),
        _position(T - timedelta(minutes=5), 2, where=INSIDE, mmsi=3),
    ]
    d = [_position(T - timedelta(minutes=5), 1, mmsi=4)]  # a tug
    e = [_position(T + timedelta(minutes=5), 1, mmsi=5)]  # after t
    f = [_position(T - timedelta(minutes=5), 1, mmsi=6, msg=18)]  # Class B
    static = [_static(T - timedelta(hours=1), mmsi=m) for m in (1, 2, 3, 5, 6)] + [
        _static(T - timedelta(hours=1), mmsi=4, ship_type=52)
    ]

    rows = _near(spark, a + b + c + d + e + f, static).collect()

    assert [(r.mmsi, r.snapshot_ts) for r in rows] == [("1", T - timedelta(minutes=5))]


def test_the_live_positions_are_every_ship_in_the_port_box_in_the_half_hour(spark):
    """#81: the map's ships. Unlike near-port, harbour craft, Class B and ships in the harbour
    stay; a ship last seen too long ago, outside the box or after t does not."""
    east, west, still = 90.0, 270.0, 0.1
    a = [_position(T - timedelta(minutes=m), 10 - m, mmsi=1, cog=east) for m in (8, 4)]  # coming
    b = [_position(T - timedelta(minutes=4), 1, mmsi=2, cog=west)]  # going away
    c = [_position(T - timedelta(minutes=4), 1, mmsi=3, sog=still)]  # lying off the port
    d = [_position(T - timedelta(minutes=4), 1, mmsi=4, where=INSIDE, sog=0.0)]  # in the harbour
    e = [_position(T - timedelta(minutes=4), 1, mmsi=5, cog=east)]  # a tug: on the map too
    f = [_position(T - timedelta(minutes=4), 1, mmsi=6, msg=18, cog=east)]  # Class B too
    g = [_position(T - timedelta(minutes=45), 1, mmsi=7)]  # last seen 45 minutes ago
    h = [_position(T - timedelta(minutes=4), 1, mmsi=8, where=(55.10, 8.30))]  # south of the box
    i = [  # in the box, then out of it: its last position counts
        _position(T - timedelta(minutes=9), 1, mmsi=9),
        _position(T - timedelta(minutes=3), 2, mmsi=9, where=(55.10, 8.30)),
    ]
    j = [_position(T + timedelta(minutes=5), 1, mmsi=10)]  # after t
    static = [_static(T - timedelta(hours=1), mmsi=m) for m in (1, 2, 3, 4, 6, 7, 8, 9, 10)] + [
        _static(T - timedelta(hours=1), mmsi=5, ship_type=52)
    ]
    std = _std(spark, a + b + c + d + e + f + g + h + i + j, static)

    rows = {r.mmsi: r for r in L.live_positions(std, T, PORT, 2.0).collect()}

    assert {m: r.status for m, r in rows.items()} == {
        "1": L.HEADING_IN,
        "2": L.LEAVING,
        "3": L.WAITING,
        "4": L.IN_PORT,
        "5": L.HEADING_IN,
        "6": L.HEADING_IN,
    }
    assert rows["1"].position_ts == T - timedelta(minutes=4)  # the last position
    assert (rows["1"].name, rows["1"].ship_type) == ("SHIP 1", "Cargo")
    assert rows["5"].ship_type == "Tug"
    assert list(rows["1"].asDict()) == L.LIVE_COLUMNS


def test_the_status_column_is_the_status_rule(spark):
    closings = [2.0, 11.0, 1.9, None, -1.9, -2.0]
    df = spark.createDataFrame([(c,) for c in closings], "closing double")

    out = [r.s for r in df.select(L.status_column(df.closing, 2.0).alias("s")).collect()]

    assert out == [L.status(c, 2.0) for c in closings]


def test_the_features_are_the_training_tables(spark):
    positions = [
        _position(T - timedelta(minutes=m), 100 - m, sog=s)
        for m, s in ((50, 4.0), (25, 8.0), (5, 12.0))
    ]
    static = [_static(T - timedelta(hours=2), eta=T + timedelta(hours=2))]

    ship = _near(spark, positions, static).first()

    assert (ship.type, ship.destination, ship.length) == ("Cargo", "esbjerg", 150.0)
    assert ship.large
    assert ship.sog_mean_30min == pytest.approx(10.0)  # the rows at -25 and -5 min, not -50
    assert ship.distance_to_port_nm == pytest.approx(4.6, abs=0.2)
    assert ship.closing_speed_kn > 11  # heading east, at the port


def test_departure_eta_and_baselines_come_from_the_training_code(spark):
    positions = [_position(T - timedelta(minutes=5), 1)]
    static = [
        _static(T - timedelta(days=4), eta=T + timedelta(hours=9)),  # over 3 days old
        _static(T - timedelta(hours=2), eta=T + timedelta(hours=2)),
    ]
    std = _std(spark, positions, static)
    visits = spark.createDataFrame(
        [(219000001, T - timedelta(days=1)), (219000001, T + timedelta(hours=1)), (7, T)],
        "mmsi long, departure timestamp",
    )

    ship = L.features(
        r1.class_a_thinned(std, DAYS), visits, r1.eta_messages(std, DAYS), PORT, T
    ).first()

    position = T - timedelta(minutes=5)
    assert ship.minutes_since_departure == pytest.approx(24 * 60 - 5)
    assert ship.eta_broadcast == T + timedelta(hours=2)
    assert ship.broadcast_minutes_to_arrival == pytest.approx(125.0)
    assert ship.distance_speed_minutes == pytest.approx(ship.distance_to_port_nm / 10.0 * 60.0)
    assert (ship.hour_of_day, ship.day_of_week) == (position.hour, 4.0)  # a Wednesday
    assert {*eta.NUMERIC_FEATURES, "type", "nav"} <= set(ship.asDict())


# ------------------------------------------------------------------ status and typical error
@pytest.mark.parametrize(
    ("closing", "state"),
    [(2.0, L.HEADING_IN), (11.0, L.HEADING_IN), (1.9, L.WAITING), (None, L.WAITING),
     (-1.9, L.WAITING), (-2.0, L.LEAVING)],
)  # fmt: skip
def test_status_follows_the_hybrid_gate(closing, state):
    assert L.status(closing, 2.0) == state


def test_the_typical_error_is_the_hybrids_validation_error_for_the_predicted_lead():
    errors = L.typical_errors(SELECTION, EDGES)

    assert errors == [5.0, 4.6, 12.0, 45.0, 90.0, 200.0, 300.0]
    assert [L.typical_error(m, EDGES, errors) for m in (-3, 0, 29.9, 30, 200, 5000)] == [
        5.0, 5.0, 5.0, 4.6, 45.0, 300.0,
    ]  # fmt: skip


def test_bands_that_do_not_match_the_edges_are_refused():
    with pytest.raises(ValueError, match="7 validation bands for 3"):
        L.typical_errors(SELECTION, [0, 30, 60])


# ------------------------------------------------------------------ scoring
@pytest.fixture(scope="module")
def tiny_model(spark):
    return fit_example_model(spark)


def fit_example_model(spark):
    """A residual GBT on made-up rows: the model says distance / speed plus 20 minutes."""
    rows = []
    for m in range(10, 410, 10):
        features = {c: m / 10.0 for c in eta.NUMERIC_FEATURES}
        features["distance_speed_minutes"] = float(m)
        rows.append(
            Row(**features, type="Cargo", nav="Under way using engine", minutes_to_arrival=m + 20.0)
        )
    return TE.fit_model(
        spark.createDataFrame(rows), "minutes_to_arrival", eta.NUMERIC_FEATURES,
        categorical=["type", "nav"], target="residual", max_depth=2, max_iter=3,
    )  # fmt: skip


def _ship(mmsi, distance_speed, closing):
    features = {c: 1.0 for c in eta.NUMERIC_FEATURES}
    features.update(distance_speed_minutes=float(distance_speed), closing_speed_kn=closing)
    return Row(
        mmsi=str(mmsi),
        name=f"SHIP {mmsi}",
        snapshot_ts=T - timedelta(minutes=5),
        lat=WEST[0],
        lon=WEST[1],
        nav="Under way using engine",
        type="Cargo",
        destination="esbjerg",
        large=True,
        eta_broadcast=T + timedelta(hours=1),
        eta_sent_ts=T - timedelta(hours=1),
        **features,
    )


def test_the_hybrid_answers_near_ships_heading_in_by_distance_and_the_rest_by_the_model(
    spark, tiny_model
):
    ships = spark.createDataFrame(
        [_ship(1, 30, 10.0), _ship(2, 600, 10.0), _ship(3, 30, 0.5), _ship(4, 30, -5.0)]
    )

    rows = {r.mmsi: r for r in job.scored(tiny_model, META, ships).collect()}

    assert rows["1"][plan.PREDICTED] == pytest.approx(30.0)
    assert rows["1"].method == L.DISTANCE_SPEED
    assert rows["1"].model_minutes == pytest.approx(50.0, abs=5)
    assert rows["2"].method == L.MODEL
    assert rows["2"][plan.PREDICTED] == pytest.approx(rows["2"].model_minutes)
    assert rows["2"].model_minutes == pytest.approx(620.0, abs=5)
    assert rows["3"].method == L.MODEL  # near, but not closing fast enough for the gate

    out = {s["mmsi"]: s for s in job.ship_rows(list(rows.values()), META)}
    assert [s["status"] for s in out.values()] == [L.HEADING_IN, L.HEADING_IN, L.WAITING, L.LEAVING]
    near = out[1]
    assert near["eta"] == T + timedelta(minutes=25)
    assert near["typical_error_min"] == 4.6  # the 30-60 band: the 30 minutes predicted
    assert (near["method"], near["minutes_to_arrival"]) == (L.DISTANCE_SPEED, 30.0)
    no_eta = ("eta", "typical_error_min", "method")
    assert all(out[m][c] is None for m in (3, 4) for c in no_eta)


def test_the_run_row_names_the_model_the_code_and_the_counts(monkeypatch):
    monkeypatch.setenv("GIT_SHA", "b" * 40)
    monkeypatch.setenv("SPARK_IMAGE", "ghcr.io/x/spark-jobs:bbbbbbb")
    ships = [{"status": s} for s in (L.HEADING_IN, L.WAITING, L.WAITING)]

    run = job.run_row("dkebj", T, T, ships, "hdfs://nn/models/eta-vedat/v=20261212T045908Z", META)

    assert run["model_version"] == "v=20261212T045908Z"
    assert (run["model_git_sha"], run["scorer_git_sha"]) == ("a" * 40, "b" * 40)
    counts = (run["ships"], run["heading_in"], run["waiting_off_port"], run["leaving"])
    assert counts == (3, 1, 2, 0)
    assert json.loads(run["hybrid"]) == {
        "cutoff_min": 240.0,
        "gate": "heading_in",
        "min_closing_kn": 2.0,
    }
    assert list(run) == job.RUN_COLUMNS


def test_check_metadata_refuses_a_model_without_the_hybrid():
    with pytest.raises(SystemExit, match="hybrid"):
        job.check_metadata({"label": "minutes_to_arrival", "target": "residual", "selection": {}})
    with pytest.raises(SystemExit, match="delay_minutes"):
        job.check_metadata({**META, "label": "delay_minutes"})


def test_days_back_and_at():
    days = job.days_back(datetime(2026, 12, 12, 0, 30), 2)
    assert days == ["2026-12-10", "2026-12-11", "2026-12-12"]
    assert job.parse_at("2026-12-12T09:00") == datetime(2026, 12, 12, 9, tzinfo=timezone.utc)
    assert job.parse_at("2026-12-12T10:00+01:00") == datetime(2026, 12, 12, 9, tzinfo=timezone.utc)
    assert job.parse_at(None).second == 0


# ------------------------------------------------------------------ Cassandra
def table_columns(table: str) -> list[str]:
    cql = SCHEMA_CQL.read_text()
    body = re.search(rf"CREATE TABLE IF NOT EXISTS {table} \((.*?)PRIMARY KEY", cql, re.S)
    assert body, f"{table} missing from schema.cql"
    return re.findall(r"^\s+(\w+)\s+\w+", body.group(1), re.M)


def test_the_tables_hold_exactly_what_the_job_writes():
    assert table_columns(job.SHIPS_TABLE) == ["port", "scored_at", *L.SHIP_COLUMNS]
    assert table_columns(job.LIVE_TABLE) == ["port", "scored_at", *L.LIVE_COLUMNS]
    assert table_columns(job.RUNS_TABLE) == job.RUN_COLUMNS
    cql = SCHEMA_CQL.read_text()
    assert "PRIMARY KEY ((port, scored_at), mmsi)" in cql
    assert "PRIMARY KEY ((port), scored_at)\n) WITH CLUSTERING ORDER BY (scored_at DESC);" in cql


class FakeSession:
    def __init__(self):
        self.executed = []

    def prepare(self, cql):
        return cql

    def execute(self, cql, params=None):
        self.executed.append((cql, params))
        table = re.search(r"(?:INTO|FROM) (\w+)", cql).group(1)
        rows = len([c for c, _ in self.executed if c.startswith(f"INSERT INTO {table} ")])

        class One:
            def one(self):
                return [rows]

        return One()


def _concurrent(s, statements, concurrency):
    for cql, row in statements:
        s.executed.append((cql, row))
    return [(True, None) for _ in statements]


def _live(mmsi):
    return dict.fromkeys(L.LIVE_COLUMNS) | {"mmsi": mmsi}


def test_the_ships_and_positions_go_in_and_are_counted_before_the_run_row():
    session = FakeSession()
    ships = [{c: None for c in L.SHIP_COLUMNS} | {"mmsi": m} for m in (1, 2)]
    positions = [_live(m) for m in (1, 2, 3)]
    run = {c: None for c in job.RUN_COLUMNS} | {"port": "dkebj", "scored_at": T}

    assert job.write(session, "dkebj", ships, positions, run, _concurrent) == (2, 3)
    steps = [
        (cql.split()[0], re.search(r"(?:INTO|FROM) (\w+)", cql).group(1))
        for cql, _ in session.executed
    ]
    assert steps == [
        *[("INSERT", job.SHIPS_TABLE)] * 2,
        *[("INSERT", job.LIVE_TABLE)] * 3,
        ("SELECT", job.SHIPS_TABLE),
        ("SELECT", job.LIVE_TABLE),
        ("INSERT", job.RUNS_TABLE),
    ]
    assert session.executed[0][1][:3] == ("dkebj", T, 1)
    assert session.executed[2][1] == ("dkebj", T, *_live(1).values())


def test_missing_ship_prevents_publication():
    session = FakeSession()
    ship = dict.fromkeys(L.SHIP_COLUMNS)
    with pytest.raises(RuntimeError, match="Expected 1 rows in eta_ships_by_run, found 0"):
        job.write(session, "dkebj", [ship], [], {"scored_at": T}, lambda *a, **kw: [(True, None)])
    assert all(job.RUNS_TABLE not in cql for cql, _ in session.executed)


def test_a_missing_live_position_prevents_publication_too():
    session = FakeSession()

    def drops_positions(s, statements, concurrency):
        kept = [(cql, row) for cql, row in statements if job.LIVE_TABLE not in cql]
        return _concurrent(s, kept, concurrency) + [(True, None)] * (len(statements) - len(kept))

    with pytest.raises(RuntimeError, match="Expected 2 rows in live_positions_by_run, found 0"):
        job.write(session, "dkebj", [], [_live(1), _live(2)], {"scored_at": T}, drops_positions)
    assert all(job.RUNS_TABLE not in cql for cql, _ in session.executed)


def test_live_rows_come_by_status_then_mmsi_with_numbers_for_mmsi():
    def row(mmsi, status):
        return dict.fromkeys(L.LIVE_COLUMNS) | {"mmsi": mmsi, "status": status, "position_ts": T}

    out = job.live_rows([row("9", L.IN_PORT), row("3", L.LEAVING), row("2", L.HEADING_IN),
                         row("1", L.IN_PORT)])  # fmt: skip

    assert [(p["mmsi"], p["status"]) for p in out] == [
        (2, L.HEADING_IN), (3, L.LEAVING), (1, L.IN_PORT), (9, L.IN_PORT),
    ]  # fmt: skip
    assert list(out[0]) == L.LIVE_COLUMNS


def test_a_failed_ship_write_writes_no_run_row():
    session = FakeSession()

    def one_fails(s, statements, concurrency):
        return [(False, "timeout") for _ in statements]

    with pytest.raises(RuntimeError, match="1 rows failed"):
        ship = {c: None for c in L.SHIP_COLUMNS}
        job.write(session, "dkebj", [ship], [], {"scored_at": T}, one_fails)
    assert session.executed == []
