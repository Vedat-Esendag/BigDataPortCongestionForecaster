"""jobs/load_cassandra.py and the visits tables in cassandra/schema.cql (#21).

No Cassandra is needed: a fake session records what the job sends.
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from pathlib import Path

import pytest
from pyspark.sql import Row

from common import visits as V
from jobs import load_cassandra as job

SCHEMA_CQL = Path(__file__).resolve().parents[2] / "cassandra" / "schema.cql"


def table_columns(table: str) -> list[str]:
    cql = SCHEMA_CQL.read_text()
    body = re.search(rf"CREATE TABLE IF NOT EXISTS {table} \((.*?)PRIMARY KEY", cql, re.S)
    assert body, f"{table} missing from schema.cql"
    return re.findall(r"^\s+(\w+)\s+\w+", body.group(1), re.M)


@pytest.mark.parametrize("table", job.TABLES)
def test_both_tables_hold_every_contract_column(table):
    assert sorted(table_columns(table)) == sorted(V.VISITS_COLUMNS)


def test_the_prediction_tables_are_dropped():
    cql = SCHEMA_CQL.read_text()

    for table in (
        "ship_prediction_by_port_day",
        "port_outlook_by_port_day",
        "weather_delay_by_port",
        "eval_metrics_by_port_day",
    ):
        assert f"DROP TABLE IF EXISTS {table};" in cql
        assert f"CREATE TABLE IF NOT EXISTS {table}" not in cql


def test_insert_names_every_column_once():
    for cql in job.INSERT_CQL.values():
        assert cql.count("?") == len(V.VISITS_COLUMNS)
        assert all(f" {c}," in cql or f"({c}," in cql or f" {c})" in cql for c in V.VISITS_COLUMNS)


def visit(mmsi: int, arrival: datetime, departure: datetime | None, quality: str) -> Row:
    return Row(
        port="dkebj",
        visit_id=f"{mmsi}-{arrival:%Y-%m-%dT%H:%M:%SZ}",
        mmsi=mmsi,
        name="TEST",
        ship_type="Cargo",
        length=120.0,
        large=True,
        arrival=arrival,
        departure=departure,
        stay_min=None if departure is None else (departure - arrival).total_seconds() / 60,
        quality=quality,
        quality_reason=None if quality == "complete" else "no exit seen before window end",
        messages=10,
        max_gap_min=3.0,
        block=0,
        month=f"{arrival:%Y-%m}",
    )


def test_rows_come_out_in_contract_order_with_utc_timestamps(spark):
    df = spark.createDataFrame(
        [
            visit(
                219000123, datetime(2026, 10, 1, 6, 10), datetime(2026, 10, 1, 14, 40), "complete"
            ),
            visit(305200000, datetime(2026, 10, 4, 16, 45), None, "incomplete"),
        ],
        V.VISITS_SCHEMA,
    )

    rows = sorted(job.to_rows(df), key=lambda r: r[2])

    assert len(rows[0]) == len(V.VISITS_COLUMNS)
    first = dict(zip(V.VISITS_COLUMNS, rows[0], strict=True))
    assert first["arrival"] == datetime(2026, 10, 1, 6, 10, tzinfo=timezone.utc)
    assert first["departure"] == datetime(2026, 10, 1, 14, 40, tzinfo=timezone.utc)
    assert first["stay_min"] == 510.0
    second = dict(zip(V.VISITS_COLUMNS, rows[1], strict=True))
    assert second["departure"] is None
    assert second["month"] == "2026-10"


UTC = timezone.utc
KEYS = {
    "visits_by_port_month": ("port", "month", "arrival", "mmsi"),
    "stays_by_vessel": ("mmsi", "arrival", "port"),
}


def _ms(t: datetime) -> int:
    return round((t if t.tzinfo else t.replace(tzinfo=UTC)).timestamp() * 1000)


class FakeCassandra:
    """Both visits tables as dicts on their primary keys, answering the CQL load() sends.

    Like Cassandra, a write on an existing key replaces that row, and timestamps come back as
    naive datetimes that are UTC, at millisecond precision.
    """

    def __init__(self) -> None:
        self.tables: dict[str, dict[tuple, dict]] = {t: {} for t in job.TABLES}
        self.log: list[str] = []

    def prepare(self, cql: str) -> str:
        return cql

    def _key(self, table: str, values: dict) -> tuple:
        return tuple(_ms(values[c]) if c == "arrival" else values[c] for c in KEYS[table])

    def apply(self, cql: str, params: tuple) -> None:
        self.log.append(cql.split()[0])
        table = cql.split()[2]
        if cql.startswith("INSERT"):
            row = dict(zip(V.VISITS_COLUMNS, params, strict=True))
            self.tables[table][self._key(table, row)] = row
        elif cql.startswith("DELETE"):
            names = re.findall(r"(\w+) = \?", cql)
            self.tables[table].pop(self._key(table, dict(zip(names, params, strict=True))), None)

    def execute(self, cql: str, params: tuple = ()):
        self.log.append(cql.split()[0])
        if cql.startswith("TRUNCATE"):
            self.tables[cql.split()[1]].clear()
            return Result([])
        by_month = self.tables["visits_by_port_month"].values()
        naive = lambda t: t.astimezone(UTC).replace(tzinfo=None)  # noqa: E731
        if cql.startswith("SELECT DISTINCT port, month FROM visits_by_port_month"):
            return Result(sorted({(r["port"], r["month"]) for r in by_month}))
        if cql.startswith("SELECT arrival, mmsi FROM visits_by_port_month"):
            port, month = params
            return Result(
                [(naive(r["arrival"]), r["mmsi"]) for r in by_month
                 if (r["port"], r["month"]) == (port, month)]
            )  # fmt: skip
        if cql.startswith("SELECT count(*) FROM"):
            return Result([(len(self.tables[cql.split()[3]]),)])
        raise AssertionError(f"unexpected CQL: {cql}")


class Result(list):
    def one(self):
        return self[0]


def fake_execute_concurrent(session, statements, concurrency):
    for cql, params in statements:
        session.apply(cql, params)
    return [(True, None) for _ in statements]


def as_row(v: Row) -> tuple:
    d = v.asDict()
    for c in ("arrival", "departure"):
        d[c] = d[c] and d[c].replace(tzinfo=UTC)
    return tuple(d[c] for c in V.VISITS_COLUMNS)


NOV = datetime(2026, 11, 27, 20, 0)
STILL_INSIDE = as_row(visit(219000001, NOV, None, "incomplete"))
AUGUST = as_row(
    visit(219000002, datetime(2026, 8, 3, 6, 0), datetime(2026, 8, 3, 9, 0), "complete")
)


def test_load_never_truncates_and_writes_before_it_deletes():
    """#82: the API reads these tables while the load runs, so they are never emptied: every
    visit is written over the old rows first, and only then are visits gone from the lake
    deleted."""
    db = FakeCassandra()
    first = job.load(db, [STILL_INSIDE, AUGUST], fake_execute_concurrent)
    again = job.load(db, [STILL_INSIDE, AUGUST], fake_execute_concurrent)

    assert "TRUNCATE" not in db.log
    writes = [i for i, op in enumerate(db.log) if op == "INSERT"]
    deletes = [i for i, op in enumerate(db.log) if op == "DELETE"]
    assert not deletes or max(writes) < min(deletes)
    # Running it twice leaves the same rows, not twice as many.
    assert (
        first
        == again
        == {
            "loaded": 2,
            "deleted": 0,
            "visits_by_port_month": 2,
            "stays_by_vessel": 2,
        }
    )


def test_a_visit_that_is_seen_leaving_is_updated_in_place():
    """Still inside at the end of 27 Nov; the next days show it leaving. Same key (port, month,
    arrival, mmsi), so the row gets its departure and stays one row."""
    db = FakeCassandra()
    job.load(db, [STILL_INSIDE], fake_execute_concurrent)
    left = as_row(visit(219000001, NOV, NOV.replace(day=28, hour=3), "complete"))

    counts = job.load(db, [left], fake_execute_concurrent)

    assert counts["visits_by_port_month"] == counts["stays_by_vessel"] == 1
    (row,) = db.tables["stays_by_vessel"].values()
    assert (row["quality"], row["departure"]) == (
        "complete",
        left[V.VISITS_COLUMNS.index("departure")],
    )


def test_a_visit_the_lake_no_longer_has_goes_from_both_tables_in_the_loaded_months_only():
    """New days can change a visit's key (two stays joined into one, say). The old row of a month
    that is loaded again is deleted from both tables; a month that is not loaded keeps its rows."""
    db = FakeCassandra()
    job.load(db, [STILL_INSIDE, AUGUST], fake_execute_concurrent)
    moved = as_row(visit(219000001, NOV.replace(hour=19), None, "incomplete"))

    counts = job.load(db, [moved], fake_execute_concurrent, months=["2026-11"])

    assert counts == {"loaded": 1, "deleted": 1, "visits_by_port_month": 2, "stays_by_vessel": 2}
    kept = sorted((r["mmsi"], r["arrival"]) for r in db.tables["stays_by_vessel"].values())
    assert kept == [
        (219000001, moved[V.VISITS_COLUMNS.index("arrival")]),
        (219000002, AUGUST[V.VISITS_COLUMNS.index("arrival")]),
    ]


def test_a_failed_write_fails_the_load_before_anything_is_deleted():
    db = FakeCassandra()
    job.load(db, [STILL_INSIDE], fake_execute_concurrent)

    def one_fails(session, statements, concurrency):
        return [(True, None)] * (len(statements) - 1) + [(False, "timeout")]

    with pytest.raises(RuntimeError, match="1 rows failed"):
        job.load(db, [AUGUST, AUGUST], one_fails)
    assert len(db.tables["stays_by_vessel"]) == 1
