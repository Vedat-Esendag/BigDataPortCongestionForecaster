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


class FakeSession:
    def __init__(self) -> None:
        self.executed: list[str] = []
        self.rows: dict[str, list] = {t: [] for t in job.TABLES}

    def execute(self, cql: str):
        self.executed.append(cql)
        if cql.startswith("TRUNCATE"):
            self.rows[cql.split()[1]] = []
        table = cql.split()[-1]
        return type("Result", (), {"one": lambda _: (len(self.rows.get(table, [])),)})()

    def prepare(self, cql: str) -> str:
        return cql


def fake_execute_concurrent(session, statements, concurrency):
    for cql, row in statements:
        session.rows[cql.split()[2]].append(row)
    return [(True, None) for _ in statements]


def test_load_truncates_then_writes_every_row_to_both_tables():
    session = FakeSession()
    rows = [("a",), ("b",), ("c",)]

    first = job.load(session, rows, fake_execute_concurrent)
    again = job.load(session, rows, fake_execute_concurrent)

    assert session.executed[:2] == ["TRUNCATE visits_by_port_month", "TRUNCATE stays_by_vessel"]
    # A full reload: running it twice leaves the same rows, not twice as many.
    assert first == again == {"visits_by_port_month": 3, "stays_by_vessel": 3}


def test_a_failed_write_fails_the_load():
    def one_fails(session, statements, concurrency):
        return [(True, None)] * (len(statements) - 1) + [(False, "timeout")]

    with pytest.raises(RuntimeError, match="1 rows failed"):
        job.load(FakeSession(), [("a",), ("b",)], one_fails)
