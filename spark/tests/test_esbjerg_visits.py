"""jobs/esbjerg_visits.py: whole months, padding, month partitions and reruns, on a tmp lake."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pytest
from pyspark.sql import Row
from pyspark.sql import functions as F
from test_visits import QUAY, SEA, track  # same folder; pytest puts it on sys.path

from common import esbjerg_r1 as r1
from jobs import esbjerg_visits as job


@pytest.fixture
def lake(spark, tmp_path):
    """A standardized table with three visits: 10 Oct, 31 Oct to 1 Nov, and 15 Nov."""
    rows = [
        *track("219000101", [(SEA, 10), (QUAY, 60), (SEA, 10)], start=datetime(2026, 10, 10, 8)),
        *track("219000102", [(SEA, 10), (QUAY, 120), (SEA, 10)], start=datetime(2026, 10, 31, 23)),
        *track("219000103", [(SEA, 10), (QUAY, 60), (SEA, 10)], start=datetime(2026, 11, 15, 8)),
    ]
    std_path = str(tmp_path / "standardized")
    spark.createDataFrame([Row(**r) for r in rows], r1.STANDARDIZED_SCHEMA).write.partitionBy(
        "day"
    ).parquet(std_path)
    return r1.read_lake(spark, std_path), str(tmp_path / "visits")


def rows_of(spark, out):
    got = job.read_visits(spark, out)
    return sorted((r.asDict() for r in got.collect()), key=lambda r: r["visit_id"])


def test_months_between_and_the_padded_window():
    assert job.months_between(date(2026, 8, 15), date(2026, 11, 2)) == [
        "2026-08",
        "2026-09",
        "2026-10",
        "2026-11",
    ]
    assert job.months_between(date(2026, 12, 1), date(2027, 1, 1)) == ["2026-12", "2027-01"]
    assert job.read_window("2026-11") == ("2026-10-30", "2026-12-02")


def test_visit_across_the_month_edge_is_written_once_to_its_arrival_month(spark, lake):
    std, out = lake
    job.run_months(spark, std, ["2026-11"], out)  # sees 31 Oct in its padding, writes nothing of it
    assert [r["mmsi"] for r in rows_of(spark, out)] == [219000103]

    job.run_months(spark, std, ["2026-10"], out)
    got = rows_of(spark, out)
    assert [(r["mmsi"], r["month"]) for r in got] == [
        (219000101, "2026-10"),
        (219000102, "2026-10"),
        (219000103, "2026-11"),
    ]
    edge = next(r for r in got if r["mmsi"] == 219000102)
    assert edge["departure"] == datetime(2026, 11, 1, 1, 9)  # found whole thanks to the padding
    assert edge["quality"] == "complete"
    folders = sorted(p.name for p in Path(out).glob("month=*"))
    assert folders == ["month=2026-10", "month=2026-11"]


def test_rerun_replaces_the_month_and_leaves_the_others(spark, lake):
    std, out = lake
    job.run_months(spark, std, ["2026-10", "2026-11"], out)
    before = rows_of(spark, out)

    job.run_months(spark, std, ["2026-10"], out)
    after = rows_of(spark, out)
    assert after == before
    got = job.read_visits(spark, out)
    assert got.count() == got.select(F.countDistinct("visit_id")).first()[0] == 3


def test_month_without_standardized_days_fails(spark, lake):
    std, out = lake
    with pytest.raises(ValueError, match="no standardized days in 2026-12"):
        job.run_months(spark, std, ["2026-12"], out)
