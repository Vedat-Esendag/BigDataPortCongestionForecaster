"""jobs/esbjerg_visits.py: every day read, month partitions and reruns, on a tmp lake."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pytest
from pyspark.sql import Row
from pyspark.sql import functions as F
from test_visits import QUAY, SEA, SILENT, track  # same folder; pytest puts it on sys.path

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


def test_months_between():
    assert job.months_between(date(2026, 8, 15), date(2026, 11, 2)) == [
        "2026-08",
        "2026-09",
        "2026-10",
        "2026-11",
    ]
    assert job.months_between(date(2026, 12, 1), date(2027, 1, 1)) == ["2026-12", "2027-01"]


def test_visit_across_the_month_edge_is_written_once_to_its_arrival_month(spark, lake):
    std, out = lake
    job.run_months(spark, std, ["2026-11"], out)  # reads 31 Oct too, writes nothing of it
    assert [r["mmsi"] for r in rows_of(spark, out)] == [219000103]

    job.run_months(spark, std, ["2026-10"], out)
    got = rows_of(spark, out)
    assert [(r["mmsi"], r["month"]) for r in got] == [
        (219000101, "2026-10"),
        (219000102, "2026-10"),
        (219000103, "2026-11"),
    ]
    edge = next(r for r in got if r["mmsi"] == 219000102)
    assert edge["departure"] == datetime(2026, 11, 1, 1, 9)  # found whole: every day is read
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


def test_silent_stay_across_a_month_start_is_not_counted_double(spark, tmp_path):
    """A ship inside from 20 Sep, silent from 29 Sep 00:00 to 1 Oct 05:40, inside again until
    1 Oct 10:00, then silent until it is seen outside on 20 Oct. That is one stay. Read month by
    month with 2 days of padding it was two: September's visit with no exit seen before 2 Oct,
    and October's "already inside at window start" from 1 Oct 05:40 (FRB 72, 219016601)."""
    start = datetime(2026, 9, 20)
    legs = [
        (SEA, 10),
        (QUAY, 9 * 24 * 60 - 10),  # to 28 Sep 23:59
        (SILENT, 2 * 24 * 60 + 5 * 60 + 40),  # 29 Sep 00:00 to 1 Oct 05:40
        (QUAY, 4 * 60 + 20),  # 1 Oct 05:40 to 10:00
        (SILENT, 18 * 24 * 60 + 14 * 60),  # to 20 Oct 00:00
        (SEA, 60),
    ]
    rows = track("219000201", legs, start=start, step=10)
    std_path = str(tmp_path / "standardized")
    spark.createDataFrame([Row(**r) for r in rows], r1.STANDARDIZED_SCHEMA).write.partitionBy(
        "day"
    ).parquet(std_path)
    out = str(tmp_path / "visits")

    job.run_months(spark, r1.read_lake(spark, std_path), ["2026-09", "2026-10"], out)
    got = rows_of(spark, out)
    assert [(r["arrival"], r["departure"], r["month"]) for r in got] == [
        (datetime(2026, 9, 20, 0, 10), datetime(2026, 10, 1, 9, 50), "2026-09")
    ]
    [stay] = got
    assert stay["quality"] == "ambiguous"  # the silence of 29 Sep to 1 Oct is over 6 h
    assert stay["quality_reason"] == "gap over 6 h inside the visit"


def test_new_days_complete_the_open_visit_and_add_the_new_month(spark, tmp_path):
    """#82: the lake ends on 27 Nov with a ship still inside. New days show it leaving on 28 Nov
    and another ship calling on 1 Dec. Running every month of the lake again (--all-months)
    gives one complete visit in November, not a second one, and adds December."""
    late_nov, dec_1 = datetime(2026, 11, 27, 20), datetime(2026, 12, 1, 8)
    rows = [
        *track("219000301", [(SEA, 10), (QUAY, 8 * 60), (SEA, 10)], start=late_nov),
        *track("219000302", [(SEA, 10), (QUAY, 60), (SEA, 10)], start=dec_1),
    ]
    std_path, out = str(tmp_path / "standardized"), str(tmp_path / "visits")

    def write(day_filter):
        chosen = [Row(**r) for r in rows if day_filter(r["day"])]
        df = spark.createDataFrame(chosen, r1.STANDARDIZED_SCHEMA)
        df.write.mode("append").partitionBy("day").parquet(std_path)
        std = r1.read_lake(spark, std_path)
        months = job.lake_months(std)
        job.run_months(spark, std, months, out)
        return months, rows_of(spark, out)

    months, got = write(lambda d: d <= "2026-11-27")
    assert months == ["2026-11"]
    assert [(r["mmsi"], r["quality"], r["departure"]) for r in got] == [
        (219000301, "incomplete", None)
    ]

    months, got = write(lambda d: d > "2026-11-27")
    assert months == ["2026-11", "2026-12"]
    assert [(r["mmsi"], r["month"], r["quality"]) for r in got] == [
        (219000301, "2026-11", "complete"),
        (219000302, "2026-12", "complete"),
    ]
    assert got[0]["arrival"] == datetime(2026, 11, 27, 20, 10)  # the same visit, now with its exit
    assert got[0]["departure"].date() == date(2026, 11, 28)
