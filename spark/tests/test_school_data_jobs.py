from __future__ import annotations

from datetime import date

import yaml

from jobs.compact_ais import compact, same_rows
from jobs.refresh_visits import next_day

MANIFEST = "infra/k8s/spark/school/maintenance/cronjob-refresh-visits.yaml"


def test_next_day_stops_at_first_gap_and_never_ingests_today():
    first = date(2026, 11, 28)
    gap = date(2026, 11, 29)
    later = date(2026, 11, 30)
    today = date(2026, 12, 1)
    assert next_day(first, today, {first, later}.__contains__) == gap
    assert next_day(first, today, {first, gap, later}.__contains__) is None


def test_refresh_is_scheduled_and_runs_the_visits_job():
    from pathlib import Path

    spec = yaml.safe_load((Path(__file__).resolve().parents[2] / MANIFEST).read_text())["spec"]
    assert spec["suspend"] is False
    assert spec["concurrencyPolicy"] == "Forbid"
    pod = spec["jobTemplate"]["spec"]["template"]["spec"]
    assert not pod["automountServiceAccountToken"]
    assert "/opt/app/spark/jobs/refresh_visits.py" in pod["containers"][0]["args"]


def test_ais_compaction_preserves_duplicate_rows_and_leaves_raw_untouched(
    spark, tmp_path, monkeypatch
):
    base = tmp_path.as_uri()
    monkeypatch.setenv("HDFS_URI", base)
    monkeypatch.setenv("LAKE_ROOT", "")
    src = base + "/raw/ais_position"
    source = spark.createDataFrame(
        [(1, "2026-12-10"), (1, "2026-12-10"), (2, "2026-12-11")], ["mmsi", "day"]
    )
    source.repartition(2).write.partitionBy("day").parquet(src)
    day = date(2026, 12, 10)
    before = compact(spark, "ais_position", day, measure=True)
    assert before["rows"] == 2
    assert not (tmp_path / "curated").exists()
    after = compact(spark, "ais_position", day)
    assert after["compacted_files"] == 1
    assert [row.mmsi for row in spark.read.parquet(after["output"]).collect()] == [1, 1]
    assert compact(spark, "ais_position", day, measure=True) == before


def test_compaction_row_comparison_detects_missing_duplicates(spark):
    source = spark.createDataFrame([(1,), (1,), (2,)], ["mmsi"])
    reordered = spark.createDataFrame([(2,), (1,), (1,)], ["mmsi"])
    missing = spark.createDataFrame([(1,), (2,)], ["mmsi"])
    assert same_rows(source, reordered)
    assert not same_rows(source, missing)
