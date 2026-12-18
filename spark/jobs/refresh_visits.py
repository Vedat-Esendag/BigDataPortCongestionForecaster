"""Publish the next available DMA day through the visits pipeline."""

from __future__ import annotations

import argparse
import os
from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone
from urllib.parse import urlsplit

from pyspark.sql import SparkSession

from common import esbjerg_r1 as r1
from common.config import get_port, lake_path, load_ports
from jobs import clean_dma, esbjerg_visits, load_cassandra


def next_day(first: date, today: date, published: Callable[[date], bool]) -> date | None:
    """Process contiguous days and stop before today's still-incomplete file."""
    day = first
    while day < today:
        if not published(day):
            return day
        day += timedelta(days=1)
    return None


def refresh(spark: SparkSession, first: date, today: date) -> None:
    # The image ships the same loader used by the one-off ingestion Job.
    from cassandra.concurrent import execute_concurrent

    from scripts import load_dma

    def marker(day: date):
        return clean_dma._fs(spark, lake_path("curated", f"_operations/visit-refresh/{day}.done"))

    def published(day: date) -> bool:
        path, fs = marker(day)
        return fs.exists(path)

    day = next_day(first, today, published)
    if day is None:
        print("[visit-refresh] No complete day left to check.", flush=True)
        return

    landing = lake_path("landing", "dma")
    if clean_dma.file_size(spark, clean_dma.landing_file(landing, day.isoformat())) is None:
        # WebHDFS accepts lake-relative paths, while Spark uses the configured URI.
        result = load_dma.main(
            [
                "--from",
                str(day),
                "--to",
                str(day),
                "--landing",
                urlsplit(landing).path,
            ]
        )
        if result == load_dma.EXIT_NOT_PUBLISHED:
            print(f"[visit-refresh] {day} is not published yet.", flush=True)
            return
        if result != load_dma.EXIT_OK:
            raise RuntimeError(f"DMA load failed for {day} (exit {result})")

    box = get_port(load_ports(), "dkebj").bbox
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    report = clean_dma.clean_day(spark, landing, str(day), box, run_id)
    if not report["balanced"]:
        raise RuntimeError(f"Unbalanced cleaned rows for {day}")

    std = r1.read_lake(spark, r1.standardized_path("dma"))
    # A new day can complete a stay that began in an earlier month.
    months = esbjerg_visits.lake_months(std)
    visits_path = r1.curated_path("visits")
    visits = esbjerg_visits.visits_for_months(std, months).cache()
    try:
        rows = load_cassandra.to_rows(visits)
        if rows:
            esbjerg_visits.write_months(visits, visits_path)
    finally:
        visits.unpersist()
    if not rows:
        raise RuntimeError("The rebuilt visits table has no rows")
    cluster, session = load_cassandra.connect(
        os.environ.get("CASSANDRA_CONTACT_POINTS", "cassandra").split(","),
        int(os.environ.get("CASSANDRA_PORT", "9042")),
        os.environ.get("CASSANDRA_KEYSPACE", "portcongestion"),
    )
    try:
        counts = load_cassandra.load(session, rows, execute_concurrent, months)
    finally:
        cluster.shutdown()
    if counts["loaded"] != len(rows) or counts["visits_by_port_month"] != counts["stays_by_vessel"]:
        raise RuntimeError(f"Cassandra counts differ from the rebuilt visits: {counts}")
    path, fs = marker(day)
    fs.mkdirs(path.getParent())
    if not fs.createNewFile(path):
        raise RuntimeError(f"Could not publish refresh marker for {day}")
    print(f"[visit-refresh] {day} published with counts {counts}", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--first-day", required=True, type=date.fromisoformat)
    args = parser.parse_args()
    spark = SparkSession.builder.appName("refresh-visits").getOrCreate()
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        refresh(spark, args.first_day, datetime.now(timezone.utc).date())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
