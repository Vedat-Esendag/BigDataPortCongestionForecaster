"""Measure and compact a closed AIS day into a separate pilot dataset."""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from uuid import uuid4

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.config import lake_path

TOPICS = ("ais_position", "ais_static")
MAX_PILOT_ROWS = 100_000


def same_rows(source: DataFrame, output: DataFrame) -> bool:
    def counts(rows: DataFrame) -> Counter[str]:
        values = rows.select(F.to_json(F.struct(*rows.columns), {"ignoreNullFields": "false"}))
        return Counter(row[0] for row in values.collect())

    return counts(source) == counts(output)


def compact(spark: SparkSession, topic: str, day: date, *, measure: bool = False) -> dict:
    src = lake_path("raw", topic)
    run = uuid4().hex
    target = lake_path("curated", f"ais-compaction-pilot/{topic}/day={day}/run={run}")
    context = spark.sparkContext
    conf = context._jsc.hadoopConfiguration()
    path = context._jvm.org.apache.hadoop.fs.Path
    source_day, destination = path(f"{src}/day={day}"), path(target)
    raw_fs, output_fs = source_day.getFileSystem(conf), destination.getFileSystem(conf)
    # Read the streaming sink root so Spark honours its _spark_metadata commit log.
    rows = spark.read.parquet(src).where(F.col("day") == str(day)).drop("day").cache()
    try:
        raw = raw_fs.getContentSummary(source_day)
        count = rows.count()
        result = {
            "topic": topic,
            "day": str(day),
            "rows": count,
            "raw_files": raw.getFileCount(),
            "raw_bytes": raw.getLength(),
        }
        if measure or count == 0:
            return result
        if count > MAX_PILOT_ROWS:
            raise ValueError(f"Pilot row limit is {MAX_PILOT_ROWS:,}; found {count:,}")
        staging = path(destination.getParent(), f".pilot-{run}")
        try:
            rows.coalesce(1).write.mode("errorifexists").parquet(staging.toString())
            compacted = spark.read.parquet(staging.toString()).select(*rows.columns)
            if not same_rows(rows, compacted):
                raise RuntimeError("Compaction changed the source rows")
            size = output_fs.getContentSummary(staging)
            output_fs.mkdirs(destination.getParent())
            if output_fs.exists(destination) or not output_fs.rename(staging, destination):
                raise RuntimeError(f"Could not publish {target}")
            files = sum(
                1
                for entry in output_fs.listStatus(destination)
                if entry.getPath().getName().endswith(".parquet")
            )
            result.update(compacted_files=files, compacted_bytes=size.getLength(), output=target)
            return result
        finally:
            if output_fs.exists(staging):
                output_fs.delete(staging, True)
    finally:
        rows.unpersist()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topic", required=True, choices=TOPICS)
    parser.add_argument("--day", required=True, type=date.fromisoformat)
    parser.add_argument("--measure", action="store_true", help="Report counts without writing")
    args = parser.parse_args()
    if args.day > datetime.now(timezone.utc).date() - timedelta(days=2):
        parser.error("Choose a UTC day that ended at least 24 hours ago")
    spark = SparkSession.builder.appName("compact-ais-pilot").getOrCreate()
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        print(compact(spark, args.topic, args.day, measure=args.measure), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
