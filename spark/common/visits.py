"""Visits (#20): one row per visit of a ship to the harbour, with departure, time in port and a
quality flag. The contract and the rules are in docs/spark-milestones.md (V1).

Input is the standardized AIS zone (`STANDARDIZED_SCHEMA` in common/esbjerg_r1.py). "Inside the
harbour" is the arrivals analysis' own test (`flag_rows`, `PORT_ZONE`), so visits and arrivals
agree on where the harbour is.
"""

from __future__ import annotations

from collections.abc import Iterable

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common import esbjerg_r1 as r1

PORT_ID = "dkebj"

# The thresholds of the rules, in one place so the team can tune them.
SHORT_EXIT_MIN = 30  # an exit shorter than this is edge jitter: the visit goes on
AMBIGUOUS_GAP_MIN = 6 * 60  # a silence longer than this inside a visit makes it ambiguous
MIN_STAY_MIN = 10  # a stay shorter than this is ambiguous
PAD_DAYS = 2  # days read on each side of a month, so visits across its edges are found whole

COMPLETE, INCOMPLETE, AMBIGUOUS = "complete", "incomplete", "ambiguous"
QUALITIES = (COMPLETE, INCOMPLETE, AMBIGUOUS)

REASON_INSIDE_AT_START = "already inside at window start"
REASON_NO_EXIT = "no exit seen before window end"
REASON_LONG_GAP = "gap over 6 h inside the visit"
REASON_SHORT_STAY = "stay under 10 min"

# The columns of `Visit` in services/dashboard/src/types.ts, in that order.
VISITS_SCHEMA = T.StructType(
    [
        T.StructField("port", T.StringType(), False),
        T.StructField("visit_id", T.StringType(), False),
        T.StructField("mmsi", T.LongType(), False),
        T.StructField("name", T.StringType()),
        T.StructField("ship_type", T.StringType(), False),
        T.StructField("length", T.DoubleType()),
        T.StructField("large", T.BooleanType(), False),
        T.StructField("arrival", T.TimestampType(), False),
        T.StructField("departure", T.TimestampType()),
        T.StructField("stay_min", T.DoubleType()),
        T.StructField("quality", T.StringType(), False),
        T.StructField("quality_reason", T.StringType()),
        T.StructField("messages", T.IntegerType(), False),
        T.StructField("max_gap_min", T.DoubleType(), False),
        T.StructField("block", T.IntegerType(), False),
        T.StructField("month", T.StringType(), False),
    ]
)
VISITS_COLUMNS = tuple(VISITS_SCHEMA.fieldNames())

ARRIVAL_ID_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"  # needs spark.sql.session.timeZone UTC


def _running_count(flag: Column, window: Window) -> Column:
    """1, 2, 3, ...: how many rows up to this one have `flag` set (PR #38's run-numbering)."""
    return F.sum(flag.cast("int")).over(window.rowsBetween(Window.unboundedPreceding, 0))


def find_visits(std: DataFrame, days: Iterable[str], port_id: str = PORT_ID) -> DataFrame:
    """Standardized rows of `days` -> one row per visit, with the columns of VISITS_SCHEMA.

    "The window" of the rules is the rows given: a ship already inside at its first row, or
    still inside at its last, gets an incomplete visit.

    Steps, per ship in time order:
      1. thin to one Class A message per minute and flag rows inside PORT_ZONE (arrivals analysis)
      2. an inside run starts at each inside row after an outside row (or at the first row); the
         outside rows after a run belong to it, so a run is "inside, then maybe outside"
      3. the exit after a run lasts from its first outside row to the next run's first row; an
         exit under SHORT_EXIT_MIN joins the two runs into one visit
      4. per visit: arrival, departure (the last inside row, if the ship was then seen outside),
         messages, longest gap, ship details, quality
    """
    a = r1.class_a_thinned(std, days)
    a = a.withColumn("mmsi", F.col("mmsi").cast("long")).where(F.col("mmsi").isNotNull())
    a = r1.flag_rows(r1.add_blocks(a))
    types = r1.ship_types(a)

    by_ship = Window.partitionBy("mmsi").orderBy("ts")
    inside = F.col("in_zone")
    enters = inside & F.coalesce(~F.lag("in_zone").over(by_ship), F.lit(True))
    a = a.withColumn("run", _running_count(enters, by_ship))
    starts_inside = a.groupBy("mmsi").agg(F.min_by("in_zone", "ts").alias("starts_inside"))

    # 2-3: one row per run, then runs -> visits
    in_runs = a.where(F.col("run") >= 1)
    runs = in_runs.groupBy("mmsi", "run").agg(
        F.min(F.when(inside, F.col("ts"))).alias("run_start"),
        F.max(F.when(inside, F.col("ts"))).alias("run_end"),
        F.min(F.when(~inside, F.col("ts"))).alias("first_out"),
    )
    by_run = Window.partitionBy("mmsi").orderBy("run")
    runs = runs.withColumn(
        "exit_min", r1._minutes(F.col("first_out"), F.lead("run_start").over(by_run))
    )
    runs = runs.withColumn(
        "new_visit", F.coalesce(F.lag("exit_min").over(by_run) >= SHORT_EXIT_MIN, F.lit(True))
    ).withColumn("visit", _running_count(F.col("new_visit"), by_run))

    per_visit = (
        runs.groupBy("mmsi", "visit")
        .agg(
            F.min("run_start").alias("arrival"),
            F.max("run_end").alias("last_inside"),
            F.max_by("first_out", "run").alias("exit_seen"),
            F.min("run").alias("first_run"),
        )
        .join(starts_inside, "mmsi")
        .withColumn("departure", F.when(F.col("exit_seen").isNotNull(), F.col("last_inside")))
        .withColumn("cut_at_start", (F.col("first_run") == 1) & F.col("starts_inside"))
    )

    # 4: the ship's rows from arrival to the last inside row, short exits included
    rows = (
        in_runs.join(runs.select("mmsi", "run", "visit"), ["mmsi", "run"])
        .join(per_visit.select("mmsi", "visit", "arrival", "last_inside"), ["mmsi", "visit"])
        .where(F.col("ts").between(F.col("arrival"), F.col("last_inside")))
    )
    by_visit = Window.partitionBy("mmsi", "visit").orderBy("ts")
    rows = rows.withColumn("gap_min", r1._minutes(F.lag("ts").over(by_visit), F.col("ts")))
    measures = rows.groupBy("mmsi", "visit").agg(
        F.count(F.when(inside, 1)).alias("messages"),
        F.coalesce(F.max("gap_min"), F.lit(0.0)).alias("max_gap_min"),
        F.min_by("name", F.when(inside & F.col("name").isNotNull(), F.col("ts"))).alias("name"),
        F.max(F.when(inside, F.col("length"))).alias("length"),
        F.min_by("block", "ts").alias("block"),
    )

    out = (
        per_visit.join(measures, ["mmsi", "visit"])
        .join(types, "mmsi", "left")
        .withColumn("ship_type", F.coalesce(F.col("type"), F.lit("Undefined")))
        .withColumn("stay_min", r1._minutes(F.col("arrival"), F.col("departure")))
    )
    incomplete = F.col("cut_at_start") | F.col("departure").isNull()
    long_gap = F.col("max_gap_min") > AMBIGUOUS_GAP_MIN
    short_stay = F.coalesce(F.col("stay_min") < MIN_STAY_MIN, F.lit(False))
    quality = (
        F.when(incomplete, INCOMPLETE).when(long_gap | short_stay, AMBIGUOUS).otherwise(COMPLETE)
    )
    reason = F.when(
        incomplete,
        F.concat_ws(
            "; ",
            F.when(F.col("cut_at_start"), F.lit(REASON_INSIDE_AT_START)),
            F.when(F.col("departure").isNull(), F.lit(REASON_NO_EXIT)),
        ),
    ).when(
        long_gap | short_stay,
        F.concat_ws(
            "; ",
            F.when(long_gap, F.lit(REASON_LONG_GAP)),
            F.when(short_stay, F.lit(REASON_SHORT_STAY)),
        ),
    )
    return out.select(
        F.lit(port_id).alias("port"),
        F.concat_ws(
            "-", F.col("mmsi").cast("string"), F.date_format("arrival", ARRIVAL_ID_FORMAT)
        ).alias("visit_id"),
        "mmsi",
        "name",
        "ship_type",
        "length",
        r1.large_ship(F.col("ship_type"), F.col("length")).alias("large"),
        "arrival",
        "departure",
        "stay_min",
        quality.alias("quality"),
        reason.alias("quality_reason"),
        F.col("messages").cast("int").alias("messages"),
        "max_gap_min",
        F.col("block").cast("int").alias("block"),
        F.date_format("arrival", "yyyy-MM").alias("month"),
    )
