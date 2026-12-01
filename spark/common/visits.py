"""Visits (#20): one row per visit of a ship to the harbour, with departure, time in port and a
quality flag. The contract and the rules are in docs/spark-milestones.md (V1).

Input is the standardized AIS zone (`STANDARDIZED_SCHEMA` in common/esbjerg_r1.py). "Inside the
harbour" is the arrivals analysis' own test (`flag_rows`, `PORT_ZONE`), so visits and arrivals
agree on where the harbour is.
"""

from __future__ import annotations

from pyspark.sql import types as T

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
