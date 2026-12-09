"""The live feed (aisstream, in the raw zone) in the layout of the cleaned DMA rows.

The models were trained on DMA rows (esbjerg_r1.STANDARDIZED_SCHEMA): ship type and navigation
status as DMA's text ("Cargo", "Under way using engine"), and the static data (type, length,
destination, ETA) on every position row. aisstream sends numeric codes, and its static data in
separate messages (ais.static). `standardized` closes that gap, so the live scorer
(jobs/score_live.py) can run the very functions the training tables were built with: visits,
ships in view, known_at, the destination class. Nothing is computed differently live.

    positions  /lake/raw/ais_position   kafka_to_lake.py, one row per position message
    static     /lake/raw/ais_static     one row per static message
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from common import esbjerg_r1 as r1

# AIS navigational status code -> DMA's text (ITU-R M.1371; the texts are DMA's spelling)
NAV_STATUS = {
    0: "Under way using engine",
    1: "At anchor",
    2: "Not under command",
    3: "Restricted maneuverability",
    4: "Constrained by her draught",
    5: "Moored",
    6: "Aground",
    7: "Engaged in fishing",
    8: "Under way sailing",
    9: "Reserved for future amendment [HSC]",
    10: "Reserved for future amendment [WIG]",
    11: "Power-driven vessel towing astern",
    12: "Power-driven vessel pushing ahead or towing alongside",
    13: "Reserved for future use",
    14: "AIS-SART",
    15: "Unknown value",
}
# AIS ship and cargo type code -> DMA's text. The second digit of 20-29, 40-49, 60-99 is the
# cargo category, which DMA keeps in a separate column.
_EXACT_TYPES = {
    0: "Undefined",
    30: "Fishing",
    31: "Towing",
    32: "Towing long/wide",
    33: "Dredging",
    34: "Diving",
    35: "Military",
    36: "Sailing",
    37: "Pleasure",
    38: "Reserved",
    39: "Reserved",
    50: "Pilot",
    51: "SAR",
    52: "Tug",
    53: "Port tender",
    54: "Anti-pollution",
    55: "Law enforcement",
    56: "Spare 1",
    57: "Spare 2",
    58: "Medical",
    59: "Not party to conflict",
}
_TYPE_DECADES = {2: "WIG", 4: "HSC", 6: "Passenger", 7: "Cargo", 8: "Tanker", 9: "Other"}
CLASS_A_MESSAGES = (1, 2, 3)  # position reports 1-3 are Class A; 18 and 19 are Class B


def ship_type_name(code: Column) -> Column:
    """DMA's ship type text for an AIS type code (null stays null, 1-19 are "Reserved")."""
    out = F.when(code.between(1, 19), F.lit("Reserved"))
    for value, name in _EXACT_TYPES.items():
        out = out.when(code == value, F.lit(name))
    for decade, name in _TYPE_DECADES.items():
        out = out.when(F.floor(code / 10) == decade, F.lit(name))
    return out.otherwise(F.lit(None))


def nav_status_name(code: Column) -> Column:
    out = F.lit(None).cast("string")
    for value, name in sorted(NAV_STATUS.items(), reverse=True):
        out = F.when(code == value, F.lit(name)).otherwise(out)
    return out


def _utc_day(ts: Column) -> Column:
    return F.date_format(ts, "yyyy-MM-dd")


def standardized(positions: DataFrame, static: DataFrame) -> DataFrame:
    """Raw live rows -> rows with the columns of esbjerg_r1.STANDARDIZED_SCHEMA.

    Each position gets the ship's static data as last sent at or before it (name, type, length,
    beam, draught, destination, ETA), the way DMA rows carry them. line_no is the Kafka offset,
    which orders the rows of one partition the way a file's line numbers do.
    Session time zone must be UTC (day and the ETA text are formatted in it).
    """
    p = positions.select(
        F.col("mmsi").cast("string").alias("mmsi"),
        F.col("event_time").alias("ts"),
        "lat",
        "lon",
        "sog",
        "cog",
        F.col("heading").cast("double").alias("heading"),
        nav_status_name(F.col("nav_status")).alias("nav"),
        F.when(F.col("message_type").isin(*CLASS_A_MESSAGES), F.lit("Class A"))
        .otherwise(F.lit("Class B"))
        .alias("mobile"),
        F.col("kafka_offset").cast("long").alias("line_no"),
        F.lit(0).alias("_o"),
    )
    s = static.select(
        F.col("mmsi").cast("string").alias("mmsi"),
        F.col("event_time").alias("ts"),
        F.col("imo").cast("string").alias("imo"),
        "name",
        ship_type_name(F.col("ship_type")).alias("shiptype"),
        F.col("beam_m").alias("width"),
        F.col("length_m").alias("length"),
        F.col("draught_m").alias("draught"),
        F.col("destination").alias("dest"),
        F.date_format("eta_broadcast", r1.ETA_FORMAT).alias("eta"),
        F.lit(1).alias("_o"),  # at equal times the static message counts as before
    )
    carried = ["imo", "name", "shiptype", "width", "length", "draught", "dest", "eta"]
    so_far = (
        Window.partitionBy("mmsi")
        .orderBy("ts", F.desc("_o"))
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    both = p.unionByName(s, allowMissingColumns=True)
    for c in carried:
        both = both.withColumn(c, F.last(c, ignorenulls=True).over(so_far))
    rows = both.where(F.col("_o") == 0).drop("_o")
    return rows.select(
        "ts",
        "mobile",
        "mmsi",
        "lat",
        "lon",
        "nav",
        "sog",
        "cog",
        "heading",
        "imo",
        "name",
        "shiptype",
        F.lit(None).cast("string").alias("cargotype"),
        "width",
        "length",
        "draught",
        "dest",
        "eta",
        F.date_format("ts", "yyyy-MM-dd HH:mm:ss").alias("ts_raw"),
        _utc_day(F.col("ts")).alias("day"),
        "line_no",
        F.floor(F.col("line_no") / F.lit(r1.THIN_CHUNK_ROWS)).cast("long").alias("chunk"),
    )
