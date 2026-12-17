"""One profile per vessel from the static data it sent in the port box (M2, vessel_profiles).

    in   rows in the standardized layout (esbjerg_r1.STANDARDIZED_SCHEMA): DMA's cleaned rows
         (source=dma) and the live feed's static messages after the last DMA day
    out  one row per MMSI: name, IMO, ship type, length, width, draught range, top destinations,
         first and last seen, flag, group (common/vessel_groups.py)

How a value is picked (the method of the M2 data2 report, section 2):
* name, IMO, ship type, length, width: the value the vessel sent on the most rows; on a tie, the
  one it sent last. Empty values, an IMO of 0, a type of "Undefined" and a size of 0 do not count.
* draught: the smallest and largest value above 0.
* destinations: the 3 texts sent on the most rows, upper-cased and trimmed (ties: the newest).
* flag: the country of the MMSI's MID (its first 3 digits, for a 9-digit MMSI starting with 2 to
  7) in ITU's table (config/itu_mid.json). Anything else is "unknown".
* DMA wins: a field takes the live feed's value only when DMA has none for that vessel. First and
  last seen cover both.

The rows are first folded to one row per vessel and value combination, with how many rows sent
it and when it was last sent, so the picks run over a few thousand rows, not millions.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common import vessel_groups as G
from common.config import config_dir

SOURCE_DMA = "dma"
SOURCE_LIVE = "live"
UNKNOWN_FLAG = "unknown"
TOP_DESTINATIONS = 3
# Static columns in the standardized layout that a profile reads
STATIC_COLUMNS = ("imo", "name", "shiptype", "width", "length", "draught", "dest")
# Profile columns, in the order of the vessel_profiles table (cassandra/schema.cql) after `port`
COLUMNS = (
    "mmsi",
    "name",
    "imo",
    "ship_type",
    "length",
    "width",
    "draught_min",
    "draught_max",
    "destinations",
    "flag",
    "flag_mid",
    "first_seen",
    "last_seen",
    "vessel_group",
    "merchant",
    "sources",
)
_PARENTHESES = re.compile(r"\s*\(.*\)\s*$")


def load_mid_table(path: Path | None = None) -> dict[str, str]:
    """MID -> country, with ITU's "(Republic of)" style endings removed ("Cyprus")."""
    raw = json.loads((path or config_dir() / "itu_mid.json").read_text())
    return {mid: _PARENTHESES.sub("", country).strip() for mid, country in raw["mids"].items()}


def mid_of(mmsi: str | int | None) -> str | None:
    """The MID of a ship MMSI: 9 digits starting with 2 to 7. None for anything else."""
    text = str(mmsi) if mmsi is not None else ""
    return text[:3] if len(text) == 9 and text.isdigit() and text[0] in "234567" else None


def flag_of(mmsi: str | int | None, mids: dict[str, str]) -> tuple[str, str | None]:
    """(country or "unknown", MID or None)."""
    mid = mid_of(mmsi)
    return (mids.get(mid, UNKNOWN_FLAG) if mid else UNKNOWN_FLAG), mid


def variants(rows: DataFrame) -> DataFrame:
    """Rows -> one row per mmsi and static value combination: n (rows), last (newest ts),
    first (oldest ts). Empty text and placeholder values are nulled first."""
    text = lambda c: F.when(F.trim(F.col(c)) != "", F.trim(F.col(c)))  # noqa: E731
    size = lambda c: F.when(F.col(c) > 0, F.col(c).cast("double"))  # noqa: E731
    clean = rows.select(
        F.col("mmsi").cast("string").alias("mmsi"),
        "ts",
        F.when(text("imo") != "0", text("imo")).alias("imo"),
        text("name").alias("name"),
        F.when(text("shiptype") != "Undefined", text("shiptype")).alias("shiptype"),
        size("width").alias("width"),
        size("length").alias("length"),
        size("draught").alias("draught"),
        F.upper(text("dest")).alias("dest"),
    ).where(F.col("mmsi").isNotNull())
    return clean.groupBy("mmsi", *STATIC_COLUMNS).agg(
        F.count(F.lit(1)).alias("n"), F.max("ts").alias("last"), F.min("ts").alias("first")
    )


def _pick(v: DataFrame, column: str) -> DataFrame:
    """mmsi -> the value of `column` sent on most rows (ties: sent last)."""
    counted = (
        v.where(F.col(column).isNotNull())
        .groupBy("mmsi", column)
        .agg(F.sum("n").alias("_n"), F.max("last").alias("_last"))
    )
    best = Window.partitionBy("mmsi").orderBy(F.desc("_n"), F.desc("_last"), F.asc(column))
    return (
        counted.withColumn("_k", F.row_number().over(best))
        .where(F.col("_k") == 1)
        .select("mmsi", column)
    )


def fold(v: DataFrame) -> DataFrame:
    """Variants of one source -> one row per mmsi: name, imo, ship_type, length, width,
    draught_min, draught_max, destinations, first_seen, last_seen."""
    seen = v.groupBy("mmsi").agg(
        F.min("first").alias("first_seen"),
        F.max("last").alias("last_seen"),
        F.min("draught").alias("draught_min"),
        F.max("draught").alias("draught_max"),
    )
    dest = (
        v.where(F.col("dest").isNotNull())
        .groupBy("mmsi", "dest")
        .agg(F.sum("n").alias("_n"), F.max("last").alias("_last"))
    )
    top = Window.partitionBy("mmsi").orderBy(F.desc("_n"), F.desc("_last"), F.asc("dest"))
    dest = (
        dest.withColumn("_k", F.row_number().over(top))
        .where(F.col("_k") <= TOP_DESTINATIONS)
        .groupBy("mmsi")
        .agg(F.sort_array(F.collect_list(F.struct("_k", "dest"))).alias("_d"))
        .select("mmsi", F.col("_d.dest").alias("destinations"))
    )
    out = seen
    for column in ("name", "imo", "shiptype", "length", "width"):
        out = out.join(_pick(v, column), "mmsi", "left")
    return out.join(dest, "mmsi", "left").withColumnRenamed("shiptype", "ship_type")


def combine(dma: DataFrame, live: DataFrame | None) -> DataFrame:
    """DMA's profile, with the live feed's values where DMA has none (and live-only vessels)."""
    picked = (
        "name",
        "imo",
        "ship_type",
        "length",
        "width",
        "draught_min",
        "draught_max",
        "destinations",
    )
    d = dma.withColumn("_dma", F.lit(True))
    if live is None:
        return d.withColumn("sources", F.lit(SOURCE_DMA)).drop("_dma")
    lv = live.select("mmsi", *[F.col(c).alias(f"live_{c}") for c in live.columns if c != "mmsi"])
    both = d.join(lv.withColumn("_live", F.lit(True)), "mmsi", "full_outer")
    sources = F.concat_ws(
        ",",
        F.when(F.col("_dma"), F.lit(SOURCE_DMA)),
        F.when(F.col("_live"), F.lit(SOURCE_LIVE)),
    )
    return both.select(
        "mmsi",
        *[F.coalesce(F.col(c), F.col(f"live_{c}")).alias(c) for c in picked],
        F.least("first_seen", "live_first_seen").alias("first_seen"),
        F.greatest("last_seen", "live_last_seen").alias("last_seen"),
        sources.alias("sources"),
    )


def with_flag_and_group(profiles: DataFrame, mids: dict[str, str]) -> DataFrame:
    """Add flag, flag_mid, vessel_group and merchant, and order the columns as COLUMNS."""
    mid = F.when(F.col("mmsi").rlike("^[2-7][0-9]{8}$"), F.substring("mmsi", 1, 3))
    table = F.create_map(*[F.lit(x) for pair in sorted(mids.items()) for x in pair])
    group = G.group_column(F.col("ship_type"), F.col("length"), F.col("mmsi"))
    return (
        profiles.withColumn("flag_mid", mid)
        .withColumn("flag", F.coalesce(table[F.col("flag_mid")], F.lit(UNKNOWN_FLAG)))
        .withColumn("vessel_group", group)
        .withColumn("merchant", F.col("vessel_group") == F.lit(G.MERCHANT))
        .withColumn("mmsi", F.col("mmsi").cast(T.LongType()))
        .where(F.col("mmsi").isNotNull())
        .select(*COLUMNS)
    )


def build(dma_rows: DataFrame, live_rows: DataFrame | None, mids: dict[str, str]) -> DataFrame:
    """The whole fold: standardized rows of both sources -> one profile row per vessel."""
    dma = fold(variants(dma_rows))
    live = fold(variants(live_rows)) if live_rows is not None else None
    return with_flag_and_group(combine(dma, live), mids)


def fill_rates(rows: list[dict]) -> dict[str, float]:
    """Share of profiles with each field set, in percent (0 to 100), for the data quality page."""
    fields = ("name", "imo", "ship_type", "length", "width", "draught_max", "destinations")
    n = len(rows)
    out = {}
    for f in fields:
        filled = sum(1 for r in rows if r.get(f) not in (None, [], ""))
        out[f] = round(100.0 * filled / n, 1) if n else 0.0
    out["flag"] = (
        round(100.0 * sum(1 for r in rows if r.get("flag") != UNKNOWN_FLAG) / n, 1) if n else 0.0
    )
    return out
