"""Port calls from raw positions: where each ship is, when it stops, and each visit to the port.

This is the processing step between "positions are stored" and "we know something". It turns
millions of position reports into one row per port call, with the times a planner cares about:

    enter the port area -> wait at anchor (maybe) -> berth -> leave the berth -> leave the area

Input is the standardized AIS zone (`STANDARDIZED_SCHEMA` in common/esbjerg_r1.py). The same
functions work on the live stream's columns as long as `mmsi`, `ts`, `lat`, `lon`, `sog`, `nav`
are there. Everything is DataFrame and window functions: no Python UDFs, so Spark can spread
the work over the executors by ship.

Definitions (one place, used by every job; the Consistency requirement):
    zone      berth > anchorage > approach > outside, from config/ports.yaml (first match wins)
    stopped   SOG below STOP_SOG_KN knots, or navigational status "At anchor" / "Moored"
    stay      a run of consecutive reports of one ship with the same zone and stopped flag,
              cut when the ship is silent for longer than RUN_GAP
    anchor wait   stopped stays in the anchorage of at least MIN_ANCHOR_MIN minutes
    berthing      the first stopped stay in the berth area of at least MIN_BERTH_MIN minutes
    visit     consecutive reports inside the port area (any zone but outside), cut when the
              ship is silent or outside for longer than VISIT_GAP
"""

from __future__ import annotations

from collections.abc import Iterable
from itertools import pairwise

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from common.config import Polygon, Port

STOP_SOG_KN = 0.5
STOPPED_NAV = ("At anchor", "Moored")
RUN_GAP = "30 minutes"
VISIT_GAP = "3 hours"
MIN_ANCHOR_MIN = 30
MIN_BERTH_MIN = 15
MAX_STEP_MIN = 10  # a report "lasts" until the next one, but never longer than this
MAX_APPROACH_MIN = 24 * 60  # longer than this from entry to quay is not a normal arrival

# DMA "Ship type" text -> the groups the analysis reports on. Everything else is "other".
SHIP_GROUPS = {
    "Cargo": "merchant",
    "Tanker": "merchant",
    "HSC": "offshore_service",  # crew transfer vessels to the wind farms
    "Other": "offshore_service",  # service operation vessels, guard ships, jack-ups
    "Passenger": "passenger",
    "Fishing": "fishing",
}

ZONES = ("berth", "anchorage", "approach", "outside")


# ---------------------------------------------------------------- geometry
def in_polygon(lat: Column, lon: Column, polygon: Polygon) -> Column:
    """Ray casting as a Column expression. `polygon` is closed and in [lon, lat] order.

    Counts how many polygon edges a ray going east from the point crosses; odd means inside.
    Built from plain comparisons, so Spark can run it without a Python UDF.
    """
    crossings = F.lit(0)
    for (x1, y1), (x2, y2) in pairwise(polygon):
        if y1 == y2:  # a horizontal edge is never crossed by a horizontal ray
            continue
        straddles = (lat > min(y1, y2)) & (lat <= max(y1, y2))
        x_at_lat = F.lit(x1) + (lat - F.lit(y1)) * F.lit((x2 - x1) / (y2 - y1))
        crossings = crossings + F.when(straddles & (lon < x_at_lat), 1).otherwise(0)
    return F.coalesce(crossings % 2 == 1, F.lit(False))


def zone(lat: Column, lon: Column, port: Port) -> Column:
    """The zone of a position. A null position is "outside"."""
    return (
        F.when(in_polygon(lat, lon, port.berth_area), "berth")
        .when(in_polygon(lat, lon, port.anchorage), "anchorage")
        .when(in_polygon(lat, lon, port.approach_zone), "approach")
        .otherwise("outside")
    )


def haversine_nm(lat1: Column, lon1: Column, lat2: float, lon2: float) -> Column:
    """Great-circle distance in nautical miles from a column position to a fixed point."""
    r_nm = 3440.065
    dlat = F.radians(F.lit(lat2) - lat1)
    dlon = F.radians(F.lit(lon2) - lon1)
    a = F.pow(F.sin(dlat / 2), 2) + F.cos(F.radians(lat1)) * F.cos(F.radians(F.lit(lat2))) * F.pow(
        F.sin(dlon / 2), 2
    )
    return F.lit(2 * r_nm) * F.asin(F.sqrt(a))


# ---------------------------------------------------------------- per-report steps
def thin(positions: DataFrame) -> DataFrame:
    """One report per ship per minute (the first), Class A ships only, typed mmsi.

    A ship at sea reports every 2 to 10 seconds; one per minute is plenty for events measured in
    minutes and cuts the rows by about 5 to 10 times before the window steps below.
    """
    rows = positions.where(F.col("ts").isNotNull() & F.col("lat").isNotNull())
    if "mobile" in rows.columns:
        rows = rows.where(F.col("mobile") == "Class A")
    rows = rows.withColumn("mmsi", F.col("mmsi").cast("long")).withColumn(
        "minute", F.date_trunc("minute", "ts")
    )
    first = Window.partitionBy("mmsi", "minute").orderBy("ts")
    return rows.withColumn("_n", F.row_number().over(first)).where("_n = 1").drop("_n", "minute")


def label(rows: DataFrame, port: Port) -> DataFrame:
    """Add `zone`, `stopped`, `step_min` (how long this report stands for) and `port`."""
    stopped = F.coalesce(F.col("sog") < STOP_SOG_KN, F.lit(False)) | F.coalesce(
        F.col("nav").isin(*STOPPED_NAV), F.lit(False)
    )
    by_ship = Window.partitionBy("mmsi").orderBy("ts")
    to_next = (F.unix_timestamp(F.lead("ts").over(by_ship)) - F.unix_timestamp("ts")) / 60.0
    return (
        rows.withColumn("zone", zone(F.col("lat"), F.col("lon"), port))
        .withColumn("stopped", stopped)
        .withColumn(
            "step_min", F.least(F.coalesce(to_next, F.lit(1.0)), F.lit(float(MAX_STEP_MIN)))
        )
        .withColumn("port", F.lit(port.id))
    )


def ship_info(positions: DataFrame) -> DataFrame:
    """One row per ship: name, ship type, group, length, draught. Most common known value wins.

    DMA writes "Undefined" on many reports of a ship whose type is known from its other reports,
    so a per-row value is not enough.
    """
    known = positions.withColumn("mmsi", F.col("mmsi").cast("long"))

    def mode(col: str) -> DataFrame:
        counted = (
            known.where(F.col(col).isNotNull() & ~F.col(col).isin("Undefined", "Unknown"))
            .groupBy("mmsi", col)
            .count()
        )
        best = Window.partitionBy("mmsi").orderBy(F.desc("count"), col)
        return (
            counted.withColumn("_n", F.row_number().over(best)).where("_n = 1").select("mmsi", col)
        )

    sizes = known.groupBy("mmsi").agg(
        F.max("length").alias("length_m"), F.max("draught").alias("draught_m")
    )
    info = (
        mode("name")
        .join(mode("shiptype"), "mmsi", "full")
        .join(sizes, "mmsi", "full")
        .withColumnRenamed("shiptype", "ship_type")
    )
    group = F.lit(None).cast("string")
    for ship_type, name in SHIP_GROUPS.items():
        group = F.when(F.col("ship_type") == ship_type, name).otherwise(group)
    return info.withColumn("ship_group", F.coalesce(group, F.lit("other")))


# ---------------------------------------------------------------- stays and visits
def _runs(rows: DataFrame, keys: Iterable[str], gap: str) -> Column:
    """A run id per ship: grows by one when any key changes or the ship is silent > gap."""
    by_ship = Window.partitionBy("mmsi").orderBy("ts")
    changed = F.lit(False)
    for k in keys:
        changed = changed | ~F.lag(k).over(by_ship).eqNullSafe(F.col(k))
    silent = F.lag("ts").over(by_ship) < F.col("ts") - F.expr(f"INTERVAL {gap}")
    new_run = F.coalesce(changed | silent, F.lit(True)).cast("int")
    return F.sum(new_run).over(by_ship.rowsBetween(Window.unboundedPreceding, 0))


def stays(labelled: DataFrame) -> DataFrame:
    """Runs of one ship in one zone with the same stopped flag: start, end, minutes, position."""
    runs = labelled.withColumn("run", _runs(labelled, ["zone", "stopped"], RUN_GAP))
    return runs.groupBy("port", "mmsi", "run", "zone", "stopped").agg(
        F.min("ts").alias("start"),
        F.max("ts").alias("end"),
        F.sum("step_min").alias("minutes"),
        F.avg("lat").alias("lat"),
        F.avg("lon").alias("lon"),
    )


def visits(labelled: DataFrame, data_start, data_end) -> DataFrame:
    """One row per port call. `data_start` / `data_end` bound the data, to flag cut visits.

    Columns: port, mmsi, visit, enter_time, exit_time, enter_lat, enter_lon, enter_sog,
    anchor_start, anchor_min, berth_time, berth_lat, berth_lon, depart_time, eta_broadcast_raw,
    outcome (berthed / anchored_only / passed_through), cut_at_start, cut_at_end.
    """
    inside = labelled.where(F.col("zone") != "outside")
    inside = inside.withColumn("visit", _runs(inside, [], VISIT_GAP))

    # The ship's own ETA as it was when it entered: the last value sent in its first 30 minutes.
    first_rows = Window.partitionBy("mmsi", "visit").orderBy("ts")
    inside = inside.withColumn(
        "_t0",
        F.min("ts").over(
            first_rows.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
        ),
    )

    run_keys = ["zone", "stopped"]
    with_runs = inside.withColumn("run", _runs(inside, run_keys, RUN_GAP))
    run_len = Window.partitionBy("mmsi", "visit", "run")
    with_runs = with_runs.withColumn("run_min", F.sum("step_min").over(run_len)).withColumn(
        "run_start", F.min("ts").over(run_len)
    )
    is_anchor = (
        (F.col("zone") == "anchorage") & F.col("stopped") & (F.col("run_min") >= MIN_ANCHOR_MIN)
    )
    is_berth = (F.col("zone") == "berth") & F.col("stopped") & (F.col("run_min") >= MIN_BERTH_MIN)

    per_visit = with_runs.groupBy("port", "mmsi", "visit").agg(
        F.min("ts").alias("enter_time"),
        F.max("ts").alias("exit_time"),
        F.min_by("lat", "ts").alias("enter_lat"),
        F.min_by("lon", "ts").alias("enter_lon"),
        F.min_by("sog", "ts").alias("enter_sog"),
        F.min(F.when(is_berth, F.col("run_start"))).alias("berth_time"),
        F.max(F.when(is_berth, F.col("ts"))).alias("depart_time"),
        F.max_by(
            "eta",
            F.when(
                F.col("eta").isNotNull()
                & (F.col("ts") <= F.col("_t0") + F.expr("INTERVAL 30 minutes")),
                F.col("ts"),
            ),
        ).alias("eta_broadcast_raw"),
        F.min(F.when(is_anchor, F.col("ts"))).alias("_anchor_first"),
        # Anchor minutes are counted only before the berthing, so a ship that anchors again
        # after leaving the quay does not count as waiting for a berth.
        F.collect_list(F.when(is_anchor, F.struct("ts", "step_min"))).alias("_anchor_rows"),
    )
    anchor_before_berth = F.aggregate(
        F.filter(
            "_anchor_rows",
            lambda r: F.col("berth_time").isNull() | (r["ts"] < F.col("berth_time")),
        ),
        F.lit(0.0),
        lambda acc, r: acc + r["step_min"],
    )
    berth_pos = (
        with_runs.where(is_berth)
        .groupBy("mmsi", "visit")
        .agg(F.min_by("lat", "ts").alias("berth_lat"), F.min_by("lon", "ts").alias("berth_lon"))
    )
    out = (
        per_visit.withColumn("anchor_min", anchor_before_berth)
        .withColumn(
            "anchor_start",
            F.when(F.col("anchor_min") > 0, F.col("_anchor_first")),
        )
        .drop("_anchor_rows", "_anchor_first")
        .join(berth_pos, ["mmsi", "visit"], "left")
        .withColumn(
            "outcome",
            F.when(F.col("berth_time").isNotNull(), "berthed")
            .when(F.col("anchor_min") > 0, "anchored_only")
            .otherwise("passed_through"),
        )
        .withColumn(
            "cut_at_start", F.col("enter_time") < F.lit(data_start) + F.expr("INTERVAL 30 minutes")
        )
        .withColumn(
            "cut_at_end", F.col("exit_time") > F.lit(data_end) - F.expr("INTERVAL 30 minutes")
        )
    )
    return out


def parse_eta(raw: Column, seen: Column) -> Column:
    """DMA ETA text "dd/MM/yyyy HH:mm:ss" -> timestamp, with the year repaired.

    AIS carries no year in the ETA; DMA fills one in, often wrong (an ETA of 24/03/2026 sent in
    September 2025). Take day, month and time from the text and pick the year that puts the ETA
    closest to the moment it was seen (`seen`). ETAs more than 30 days away are dropped: they are
    defaults like "00/00 24:60" or stale values nobody updated.
    """
    t = F.try_to_timestamp(raw, F.lit("dd/MM/yyyy HH:mm:ss"))
    year = F.year(seen)

    def with_year(y: Column) -> Column:
        return F.make_timestamp(y, F.month(t), F.dayofmonth(t), F.hour(t), F.minute(t), F.lit(0))

    candidates = [with_year(year - 1), with_year(year), with_year(year + 1)]
    dist = [F.abs(F.unix_timestamp(c) - F.unix_timestamp(seen)) for c in candidates]
    best = (
        F.when((dist[0] <= dist[1]) & (dist[0] <= dist[2]), candidates[0])
        .when(dist[1] <= dist[2], candidates[1])
        .otherwise(candidates[2])
    )
    within = F.abs(F.unix_timestamp(best) - F.unix_timestamp(seen)) <= 30 * 24 * 3600
    return F.when(t.isNotNull() & within, best)


def port_calls(positions: DataFrame, port: Port) -> DataFrame:
    """The full step: standardized positions -> one row per port call with ship info and the
    measures the analysis uses (all in minutes):

        wait_min        minutes at anchor before berthing (0 when the ship went straight in)
        approach_min    from entering the port area to berthing
        eta_error_min   berthing minus the ship's own ETA at entry (positive = later than said)
        baseline_eta    a naive ETA: entry time + distance to the berth / speed at entry
        baseline_error_min   berthing minus that naive ETA
    """
    rows = thin(positions)
    bounds = rows.agg(F.min("ts").alias("a"), F.max("ts").alias("b")).first()
    labelled = label(rows, port)
    calls = visits(labelled, bounds["a"], bounds["b"])
    info = ship_info(positions)
    centre_lat = sum(p[1] for p in port.berth_area[:-1]) / (len(port.berth_area) - 1)
    centre_lon = sum(p[0] for p in port.berth_area[:-1]) / (len(port.berth_area) - 1)
    minutes = lambda a, b: (F.unix_timestamp(a) - F.unix_timestamp(b)) / 60.0  # noqa: E731
    dist_nm = haversine_nm(F.col("enter_lat"), F.col("enter_lon"), centre_lat, centre_lon)
    baseline = F.when(
        F.col("enter_sog") >= 1.0,
        F.timestamp_seconds(
            F.unix_timestamp("enter_time") + (dist_nm / F.col("enter_sog") * 3600).cast("long")
        ),
    )
    return (
        calls.join(info, "mmsi", "left")
        .withColumn("eta_broadcast", parse_eta(F.col("eta_broadcast_raw"), F.col("enter_time")))
        .withColumn("wait_min", F.when(F.col("berth_time").isNotNull(), F.col("anchor_min")))
        .withColumn("approach_min", minutes(F.col("berth_time"), F.col("enter_time")))
        .withColumn("eta_error_min", minutes(F.col("berth_time"), F.col("eta_broadcast")))
        .withColumn("distance_nm", dist_nm)
        .withColumn("baseline_eta", baseline)
        .withColumn("baseline_error_min", minutes(F.col("berth_time"), F.col("baseline_eta")))
        .withColumn("day", F.date_format("enter_time", "yyyy-MM-dd"))
    )
