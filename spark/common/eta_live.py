"""#78: the ETA of the ships near Esbjerg right now, from the live feed.

At a moment t, every ship that sent a position in the IN_VIEW_MIN minutes before t, outside the
harbour zone, gets one row with the features the ETA model was trained on, computed by the
functions that built the training table (common.eta_dataset), so nothing is computed
differently live:

    features   the ship's last position before t is the snapshot. sog_mean_30min, known_at
               (type, length, destination), the distance and closing speed, the broadcast ETA
               (with_broadcast_eta) and the baselines (add_labels_and_baselines) as in training.
               minutes_since_departure counts from the ship's last departure seen in the visits.
    status     heading_in when the ship closes on the port at the hybrid's min_closing_kn or more;
               leaving when it moves away at least that fast; waiting_off_port otherwise (lying
               at the anchorage or drifting nearby). Only heading_in gets an ETA.
    ETA        the committed hybrid (docs/eta/results/selection.json, stored in the model's
               metadata): distance / speed when that says under cutoff_min and the ship is heading
               in, else the model. Counted from the position, like the snapshots it learned from.
    typical error  the hybrid's median error on the validation split for that lead, in minutes
               (selection.json validation_bands): about half of the validation snapshots were
               off by less. It is a typical error, never a confidence interval. The band is
               picked by the predicted minutes, not the true ones, which are unknown live.

The live feed (aisstream) sees ships only close to the coast, far less than the history box the
model was trained on (docs/eta/HOW_IT_WORKS.md, "Live scoring"), so live a ship gets its ETA late.
"""

from __future__ import annotations

import bisect
from collections.abc import Sequence
from datetime import datetime, timedelta

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from common import esbjerg_r1 as r1
from common import eta_dataset as eta
from common.config import Port

IN_VIEW_MIN = 30  # a ship is near port at t when it sent a position in the half hour before t
HEADING_IN = "heading_in"
WAITING = "waiting_off_port"
LEAVING = "leaving"
STATUSES = (HEADING_IN, WAITING, LEAVING)
IN_PORT = "in_port"  # live positions only (#81): the last position is inside the harbour zone
LIVE_STATUSES = (*STATUSES, IN_PORT)
DISTANCE_SPEED = "distance_speed"
MODEL = "model"

# The columns score_eta writes per ship, in this order (eta_ships_by_run in cassandra/schema.cql).
SHIP_COLUMNS = [
    "mmsi",
    "name",
    "ship_type",
    "large",
    "destination",
    "position_ts",
    "lat",
    "lon",
    "sog",
    "cog",
    "distance_nm",
    "closing_speed_kn",
    "status",
    "eta",
    "typical_error_min",
    "minutes_to_arrival",
    "method",
    "crew_eta",
]


# The columns score_eta writes per ship seen in the port box (live_positions_by_run, #81).
LIVE_COLUMNS = [
    "mmsi",
    "name",
    "ship_type",
    "lat",
    "lon",
    "sog",
    "cog",
    "position_ts",
    "status",
]


def ships_near_port(
    positions: DataFrame, t: datetime, port: Port, in_view_min: int = IN_VIEW_MIN
) -> DataFrame:
    """Each ship whose last position up to t is in the last `in_view_min` minutes and outside
    the harbour zone (a ship whose last position is inside has arrived, or is still in port).

    positions: the minute-thinned Class A rows (esbjerg_r1.class_a_thinned) of the live feed, in
    the standardized layout. As in eta_dataset.snapshots: type, length and destination are what
    the ship had reported by then (known_at, over all its rows), sog_mean_30min averages the
    ship's rows outside the harbour in the 30 minutes up to the position, and harbour craft are
    left out. Columns: mmsi, name, snapshot_ts, lat, lon, sog, cog, nav, draught, type, length,
    destination, sog_mean_30min, distance_to_port_nm, closing_speed_kn, closing_minutes, large.
    """
    upto = positions.where(F.col("ts") <= F.lit(t))
    known = eta.known_at(upto)
    outside = ~r1.in_box(F.col("lat"), F.col("lon"), r1.PORT_ZONE)
    p = upto.select("mmsi", "ts", "lat", "lon", "sog", "cog", "nav", "draught", "name")
    latest = Window.partitionBy("mmsi").orderBy(F.desc("ts"))
    since = F.lit(t - timedelta(minutes=in_view_min))
    last = (
        p.withColumn("_k", F.row_number().over(latest))
        .where((F.col("_k") == 1) & (F.col("ts") > since) & outside)
        .drop("_k")
    )
    track = Window.partitionBy("mmsi").orderBy(eta._seconds(F.col("ts")))
    sog_mean = (
        p.where(outside)
        .join(last.select("mmsi"), "mmsi", "left_semi")
        .withColumn("sog_mean_30min", F.avg("sog").over(track.rangeBetween(-1800, 0)))
        .select("mmsi", "ts", "sog_mean_30min")
    )
    last = (
        last.join(sog_mean, ["mmsi", "ts"], "left")
        .join(known, ["mmsi", "ts"], "left")
        .withColumn("type", F.coalesce(F.col("type"), F.lit("Undefined")))
        .where(~F.col("type").isin(*eta.HARBOUR_CRAFT_TYPES))
    )
    distance = eta.distance_nm(F.col("lat"), F.col("lon"), port)
    bearing = eta.bearing_to_port_deg(F.col("lat"), F.col("lon"), port)
    return (
        last.withColumnRenamed("ts", "snapshot_ts")
        .withColumn("distance_to_port_nm", distance)
        .withColumn("closing_speed_kn", eta.closing_speed_kn(F.col("sog"), F.col("cog"), bearing))
        .withColumn(
            "closing_minutes",
            eta.closing_minutes(F.col("distance_to_port_nm"), F.col("closing_speed_kn")),
        )
        .withColumn("large", r1.large_ship(F.col("type"), F.col("length")))
    )


def with_departures(ships: DataFrame, visits: DataFrame) -> DataFrame:
    """minutes_since_departure: from the ship's last departure at or before its position.

    In training it is the departure of the visit before the arrival (eta_dataset
    .arrivals_from_visits), when that is at or before the snapshot. Null when no departure is
    seen in the visits read (a lookback of a few days live).
    """
    departures = visits.where(F.col("departure").isNotNull()).select(
        F.col("mmsi").cast("string").alias("_mmsi"), F.col("departure")
    )
    last = (
        ships.select("mmsi", "snapshot_ts")
        .join(
            departures,
            (F.col("mmsi") == F.col("_mmsi")) & (F.col("departure") <= F.col("snapshot_ts")),
        )
        .groupBy("mmsi")
        .agg(F.max("departure").alias("_departure"))
    )
    return (
        ships.join(last, "mmsi", "left")
        .withColumn(
            "minutes_since_departure",
            eta._minutes_between(F.col("_departure"), F.col("snapshot_ts")),
        )
        .drop("_departure")
    )


def features(
    positions: DataFrame, visits: DataFrame, etas: DataFrame, port: Port, t: datetime
) -> DataFrame:
    """One row per ship near port at t, with every column the ETA model reads.

    etas: esbjerg_r1.eta_messages of the live rows. The broadcast ETA, the time features and the
    baselines come from eta_dataset (with_broadcast_eta, add_labels_and_baselines), which key
    each snapshot by block and arrival; live there is no arrival yet, so both are null here and
    the labels come out null.
    """
    ships = with_departures(ships_near_port(positions, t, port), visits)
    keyed = ships.withColumn("block", F.lit(0)).withColumn("arrival", F.lit(None).cast("timestamp"))
    out = eta.add_labels_and_baselines(eta.with_broadcast_eta(keyed, etas))
    return out.drop("block", "arrival", "minutes_to_arrival", "delay_minutes", "month")


def status(closing_speed_kn: float | None, min_closing_kn: float) -> str:
    """heading_in, leaving or waiting_off_port (see the module docstring)."""
    if closing_speed_kn is not None and closing_speed_kn >= min_closing_kn:
        return HEADING_IN
    if closing_speed_kn is not None and closing_speed_kn <= -min_closing_kn:
        return LEAVING
    return WAITING


def status_column(closing_speed_kn: Column, min_closing_kn: float) -> Column:
    """status() as a column: heading_in, leaving or waiting_off_port."""
    return (
        F.when(closing_speed_kn >= min_closing_kn, F.lit(HEADING_IN))
        .when(closing_speed_kn <= -min_closing_kn, F.lit(LEAVING))
        .otherwise(F.lit(WAITING))
    )


def live_positions(
    std: DataFrame, t: datetime, port: Port, min_closing_kn: float, in_view_min: int = IN_VIEW_MIN
) -> DataFrame:
    """#81: every ship's last live position up to t, when it is from the last `in_view_min`
    minutes and inside the port's bbox (config/ports.yaml): what the map draws.

    Unlike ships_near_port, nothing is left out: Class B, harbour craft and ships in the harbour
    are on the map too. std: the live rows in the standardized layout (live.read_standardized),
    which carry the name and type the ship had sent by then. status: in_port when the position is
    inside the harbour zone, else the hybrid's rule on the closing speed (status()). Columns:
    LIVE_COLUMNS; mmsi as text, as in std.
    """
    latest = Window.partitionBy("mmsi").orderBy(F.desc("ts"), F.desc("line_no"))
    since = F.lit(t - timedelta(minutes=in_view_min))
    box = (port.bbox.min_lat, port.bbox.min_lon, port.bbox.max_lat, port.bbox.max_lon)
    last = (
        std.where(F.col("mmsi").isNotNull() & (F.col("ts") <= F.lit(t)))
        .withColumn("_k", F.row_number().over(latest))
        .where((F.col("_k") == 1) & (F.col("ts") > since))
        .where(r1.in_box(F.col("lat"), F.col("lon"), box))
    )
    bearing = eta.bearing_to_port_deg(F.col("lat"), F.col("lon"), port)
    closing = eta.closing_speed_kn(F.col("sog"), F.col("cog"), bearing)
    inside = r1.in_box(F.col("lat"), F.col("lon"), r1.PORT_ZONE)
    return last.select(
        "mmsi",
        "name",
        F.col("shiptype").alias("ship_type"),
        "lat",
        "lon",
        "sog",
        "cog",
        F.col("ts").alias("position_ts"),
        F.when(inside, F.lit(IN_PORT))
        .otherwise(status_column(closing, min_closing_kn))
        .alias("status"),
    )


def typical_errors(selection: dict, edges: Sequence[float]) -> list[float]:
    """The hybrid's median validation error per lead band, in band order (selection.json).

    `edges` are the band starts in minutes (config/eta_eval.yaml bands_min); validation_bands
    has one row per band in the same order, then an "all" row, which is left out.
    """
    bands = [b for b in selection["validation_bands"] if b["band"] != "all"]
    if len(bands) != len(edges):
        raise ValueError(f"{len(bands)} validation bands for {len(edges)} band edges")
    return [float(b["hybrid"]["median"]) for b in bands]


def typical_error(minutes: float, edges: Sequence[float], errors: Sequence[float]) -> float:
    """The typical error of the band the predicted minutes fall in (below 0: the first band)."""
    i = max(bisect.bisect_right(list(edges), minutes) - 1, 0)
    return errors[i]
