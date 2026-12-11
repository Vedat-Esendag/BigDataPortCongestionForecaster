"""F6/F7 groundwork: the training table for the ETA model, built from the lake.

One row per **snapshot**: a moment before a real harbour arrival at which the model would have
been asked "when will this ship arrive?". The answer (the label) is known afterwards, because
the arrival itself is in the data.

    arrivals   every visit to the harbour (common.visits.find_visits, through arrivals_from_visits),
               so a ship that comes back counts again
    positions  the Class A rows of the same days (esbjerg_r1.class_a_thinned, one per ship-minute)
    etas       the crew-typed ETAs (esbjerg_r1.eta_messages)

For every arrival, the positions in the `max_lead_hours` before it are cut into buckets of
`every_minutes` (counted back from the arrival), and the last position in each bucket becomes a
snapshot. Each snapshot gets:

    label     minutes_to_arrival = arrival - snapshot_ts (always known)
    label     delay_minutes = arrival - eta_broadcast (null when the ship sent no ETA)
    broadcast eta_broadcast: the last ETA the ship sent in the 3 days up to the snapshot (never a
              later one, so nothing from the future leaks in)
    features  FEATURE_COLUMNS below: where the ship is, how fast it goes, what it is, and when
    baselines broadcast_minutes_to_arrival and distance_speed_minutes, the two simple answers the
              model has to beat (see baseline_errors)

    weather   common.weather.WEATHER_FEATURES (wind, gusts, waves) of the hour the snapshot falls
              in, when `build` gets a weather table; null otherwise, so the table keeps one schema

Everything here is plain DataFrame code, so the same functions run on the October files
(source=portarea) and on DMA days (source=dma). Queue features are not in yet (TODO(F6)); see
docs/eta-model.md.

LIMIT: the positions only cover the box each source was cut to. DMA days are cut to the port bbox
in config/ports.yaml (about 30 to 55 km across), so a ship is first seen 1 to 2 hours before it
enters, unless it waits at the anchorage. source=dma_history (clean_dma.py --box history, about
140 nm out) sees most ships 6 to 12 hours out; docs/eta-model.md compares the two.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from common import destination as dst
from common import esbjerg_r1 as r1
from common import visits as V
from common import weather as wx
from common.config import Port

EARTH_RADIUS_NM = 3440.065
ETA_LOOKBACK_S = 3 * 24 * 3600  # as eta_at_entry: an ETA older than 3 days is not used
MIN_SPEED_KN = 0.5  # the distance/speed baseline divides by at least this
DEFAULT_EVERY_MINUTES = 30
DEFAULT_MAX_LEAD_HOURS = 48
CLOSING_CAP_MIN = float(DEFAULT_MAX_LEAD_HOURS * 60)

# Numeric features the model reads, in this order. Nulls are allowed; the training job imputes.
NUMERIC_FEATURES: list[str] = [
    "distance_to_port_nm",
    "sog",
    "sog_mean_30min",
    "cog",
    "length",
    "draught",
    "broadcast_minutes_to_arrival",
    "hour_of_day",
    "day_of_week",
    # The distance/speed baseline itself, so the trees learn the correction to it instead of
    # rebuilding a division from distance and sog.
    "distance_speed_minutes",
    # Minutes since the ship last left the harbour (null on its first visit in the data). Crew
    # boats work shifts at the wind farms, so time at sea says a lot about when they come back.
    "minutes_since_departure",
    # How fast the ship gets closer to the port: sog times the cosine of the angle between its
    # course and the direction to the port. Negative when it sails away (a ship that just left).
    "closing_speed_kn",
    # distance / closing speed, like distance_speed_minutes but only for ships heading in
    # (capped at CLOSING_CAP_MIN, which is also what a ship not heading in gets)
    "closing_minutes",
]
# Text features, indexed by the training job (unknown values get their own index).
# destination: what the crew typed as destination, as common.destination classes it (esbjerg,
# offshore, elsewhere, none), the last one sent at or before the snapshot.
CATEGORICAL_FEATURES: list[str] = ["type", "nav", "destination"]
FEATURE_COLUMNS: list[str] = NUMERIC_FEATURES + CATEGORICAL_FEATURES

LABELS = ("minutes_to_arrival", "delay_minutes")

# Boats based in the harbour: they don't come in from sea, and nobody plans around their ETA.
HARBOUR_CRAFT_TYPES = ("Pilot", "Port tender", "Tug", "SAR")

# The table written to /lake/curated/eta_training, in this order.
OUTPUT_COLUMNS: list[str] = [
    "block",
    "mmsi",
    "name",
    "arrival",
    "snapshot_ts",
    "lead_bucket",
    "lat",
    "lon",
    *NUMERIC_FEATURES,
    *CATEGORICAL_FEATURES,
    *wx.WEATHER_FEATURES,
    "large",
    "eta_broadcast",
    "eta_sent_ts",
    *LABELS,
    "month",
]


def _seconds(ts: Column) -> Column:
    return F.unix_micros(ts).cast("double") / F.lit(1e6)


def _minutes_between(start: Column, end: Column) -> Column:
    return (_seconds(end) - _seconds(start)) / F.lit(60.0)


def distance_nm(lat: Column, lon: Column, port: Port) -> Column:
    """Great-circle distance from (lat, lon) to the port centre, in nautical miles."""
    lat1, lon1 = F.radians(lat), F.radians(lon)
    lat2, lon2 = F.radians(F.lit(port.center_lat)), F.radians(F.lit(port.center_lon))
    a = F.pow(F.sin((lat2 - lat1) / 2), 2) + F.cos(lat1) * F.cos(lat2) * F.pow(
        F.sin((lon2 - lon1) / 2), 2
    )
    return F.lit(2 * EARTH_RADIUS_NM) * F.asin(F.sqrt(a))


def bearing_to_port_deg(lat: Column, lon: Column, port: Port) -> Column:
    """Initial great-circle bearing from (lat, lon) to the port centre, 0-360, north = 0."""
    lat1, lat2 = F.radians(lat), F.radians(F.lit(port.center_lat))
    dlon = F.radians(F.lit(port.center_lon)) - F.radians(lon)
    y = F.sin(dlon) * F.cos(lat2)
    x = F.cos(lat1) * F.sin(lat2) - F.sin(lat1) * F.cos(lat2) * F.cos(dlon)
    return F.pmod(F.degrees(F.atan2(y, x)), F.lit(360.0))


def closing_speed_kn(sog: Column, cog: Column, bearing: Column) -> Column:
    """The part of sog that brings the ship closer to the port (null without sog or cog)."""
    return sog * F.cos(F.radians(cog - bearing))


def closing_minutes(distance: Column, closing: Column) -> Column:
    """distance / closing speed in minutes; CLOSING_CAP_MIN when not heading in (or unknown)."""
    cap = F.lit(CLOSING_CAP_MIN)
    minutes = distance / F.greatest(closing, F.lit(MIN_SPEED_KN)) * F.lit(60.0)
    return F.when(closing > 0, F.least(minutes, cap)).otherwise(cap)


def arrivals_from_visits(visits: DataFrame) -> DataFrame:
    """The arrivals the table is built for: one per visit (common.visits.find_visits).

    Not esbjerg_r1.detect: that counts one arrival per ship per block of consecutive days, so on a
    run of consecutive days every ship would count once (286 instead of about 2,000 on August to
    November 2026). Left out:
      - visits whose arrival was not seen (the ship was already inside when the data starts)
      - stays under visits.MIN_STAY_MIN: a ship cutting through the edge of the zone
      - HARBOUR_CRAFT_TYPES
    Returns block, mmsi (string, as the positions), name, type, length, large, arrival and
    previous_departure: when the ship last left, taken from all its visits (null if unknown).
    """
    inside_at_start = F.coalesce(
        F.col("quality_reason").contains(V.REASON_INSIDE_AT_START), F.lit(False)
    )
    short_stay = F.coalesce(F.col("stay_min") < V.MIN_STAY_MIN, F.lit(False))
    by_ship = Window.partitionBy("mmsi").orderBy("arrival")
    visits = visits.withColumn("previous_departure", F.lag("departure").over(by_ship))
    return visits.where(
        ~inside_at_start & ~short_stay & ~F.col("ship_type").isin(*HARBOUR_CRAFT_TYPES)
    ).select(
        "block",
        F.col("mmsi").cast("string").alias("mmsi"),
        "name",
        F.col("ship_type").alias("type"),
        "length",
        "large",
        "arrival",
        "previous_departure",
    )


def snapshots(
    positions: DataFrame,
    arrivals: DataFrame,
    port: Port,
    *,
    every_minutes: int = DEFAULT_EVERY_MINUTES,
    max_lead_hours: int = DEFAULT_MAX_LEAD_HOURS,
) -> DataFrame:
    """The last position in each `every_minutes` bucket before each arrival.

    positions: mmsi, ts, lat, lon, sog, cog, nav, draught, shiptype, length (the standardized
               columns). type, length and large are what the ship had reported by the snapshot
               (known_at). Without shiptype and length the arrival's type and length are used.
    arrivals:  block, mmsi, name, arrival (arrivals_from_visits), optionally type and length,
               and optionally previous_departure for minutes_since_departure.
    Only positions strictly before the arrival and at most `max_lead_hours` before it are used,
    none from before the ship's previous arrival, and none inside the harbour zone (the ship is
    still in port from an earlier visit there, not approaching).
    Bucket 0 is the last `every_minutes` before the arrival, bucket 1 the ones before that, and
    so on.
    """
    previous = F.lag("arrival").over(Window.partitionBy("mmsi").orderBy("arrival"))
    if "previous_departure" not in arrivals.columns:
        arrivals = arrivals.withColumn("previous_departure", F.lit(None).cast("timestamp"))
    known = "shiptype" in positions.columns and "length" in positions.columns
    a_cols = ["block", "mmsi", "name", "arrival", "previous_departure"]
    a = arrivals.select(*a_cols, *([] if known else ["type", "length"])).withColumn(
        "_previous_arrival", previous
    )
    p = positions.select("mmsi", "ts", "lat", "lon", "sog", "cog", "nav", "draught")
    if known:
        p = p.join(known_at(positions), ["mmsi", "ts"], "left")
    else:
        p = p.join(destination_at(positions), ["mmsi", "ts"], "left")
    lead_s = _seconds(F.col("arrival")) - _seconds(F.col("ts"))
    after_previous = F.col("_previous_arrival").isNull() | (
        F.col("ts") > F.col("_previous_arrival")
    )
    # A ship inside the harbour zone is not approaching (it is still there from an earlier visit).
    outside = ~r1.in_box(F.col("lat"), F.col("lon"), r1.PORT_ZONE)
    j = (
        p.join(a, "mmsi")
        .where(
            (F.col("ts") < F.col("arrival"))
            & (lead_s <= max_lead_hours * 3600)
            & after_previous
            & outside
        )
        .drop("_previous_arrival")
        .withColumn("lead_bucket", F.floor(lead_s / (every_minutes * 60)).cast("int"))
        .withColumn(
            "minutes_since_departure",
            F.when(
                F.col("previous_departure") <= F.col("ts"),
                _minutes_between(F.col("previous_departure"), F.col("ts")),
            ),
        )
        .drop("previous_departure")
    )
    track = Window.partitionBy("block", "mmsi", "arrival").orderBy(_seconds(F.col("ts")))
    j = j.withColumn("sog_mean_30min", F.avg("sog").over(track.rangeBetween(-1800, 0)))
    latest = Window.partitionBy("block", "mmsi", "arrival", "lead_bucket").orderBy(F.desc("ts"))
    return (
        j.withColumn("_k", F.row_number().over(latest))
        .where("_k = 1")
        .drop("_k")
        .withColumnRenamed("ts", "snapshot_ts")
        .withColumn("distance_to_port_nm", distance_nm(F.col("lat"), F.col("lon"), port))
        .withColumn(
            "closing_speed_kn",
            closing_speed_kn(
                F.col("sog"), F.col("cog"), bearing_to_port_deg(F.col("lat"), F.col("lon"), port)
            ),
        )
        .withColumn(
            "closing_minutes",
            closing_minutes(F.col("distance_to_port_nm"), F.col("closing_speed_kn")),
        )
        .withColumn("large", r1.large_ship(F.col("type"), F.col("length")))
    )


def _so_far() -> Window:
    return (
        Window.partitionBy("mmsi")
        .orderBy("ts")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )


def _destination(positions: DataFrame) -> Column:
    """destination (common.destination class) of the last text sent at or before ts."""
    if "dest" not in positions.columns:
        return F.lit("none").alias("destination")
    last = F.last(dst.sent(F.col("dest")), ignorenulls=True).over(_so_far())
    return dst.destination_class(last).alias("destination")


def known_at(positions: DataFrame) -> DataFrame:
    """mmsi, ts, type, length and destination as the ship had reported them at or before ts.

    The last type other than null or "Undefined" ("Undefined" if none yet), the last non-null
    length and the last destination text that said something (_destination), so a snapshot
    never uses what the ship reports later on. The visits take the most common type over all
    their days instead, which can come from after the snapshot.
    """
    so_far = _so_far()
    told = F.when(F.col("shiptype") != "Undefined", F.col("shiptype"))
    return positions.select(
        "mmsi",
        "ts",
        F.coalesce(F.last(told, ignorenulls=True).over(so_far), F.lit("Undefined")).alias("type"),
        F.last("length", ignorenulls=True).over(so_far).alias("length"),
        _destination(positions),
    ).dropDuplicates(["mmsi", "ts"])


def destination_at(positions: DataFrame) -> DataFrame:
    """mmsi, ts and destination only (known_at, for positions without type and length)."""
    return positions.select("mmsi", "ts", _destination(positions)).dropDuplicates(["mmsi", "ts"])


def with_broadcast_eta(snaps: DataFrame, etas: DataFrame) -> DataFrame:
    """Add the last ETA the ship had sent at the snapshot (eta_broadcast, eta_sent_ts).

    etas: mmsi, eta_ts (when it was sent), eta_dt (the ETA itself), day, line_no, as
    esbjerg_r1.eta_messages returns. Only ETAs sent at or before the snapshot and at most 3 days
    before it count. Equal send times: the last in file order wins, as in eta_at_entry.
    """
    s = snaps.alias("s")
    m = etas.alias("m")
    cond = (
        (F.col("s.mmsi") == F.col("m.mmsi"))
        & (F.col("m.eta_ts") <= F.col("s.snapshot_ts"))
        & (
            F.col("m.eta_ts")
            >= F.col("s.snapshot_ts") - F.expr(f"INTERVAL {ETA_LOOKBACK_S} SECONDS")
        )
    )
    w = Window.partitionBy("s.block", "s.mmsi", "s.arrival", "s.snapshot_ts").orderBy(
        F.col("m.eta_ts").desc_nulls_last(),
        F.col("m.day").desc_nulls_last(),
        F.col("m.line_no").desc_nulls_last(),
    )
    return (
        s.join(m, cond, "left")
        .withColumn("_k", F.row_number().over(w))
        .where("_k = 1")
        .select(
            "s.*",
            F.col("m.eta_dt").alias("eta_broadcast"),
            F.col("m.eta_ts").alias("eta_sent_ts"),
        )
    )


def add_labels_and_baselines(df: DataFrame) -> DataFrame:
    """Labels, time features and the two baseline answers (all in minutes)."""
    speed = F.greatest(F.coalesce(F.col("sog"), F.lit(0.0)), F.lit(MIN_SPEED_KN))
    return (
        df.withColumn(
            "minutes_to_arrival", _minutes_between(F.col("snapshot_ts"), F.col("arrival"))
        )
        .withColumn("delay_minutes", _minutes_between(F.col("eta_broadcast"), F.col("arrival")))
        .withColumn(
            "broadcast_minutes_to_arrival",
            _minutes_between(F.col("snapshot_ts"), F.col("eta_broadcast")),
        )
        .withColumn("distance_speed_minutes", F.col("distance_to_port_nm") / speed * F.lit(60.0))
        .withColumn("hour_of_day", F.hour("snapshot_ts").cast("double"))
        .withColumn("day_of_week", F.dayofweek("snapshot_ts").cast("double"))
        .withColumn("month", F.date_format("arrival", "yyyy-MM"))
    )


def build(
    positions: DataFrame,
    arrivals: DataFrame,
    etas: DataFrame,
    port: Port,
    *,
    every_minutes: int = DEFAULT_EVERY_MINUTES,
    max_lead_hours: int = DEFAULT_MAX_LEAD_HOURS,
    weather: DataFrame | None = None,
) -> DataFrame:
    """The whole training table: snapshots, broadcast ETA, labels, baselines and weather.

    `weather` is common.weather.read_open_meteo's hourly table; without it the weather columns
    are null.
    """
    snaps = snapshots(
        positions, arrivals, port, every_minutes=every_minutes, max_lead_hours=max_lead_hours
    )
    table = add_labels_and_baselines(with_broadcast_eta(snaps, etas))
    table = wx.with_weather(table, weather) if weather is not None else wx.without_weather(table)
    return table.select(*OUTPUT_COLUMNS)


def time_split(
    df: DataFrame, validation_fraction: float = 0.2, column: str = "arrival"
) -> tuple[DataFrame, DataFrame, object]:
    """Split by time: the latest `validation_fraction` of arrivals is the validation set.

    All snapshots of one arrival land on the same side, and validation lies after training, as
    the future does. A random split would let the model see later snapshots of the same voyage.
    Returns (train, validation, cutoff), cutoff being the first validation `column` value.
    """
    if not 0 < validation_fraction < 1:
        raise ValueError("validation_fraction must be between 0 and 1")
    arrivals = df.select(column).distinct()
    ranked = arrivals.withColumn("_r", F.percent_rank().over(Window.orderBy(column)))
    cutoff = ranked.where(F.col("_r") >= 1 - validation_fraction).agg(F.min(column)).first()[0]
    if cutoff is None:
        raise ValueError("not enough arrivals to split")
    return df.where(F.col(column) < cutoff), df.where(F.col(column) >= cutoff), cutoff


def baseline_errors(
    df: DataFrame,
    predictions: Sequence[str] = ("broadcast_minutes_to_arrival", "distance_speed_minutes"),
    label: str = "minutes_to_arrival",
) -> DataFrame:
    """Mean and median absolute error of each prediction column, per lead bucket and overall.

    Rows where a prediction is null (no ETA sent, or no speed) are left out of that prediction's
    numbers, and `n` says how many rows each number rests on. A model's prediction column can be
    passed the same way, so every answer is judged on the same rows and in the same table.
    """
    parts = []
    for name in predictions:
        err = F.abs(F.col(name) - F.col(label))
        scored = df.where(F.col(name).isNotNull() & F.col(label).isNotNull()).withColumn("_e", err)
        per_bucket = scored.groupBy("lead_bucket").agg(
            F.count("*").alias("n"),
            F.avg("_e").alias("mae_min"),
            F.percentile("_e", F.lit(0.5)).alias("median_ae_min"),
        )
        overall = scored.agg(
            F.count("*").alias("n"),
            F.avg("_e").alias("mae_min"),
            F.percentile("_e", F.lit(0.5)).alias("median_ae_min"),
        ).withColumn("lead_bucket", F.lit(None).cast("int"))
        parts.append(per_bucket.unionByName(overall).withColumn("prediction", F.lit(name)))
    out = parts[0]
    for part in parts[1:]:
        out = out.unionByName(part)
    return out.select("prediction", "lead_bucket", "n", "mae_min", "median_ae_min").orderBy(
        "prediction", F.col("lead_bucket").asc_nulls_last()
    )
