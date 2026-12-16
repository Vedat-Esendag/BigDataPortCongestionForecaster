"""Weather and lateness (M3): how arrivals compare with the crew's ETA when wind or waves are high.

    in   an ETA training table with weather (jobs/build_eta_dataset.py --weather-dir), by
         default /lake/curated/eta_training_history_wx
    out  one JSON document (--output, a text folder with a single part file, and stdout):
         per vessel group (all, merchant) and per wind and wave bucket the number of arrivals
         and ships and the mean, median and 90th percentile of arrival minus crew ETA

One row per arrival, not per snapshot (common.weather.delay_per_arrival): the snapshot nearest
harbour entry that has a crew ETA, the same moment the dashboard's crew ETA figures use. The
weather is the hour of that snapshot at ONE lookup point, the port's `weather.open_meteo` in
config/ports.yaml, not the weather where the ship is. Positive minutes: the ship reached the
harbour zone after the time the crew sent.

This replaces the stub batch/analytics_weather_delay.py that PR #132 removed. The stub was to
publish to Kafka and Cassandra; this writes a file, so no table, topic or API changes. Nothing
reads the document yet: the dashboard can take it once its stats job is merged
(docs/eta/weather.md).

Example:  spark-submit --py-files dist/common.zip jobs/weather_delay.py --dry-run
Exit codes: 0 written (or printed, with --dry-run), 1 no arrival with a crew ETA and weather.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from common import weather as wx
from common.config import Port, get_port, lake_path, load_ports
from common.eta_eval import load_eta_eval

NAME = "weather_delay"
DEFAULT_TABLE = "eta_training_history_wx"
TS_FMT = "yyyy-MM-dd'T'HH:mm:ss"

# The dashboard's merchant rule (M2): Cargo, Tanker or Passenger, and 50 m long or more; a vessel
# of unknown length is not merchant. TODO: use common.vessel_groups once the M2 branch is merged.
MERCHANT_TYPES = ("Cargo", "Tanker", "Passenger")
MERCHANT_MIN_LENGTH_M = 50.0


def merchant(ship_type: Column, length: Column) -> Column:
    """True for a merchant vessel by the dashboard's rule (never null)."""
    rule = ship_type.isin(*MERCHANT_TYPES) & (length >= F.lit(MERCHANT_MIN_LENGTH_M))
    return F.coalesce(rule, F.lit(False))


GROUPS = ("all", "merchant")
VARIABLES = {
    "wind": ("wind_speed_kn", wx.WIND_EDGES, "kn"),
    "waves": ("wave_height_m", wx.WAVE_EDGES, "m"),
}


def group_figures(arrivals: DataFrame) -> dict:
    """Arrivals, ships, the overall figures and the wind and wave buckets of one vessel group."""
    total = arrivals.agg(
        F.count("*").alias("n"),
        F.count_distinct("mmsi").alias("ships"),
        F.avg("delay_minutes").alias("mean"),
        F.percentile("delay_minutes", F.lit(0.5)).alias("median"),
        F.percentile("delay_minutes", F.lit(0.9)).alias("p90"),
    ).first()
    out = {
        "arrivals": total["n"],
        "ships": total["ships"],
        "mean_delay_min": round(total["mean"], 1) if total["n"] else None,
        "median_delay_min": round(total["median"], 1) if total["n"] else None,
        "p90_delay_min": round(total["p90"], 1) if total["n"] else None,
    }
    for name, (column, edges, unit) in VARIABLES.items():
        out[name] = wx.delay_by_bucket(arrivals, column, edges, unit)
    return out


def document(
    table: DataFrame,
    port: Port,
    *,
    source: str,
    lead_min: float,
    within_min: float,
    eta_window_min: float,
    now: datetime,
) -> dict:
    """The whole JSON document (see the module docstring)."""
    arrivals = wx.delay_per_arrival(
        table, lead_min=lead_min, within_min=within_min, eta_window_min=eta_window_min
    ).cache()
    span = table.agg(
        F.count_distinct("mmsi", "arrival").alias("arrivals"),
        F.date_format(F.min("arrival"), TS_FMT).alias("first"),
        F.date_format(F.max("arrival"), TS_FMT).alias("last"),
    ).first()
    is_merchant = merchant(F.col("type"), F.col("length"))
    groups = {
        "all": group_figures(arrivals),
        "merchant": group_figures(arrivals.where(is_merchant)),
    }
    arrivals.unpersist()
    return {
        "name": NAME,
        "port": port.id,
        "source": source,
        "generated_at": now.astimezone(timezone.utc).isoformat(timespec="seconds"),
        "meaning": "minutes from the crew ETA to reaching the harbour zone; positive: after it",
        "period": {"first_arrival": span["first"], "last_arrival": span["last"]},
        "arrivals_in_table": span["arrivals"],
        "weather": {
            "point": {"lat": port.open_meteo_lat, "lon": port.open_meteo_lon},
            "note": "one Open-Meteo lookup point at the port (hourly, weather that happened), "
            "not the weather where the ship was",
            "taken_at": "the hour of the snapshot the crew ETA is read from",
            "attribution": "Weather data by Open-Meteo.com, CC BY 4.0",
        },
        "rule": {
            "one_row_per": "arrival: the snapshot nearest the arrival in the lead window that "
            "has a crew ETA and weather",
            "lead_min": lead_min,
            "within_min": within_min,
            "crew_eta_window_min": eta_window_min,
            "merchant": f"{', '.join(MERCHANT_TYPES)} and {MERCHANT_MIN_LENGTH_M:g} m or longer",
            "small_n_below": wx.SMALL_N,
        },
        "variables": {
            name: {"column": column, "unit": unit, "lower_edges": list(edges)}
            for name, (column, edges, unit) in VARIABLES.items()
        },
        "groups": groups,
    }


def write(spark: SparkSession, doc: dict, output: str) -> None:
    """The document as one line of JSON in a text folder (one part file)."""
    spark.createDataFrame([(json.dumps(doc),)], "value string").coalesce(1).write.mode(
        "overwrite"
    ).text(output)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Lateness against the crew ETA by wind and waves")
    parser.add_argument("--input", default=lake_path("curated", DEFAULT_TABLE))
    parser.add_argument("--output", default=lake_path("curated", NAME))
    parser.add_argument("--port", default="dkebj")
    parser.add_argument(
        "--lead-min",
        type=float,
        default=0.0,
        help="read the crew ETA and the weather at least this many minutes before the arrival "
        "(0: at harbour entry)",
    )
    parser.add_argument("--within-min", type=float, default=60.0)
    parser.add_argument("--dry-run", action="store_true", help="print the document, write nothing")
    args = parser.parse_args(argv)

    spark = SparkSession.builder.appName("weather-delay").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    doc = document(
        spark.read.parquet(args.input),
        get_port(load_ports(), args.port),
        source=args.input,
        lead_min=args.lead_min,
        within_min=args.within_min,
        eta_window_min=load_eta_eval().crew_max_ahead_min,
        now=datetime.now(timezone.utc),
    )
    print(json.dumps(doc, indent=2))
    if doc["groups"]["all"]["arrivals"] == 0:
        print("[weather-delay] no arrival with a crew ETA and weather", file=sys.stderr)
        spark.stop()
        return 1
    if not args.dry_run:
        write(spark, doc, args.output)
        print(f"[weather-delay] wrote {args.output}", file=sys.stderr)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
