"""Prepare point-in-time, labeled ETA samples from normalized Parquet inputs."""

from __future__ import annotations

import argparse
import logging

from pyspark.sql import SparkSession

from training.eta_sample_prep import (
    EtaSampleSources,
    make_synthetic_eta_sources,
    prepare_eta_samples,
)

log = logging.getLogger("prepare_eta_samples")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, help="New Parquet output directory")
    parser.add_argument(
        "--synthetic",
        action="store_true",
        help="Generate deterministic synthetic inputs instead of reading Parquet tables",
    )
    parser.add_argument("--synthetic-arrivals", type=int, default=40)
    parser.add_argument("--positions", help="Normalized AIS positions Parquet path")
    parser.add_argument("--static", help="Normalized AIS static/voyage Parquet path")
    parser.add_argument("--arrivals", help="Validated port-entry labels Parquet path")
    parser.add_argument("--weather", help="Flattened point-in-time forecast Parquet path")
    parser.add_argument("--horizons-hours", type=int, nargs="+", default=[24, 48])
    parser.add_argument("--max-position-age-minutes", type=int, default=30)
    parser.add_argument("--max-static-age-days", type=int, default=7)
    parser.add_argument("--weather-valid-tolerance-minutes", type=int, default=60)
    args = parser.parse_args()

    input_paths = (args.positions, args.static, args.arrivals, args.weather)
    if args.synthetic and any(input_paths):
        parser.error("--synthetic cannot be combined with source table paths")
    if not args.synthetic and not all(input_paths):
        parser.error("provide --positions, --static, --arrivals, and --weather, or use --synthetic")
    if not args.synthetic:
        assert args.positions is not None
        assert args.static is not None
        assert args.arrivals is not None
        assert args.weather is not None

    spark = SparkSession.builder.appName("prepare-eta-samples").getOrCreate()
    try:
        if args.synthetic:
            sources = make_synthetic_eta_sources(
                spark,
                arrival_count=args.synthetic_arrivals,
            )
        else:
            positions_path, static_path, arrivals_path, weather_path = input_paths
            sources = EtaSampleSources(
                positions=spark.read.parquet(positions_path),
                static=spark.read.parquet(static_path),
                arrivals=spark.read.parquet(arrivals_path),
                weather=spark.read.parquet(weather_path),
            )

        samples = prepare_eta_samples(
            sources.positions,
            sources.static,
            sources.arrivals,
            sources.weather,
            horizons_hours=tuple(args.horizons_hours),
            max_position_age_minutes=args.max_position_age_minutes,
            max_static_age_days=args.max_static_age_days,
            weather_valid_tolerance_minutes=args.weather_valid_tolerance_minutes,
        )
        samples.write.mode("errorifexists").parquet(args.output)
        row_count = spark.read.parquet(args.output).count()
        log.info(
            "wrote %d ETA sample rows across horizons %s to %s",
            row_count,
            args.horizons_hours,
            args.output,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
