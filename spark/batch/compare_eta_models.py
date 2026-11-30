"""Compare ETA models trained with and without forecast weather features."""

from __future__ import annotations

import argparse
import logging

from pyspark.sql import SparkSession

from training.eta_comparison import compare_eta_models

log = logging.getLogger("compare_eta_models")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--samples",
        required=True,
        help="Parquet dataset of labeled, time-aligned ETA samples",
    )
    parser.add_argument(
        "--output",
        required=True,
        help="New output directory for metrics and held-out predictions",
    )
    parser.add_argument("--test-fraction", type=float, default=0.2)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--max-iter", type=int, default=50)
    parser.add_argument("--max-depth", type=int, default=5)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("compare-eta-models").getOrCreate()
    try:
        samples = spark.read.parquet(args.samples)
        result = compare_eta_models(
            samples,
            test_fraction=args.test_fraction,
            seed=args.seed,
            max_iter=args.max_iter,
            max_depth=args.max_depth,
        )
        output = args.output.rstrip("/")
        result.metrics.write.mode("errorifexists").json(f"{output}/metrics")
        result.predictions.write.mode("errorifexists").parquet(f"{output}/predictions")
        log.info(
            "arrival-date cutoff %s; %d/%d rows eligible for paired comparison",
            result.cutoff_day,
            result.eligible_rows,
            result.input_rows,
        )
        result.metrics.show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
