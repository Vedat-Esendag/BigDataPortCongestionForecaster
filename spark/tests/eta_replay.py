"""Replay two synthetic vessels into a disposable local Cassandra (see docs/eta/replay.md)."""

import json
import os
import sys
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from test_score_eta import META, POSITION_DDL, STATIC_DDL, T, _position, _static, fit_example_model

from jobs import score_eta


def replay(root: Path) -> int:
    os.environ.update(HDFS_URI="file:", LAKE_ROOT=str(root / "lake"))
    spark = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    model = root / "v=replay"
    fit_example_model(spark).save(str(model / "model"))
    (model / "metadata").write_text(json.dumps(META))
    seen = T - timedelta(minutes=5)
    positions = [
        _position(seen, 1),
        _position(seen, 2, where=(55.45, 7.90), sog=4.0, mmsi=219000002),
    ]
    static = [_static(T - timedelta(hours=1), mmsi=m) for m in (219000001, 219000002)]
    for dataset, schema, rows in [
        ("ais_position", POSITION_DDL, positions),
        ("ais_static", STATIC_DDL, static),
    ]:
        spark.createDataFrame(rows, schema).write.partitionBy("day").parquet(
            str(root / "lake" / "raw" / dataset)
        )
    sys.argv = [
        "score_eta",
        "--at",
        T.isoformat(),
        "--model",
        str(model),
        "--cassandra",
        "127.0.0.1",
        "--cassandra-port",
        "9042",
        "--keyspace",
        "eta_replay",
    ]
    return score_eta.main()


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        sys.exit(replay(Path(tmp)))
