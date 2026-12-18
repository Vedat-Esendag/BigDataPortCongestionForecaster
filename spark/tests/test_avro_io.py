"""Round trip through the Confluent wire format helpers, without Kafka."""

from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import functions as F

from common.avro_io import decode_confluent_avro, encode_confluent_avro, field_names, load_avsc

SCHEMA_ID = 42
EVENT = datetime(2026, 10, 1, 8, 0, 0, tzinfo=timezone.utc)


def _position_row(spark):
    return spark.createDataFrame(
        [
            (
                219000001,
                EVENT,
                EVENT,
                56.15,
                10.25,
                5.0,
                180.0,
                90,
                0.0,
                0,
                1,
                "aisstream",
            )
        ],
        "mmsi long, event_time timestamp, received_time timestamp, lat double, lon double, "
        "sog double, cog double, heading int, rot double, nav_status int, message_type int, "
        "source string",
    )


def test_value_starts_with_the_confluent_header(spark):
    avsc = load_avsc("ais.position")

    encoded = encode_confluent_avro(_position_row(spark), avsc, SCHEMA_ID, key_col="mmsi")
    row = encoded.collect()[0]

    assert row.key == "219000001"
    assert bytes(row.value[:5]) == b"\x00\x00\x00\x00\x2a"


def test_encode_then_decode_returns_the_same_record(spark):
    avsc = load_avsc("ais.position")
    encoded = encode_confluent_avro(_position_row(spark), avsc, SCHEMA_ID, key_col="mmsi")

    decoded = decode_confluent_avro(encoded.withColumn("timestamp", F.current_timestamp()), avsc)
    row = decoded.collect()[0]

    assert row.key == "219000001"
    assert [name for name in field_names(avsc) if name not in row.asDict()] == []
    assert row.mmsi == 219000001
    assert row.lat == 56.15
    assert row.source == "aisstream"
