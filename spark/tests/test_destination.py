"""The destination classes (common.destination)."""

from __future__ import annotations

import pytest

from common import destination as dst


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("ESBJERG", "esbjerg"),
        ("DK EBJ", "esbjerg"),
        ("DKEBJ OWF HR3", "esbjerg"),
        ("ESBJERG-HORNS REV 2-ESB", "esbjerg"),
        ("BE ZEE>DK EBJ", "esbjerg"),
        ("ESBERG", "esbjerg"),
        ("DTSB OWF", "offshore"),
        ("DANTYSK", "offshore"),
        ("HR3", "offshore"),
        ("NLRTM", "elsewhere"),
        ("FISHING GROUND", "elsewhere"),
        ("HVIDE SANDE", "elsewhere"),
        ("", "none"),
        ("  ", "none"),
        (None, "none"),
    ],
)
def test_destination_class(spark, text, expected):
    df = spark.createDataFrame([(text,)], "dest string")
    assert df.select(dst.destination_class(df.dest).alias("c")).first().c == expected
