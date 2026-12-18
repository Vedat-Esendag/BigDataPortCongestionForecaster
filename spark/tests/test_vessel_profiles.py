"""The vessel group rule, the profile fold and the vessel_profiles job (M2)."""

from __future__ import annotations

import re
from datetime import date, datetime, timezone
from pathlib import Path

import pytest
from pyspark.sql import Row
from pyspark.sql import functions as F

from common import vessel_groups as G
from common import vessel_profiles as P
from jobs import build_vessel_profiles as job

SCHEMA_CQL = Path(__file__).resolve().parents[2] / "cassandra" / "schema.cql"
ALL_TYPES = [
    "Cargo", "Tanker", "Passenger", "HSC", "SAR", "Tug", "Pilot", "Towing", "Towing long/wide",
    "Port tender", "Dredging", "Fishing", "Other", "Undefined", "Diving", "Military", "Sailing",
    "Pleasure", "Reserved", "Anti-pollution", "Not party to conflict", "Law enforcement", None,
]  # fmt: skip


@pytest.mark.parametrize(
    ("ship_type", "length", "group"),
    [
        ("Cargo", 196.0, "merchant"),
        ("Tanker", 50.0, "merchant"),
        ("Passenger", 120.0, "merchant"),
        ("Cargo", 39.0, "offshore_service"),  # ARCTIC OCEAN: typed Cargo, 39 m
        ("Cargo", 25.0, "offshore_service"),  # WIND TRANSPORTER
        ("Cargo", None, "offshore_service"),  # unknown length is never merchant
        ("Passenger", 30.0, "passenger"),
        ("Passenger", None, "passenger"),
        ("HSC", 30.0, "wind_crew"),
        ("SAR", 90.0, "rescue_standby"),
        ("Port tender", 20.0, "tugs_pilots"),
        ("Towing long/wide", 40.0, "tugs_pilots"),
        ("Dredging", 100.0, "dredging"),
        ("Fishing", 60.0, "fishing"),
        ("Other", 120.0, "offshore_service"),
        (None, None, "offshore_service"),
    ],
)
def test_the_group_rule(ship_type, length, group):
    assert G.group_of(ship_type, length) == group


def test_every_group_is_listed_once():
    assert sorted(G.GROUPS) == sorted(set(G.BY_TYPE.values()) | {G.MERCHANT, G.OTHER})


def test_the_spark_column_is_the_same_rule(spark):
    cases = [(t, length) for t in ALL_TYPES for length in (None, 10.0, 49.9, 50.0, 300.0)]
    df = spark.createDataFrame(cases, "ship_type string, length double")
    got = df.select(
        "ship_type", "length", G.group_column(F.col("ship_type"), F.col("length")).alias("g")
    ).collect()
    assert len(got) == len(cases)
    for r in got:
        assert r.g == G.group_of(r.ship_type, r.length), (r.ship_type, r.length)


def test_flags_come_from_the_mid():
    mids = P.load_mid_table()
    assert len(mids) == 292
    assert P.flag_of(219596000, mids) == ("Denmark", "219")
    assert P.flag_of("245204000", mids) == ("Netherlands", "245")  # "(Kingdom of the)" dropped
    assert P.flag_of(111219500, mids) == ("unknown", None)  # SAR aircraft, not a ship MMSI
    assert P.flag_of(12345, mids) == ("unknown", None)
    assert P.flag_of(299000000, mids)[0] == "unknown"  # a MID ITU has not allocated


def _row(mmsi, ts, **static):
    base = dict.fromkeys(P.STATIC_COLUMNS)
    return Row(mmsi=str(mmsi), ts=datetime.fromisoformat(ts), **(base | static))


SCHEMA = (
    "mmsi string, ts timestamp, imo string, name string, shiptype string, width double, "
    "length double, draught double, dest string"
)


def _df(spark, rows):
    return spark.createDataFrame(
        [tuple(r[c] for c in ("mmsi", "ts", *P.STATIC_COLUMNS)) for r in rows], SCHEMA
    )


def _profiles(spark, dma, live=None):
    mids = P.load_mid_table()
    out = P.build(_df(spark, dma), _df(spark, live) if live is not None else None, mids)
    return {r.mmsi: r.asDict() for r in out.collect()}


def test_the_fold_picks_the_value_sent_most_and_the_newest_on_a_tie(spark):
    m = 219596000
    rows = [
        _row(m, "2026-08-02 10:00:00", name="ARK DANIA", imo="9609964", shiptype="Cargo",
             length=196.0, width=33.0, draught=5.6, dest="dk ebj <> gb imm"),
        _row(m, "2026-08-02 11:00:00", name="ARK DANIA", imo="0", shiptype="Undefined",
             length=0.0, width=33.0, draught=7.3, dest="DK EBJ <> GB IMM "),
        _row(m, "2026-08-03 11:00:00", name="ARK DANA", imo="9609964", shiptype="Cargo",
             length=196.0, width=32.0, draught=0.0, dest="EBJ IMM EBJ"),
        _row(m, "2026-08-04 11:00:00", name="", imo=None, shiptype="Cargo",
             length=None, width=32.0, draught=6.0, dest="ESBJERG"),
        _row(m, "2026-08-05 11:00:00", dest="ESBJERG"),
        _row(m, "2026-08-06 11:00:00", dest="GB IMM"),
    ]  # fmt: skip
    p = _profiles(spark, rows)[m]
    assert p["name"] == "ARK DANIA"  # 2 rows against 1; "" does not count
    assert p["imo"] == "9609964"  # 0 does not count
    assert p["ship_type"] == "Cargo"  # "Undefined" does not count
    assert p["length"] == 196.0  # 0 is not a length
    assert p["width"] == 32.0  # 2 against 2: the newest
    assert (p["draught_min"], p["draught_max"]) == (5.6, 7.3)
    assert p["destinations"] == ["ESBJERG", "DK EBJ <> GB IMM", "GB IMM"]  # 2, 2 (older), 1
    assert p["first_seen"] == datetime(2026, 8, 2, 10, 0)
    assert p["last_seen"] == datetime(2026, 8, 6, 11, 0)
    assert (p["flag"], p["flag_mid"]) == ("Denmark", "219")
    assert (p["vessel_group"], p["merchant"], p["sources"]) == ("merchant", True, "dma")


def test_dma_wins_and_live_fills_gaps_and_adds_new_vessels(spark):
    dma = [_row(219019936, "2026-11-30 07:28:00", name="WIND TRANSPORTER", shiptype="Cargo",
                length=25.0)]  # fmt: skip
    live = [
        _row(219019936, "2026-12-12 08:00:00", name="WIND TRANSPORTR", shiptype="Cargo",
             length=26.0, imo="1234567"),
        _row(219027992, "2026-12-15 22:00:00", name="ARCTIC OCEAN", shiptype="Cargo",
             length=39.0),
    ]  # fmt: skip
    got = _profiles(spark, dma, live)
    w = got[219019936]
    assert (w["name"], w["length"], w["imo"]) == ("WIND TRANSPORTER", 25.0, "1234567")
    assert w["last_seen"] == datetime(2026, 12, 12, 8, 0)
    assert w["sources"] == "dma,live"
    assert w["vessel_group"] == "offshore_service" and w["merchant"] is False
    a = got[219027992]
    assert (a["sources"], a["vessel_group"]) == ("live", "offshore_service")


def test_a_vessel_that_only_sent_undefined_has_no_type(spark):
    got = _profiles(spark, [_row(257024000, "2026-09-01 00:00:00", shiptype="Undefined")])
    assert got[257024000]["ship_type"] is None
    assert got[257024000]["vessel_group"] == "offshore_service"


@pytest.mark.parametrize(
    ("last_dma", "today", "limit", "days"),
    [
        ("2026-12-07", date(2026, 12, 10), 14, ["2026-12-08", "2026-12-09", "2026-12-10"]),
        ("2026-11-01", date(2026, 12, 10), 2, ["2026-12-09", "2026-12-10"]),
        (None, date(2026, 12, 10), 14, ["2026-12-10"]),
        ("2026-12-10", date(2026, 12, 10), 14, []),
    ],
)
def test_live_days_follow_the_last_dma_day(last_dma, today, limit, days):
    assert job.live_days(last_dma, today, limit) == days


def test_live_static_messages_take_the_standardized_names(spark):
    static = spark.createDataFrame(
        [(219027992, datetime(2026, 12, 15, 22, 0), 9876543, "ARCTIC OCEAN", 70, 8.0, 39.0, 3.1,
          "ESBJERG")],
        "mmsi long, event_time timestamp, imo long, name string, ship_type int, beam_m double, "
        "length_m double, draught_m double, destination string",
    )  # fmt: skip
    r = job.live_static_rows(static).collect()[0]
    assert (r.mmsi, r.imo, r.shiptype, r.width, r.length, r.dest) == (
        "219027992", "9876543", "Cargo", 8.0, 39.0, "ESBJERG",
    )  # fmt: skip


def test_the_table_holds_exactly_what_the_job_writes():
    cql = SCHEMA_CQL.read_text()
    body = re.search(r"CREATE TABLE IF NOT EXISTS vessel_profiles \((.*?)PRIMARY KEY", cql, re.S)
    assert body
    columns = re.findall(r"^\s+(\w+)\s+\w+", body.group(1), re.M)
    assert columns == ["port", *P.COLUMNS, "updated_at"]
    assert "PRIMARY KEY ((port), mmsi)" in cql
    assert job.insert_cql().startswith("INSERT INTO vessel_profiles (port, mmsi, name,")


class FakeSession:
    def __init__(self, stored=None):
        self.inserted = []
        self.stored = stored

    def prepare(self, cql):
        return cql

    def execute(self, cql, params=None):
        n = len(self.inserted) if self.stored is None else self.stored

        class One:
            def one(self):
                return [n]

        return One()


def _concurrent(session, statements, concurrency):
    session.inserted += [row for _, row in statements]
    return [(True, None) for _ in statements]


def _profile(mmsi):
    return dict.fromkeys(P.COLUMNS) | {"mmsi": mmsi, "destinations": []}


NOW = datetime(2026, 12, 17, 0, 40, tzinfo=timezone.utc)


def test_every_profile_is_upserted_with_the_port_and_time():
    s = FakeSession()
    assert job.write(s, "dkebj", [_profile(1), _profile(2)], NOW, _concurrent) == 2
    assert s.inserted[0][0] == "dkebj" and s.inserted[0][1] == 1 and s.inserted[0][-1] == NOW


def test_a_short_partition_fails_the_job():
    with pytest.raises(RuntimeError, match="Expected at least 2 rows"):
        job.write(FakeSession(stored=1), "dkebj", [_profile(1), _profile(2)], NOW, _concurrent)


def test_the_log_counts_groups_and_aircraft():
    rows = [
        _profile(219596000) | {"vessel_group": "merchant", "sources": "dma", "flag": "Denmark"},
        _profile(111219500) | {"vessel_group": "rescue_standby", "sources": "dma",
                                "flag": "unknown"},
    ]  # fmt: skip
    lines = job.summary(rows)
    assert lines[0] == "profiles 2, merchant 1"
    assert lines[-1] == "SAR aircraft MMSIs (111...) 1"
    assert P.fill_rates(rows)["flag"] == 50.0


# ---------------------------------------------------------------- vessels classified by hand

HAND = {
    220600000: "rescue_standby",  # ESVAGT BETA
    219449000: "rescue_standby",  # ESVAGT SERVER
    219370000: "offshore_service",  # WIND ENTERPRISE
    219032994: "offshore_service",  # WIND PEAK
    258687000: "offshore_service",  # ISLAND DILIGENCE
    210369000: "offshore_service",  # EDT JANE
    219000604: "passenger",  # M/F FENJA
    219029233: "passenger",  # GROTTE
    258032600: "passenger",  # HELGOEY
}


def test_the_override_list_is_the_nine_vessels_the_review_was_sure_about():
    assert G.OVERRIDES == HAND
    assert all(o.reason and o.name for o in G.OVERRIDE_LIST)
    assert 258129000 not in G.OVERRIDES  # HALTBAKK STAR: likely, not sure
    assert 219034956 not in G.OVERRIDES  # ODIN R: likely, not sure


def test_an_override_wins_over_the_rule_and_only_for_its_mmsi():
    assert G.group_of("Cargo", 77.0, 220600000) == "rescue_standby"
    assert G.group_of("Cargo", 77.0, "220600000") == "rescue_standby"  # standardized MMSI text
    assert G.group_of("Passenger", 50.0, 219000604) == "passenger"
    assert G.group_of("Cargo", 77.0) == "merchant"  # no MMSI: the rule
    assert G.group_of("Cargo", 70.0, 258129000) == "merchant"  # HALTBAKK STAR stays merchant
    assert G.group_of("Cargo", 77.0, "not a number") == "merchant"


def test_the_spark_column_applies_the_overrides_too(spark):
    cases = [(m, "Cargo", 100.0) for m in HAND] + [
        (258129000, "Cargo", 70.0),
        (None, "Cargo", 99.0),
    ]
    df = spark.createDataFrame(cases, "mmsi long, ship_type string, length double")
    got = df.select(
        "mmsi",
        "ship_type",
        "length",
        G.group_column(F.col("ship_type"), F.col("length"), F.col("mmsi")).alias("g"),
    ).collect()
    for r in got:
        assert r.g == G.group_of(r.ship_type, r.length, r.mmsi), r.mmsi


def test_the_profile_of_an_overridden_vessel_is_not_merchant(spark):
    rows = [
        _row(220600000, "2026-12-15 15:00:00", name="ESVAGT BETA", shiptype="Cargo", length=77.0),
        _row(219596000, "2026-12-15 15:00:00", name="ARK DANIA", shiptype="Cargo", length=196.0),
    ]
    got = _profiles(spark, rows)
    assert (got[220600000]["vessel_group"], got[220600000]["merchant"]) == ("rescue_standby", False)
    assert (got[219596000]["vessel_group"], got[219596000]["merchant"]) == ("merchant", True)


def _config(tmp_path, overrides):
    import yaml

    from common.dashboard_config import load_vessel_groups

    raw = yaml.safe_load(
        (Path(__file__).resolve().parents[2] / "config" / "dashboard.yaml").read_text()
    )
    raw["vessel_groups"]["overrides"] = overrides
    path = tmp_path / "dashboard.yaml"
    path.write_text(yaml.safe_dump(raw))
    return load_vessel_groups(path)


def test_a_bad_override_list_is_refused(tmp_path):
    entry = {"mmsi": 1, "name": "X", "group": "passenger", "reason": "r"}
    assert _config(tmp_path, [entry]).overrides[0].group == "passenger"
    assert _config(tmp_path, None).overrides == ()
    with pytest.raises(ValueError, match="unknown group"):
        _config(tmp_path, [entry | {"group": "ferries"}])
    with pytest.raises(ValueError, match="listed twice"):
        _config(tmp_path, [entry, entry])
