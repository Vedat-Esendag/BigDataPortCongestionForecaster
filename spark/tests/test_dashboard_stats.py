"""The live ETA check and the dashboard_stats job (M2)."""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from common import eta_live_check as C
from common.dashboard_config import EtaRange, load_eta_range
from jobs import build_dashboard_stats as job

SCHEMA_CQL = Path(__file__).resolve().parents[2] / "cassandra" / "schema.cql"
RANGE = EtaRange(minutes=13.0, method="distance_speed", max_lead_min=120.0)
T0 = datetime(2026, 12, 15, 22, 30)


def at(minutes: float) -> datetime:
    return T0 + timedelta(minutes=minutes)


def run(minutes):
    return {"scored_at": at(minutes), "heading_in": 1}


def ship(mmsi, run_min, eta_min, lead, method="distance_speed", crew=None):
    return {
        "scored_at": at(run_min),
        "mmsi": mmsi,
        "name": f"V{mmsi}",
        "ship_type": "Cargo",
        "position_ts": at(run_min - 3),
        "distance_nm": 4.8,
        "sog": 7.9,
        "status": "heading_in",
        "eta": at(eta_min),
        "minutes_to_arrival": lead,
        "method": method,
        "crew_eta": crew,
    }


def live(mmsi, run_min, status, pos_min=None):
    return {
        "scored_at": at(run_min),
        "mmsi": mmsi,
        "status": status,
        "position_ts": at(run_min if pos_min is None else pos_min),
    }


def test_the_config_range_is_13_minutes_for_distance_speed_up_to_120():
    r = load_eta_range()
    assert (r.minutes, r.method, r.max_lead_min) == (13.0, "distance_speed", 120.0)
    assert r.applies("distance_speed", 120.0) and not r.applies("distance_speed", 120.1)
    assert not r.applies("model", 10.0) and not r.applies("distance_speed", None)


def test_the_arrival_is_the_first_in_port_position_in_a_later_run():
    # ARCTIC OCEAN, 15 Dec: predicted at 22:30 for 23:02:36, first in_port at 23:13:06
    runs = [run(m) for m in (0, 15, 30, 45, 60)]
    ships = [ship(1, 0, 32.6, 36.1, crew=at(-900))]
    lv = [
        live(1, 0, "heading_in"),
        live(1, 15, "heading_in"),
        live(1, 30, "heading_in"),
        live(1, 45, "in_port", pos_min=43.1),
        live(1, 60, "in_port", pos_min=46.2),
    ]
    (row,) = C.predictions(runs, ships, lv, RANGE)
    assert row["arrival"] == at(43.1) and row["arrival_run"] == at(45)
    assert row["error_min"] == pytest.approx(10.5)
    assert row["interrupted"] is False
    assert (row["range_min"], row["inside_range"], row["lead"]) == (13.0, True, "30_120")
    assert row["crew_eta_passed"] is True
    assert row["crew_error_min"] == pytest.approx(943.1)


def test_waiting_leaving_or_missing_before_the_arrival_is_an_interrupted_approach():
    runs = [run(m) for m in (0, 15, 30, 45)]
    ships = [ship(1, 0, 20, 25), ship(2, 0, 20, 25), ship(3, 0, 20, 25)]
    lv = [
        live(1, 0, "heading_in"), live(1, 15, "waiting_off_port"), live(1, 30, "in_port"),
        live(2, 0, "heading_in"), live(2, 30, "in_port"),  # missing from the 15 run
        live(3, 0, "heading_in"), live(3, 15, "heading_in"), live(3, 30, "in_port"),
    ]  # fmt: skip
    got = {r["mmsi"]: r["interrupted"] for r in C.predictions(runs, ships, lv, RANGE)}
    assert got == {1: True, 2: True, 3: False}


def test_no_arrival_yet_and_rows_without_a_range():
    runs = [run(0), run(15)]
    ships = [ship(1, 0, 20, 25), ship(2, 0, 200, 170), ship(3, 0, 20, 25, method="model")]
    lv = [live(2, 15, "in_port"), live(3, 15, "in_port")]
    rows = {r["mmsi"]: r for r in C.predictions(runs, ships, lv, RANGE)}
    assert rows[1]["arrival"] is None and rows[1]["inside_range"] is None
    assert rows[2]["lead"] == "over_120" and rows[2]["range_min"] is None
    assert rows[3]["range_min"] is None and rows[3]["inside_range"] is None
    s = C.summarize(list(rows.values()), RANGE)
    assert (s["predictions"], s["no_arrival_yet"]) == (3, 1)
    assert s["methods"] == {"distance_speed": 2, "model": 1}
    assert s["all"]["with_range"] == 0


def test_only_heading_in_rows_with_an_eta_are_predictions():
    waiting = ship(1, 0, 20, 25) | {"status": "waiting_off_port", "eta": None}
    assert C.predictions([run(0)], [waiting], [], RANGE) == []


def test_figures_coverage_and_histogram():
    rows = [
        {"scored_at": at(0), "mmsi": i, "lead": "under_30", "range_min": 13.0, "method": "x",
         "error_min": e, "inside_range": abs(e) <= 13, "interrupted": e > 100}
        for i, e in enumerate([-31.0, -4.0, 0.0, 4.9, 9.6, 12.7, 20.0, 263.8])
    ]  # fmt: skip
    s = C.summarize(rows, RANGE)
    assert s["all"]["n"] == 8 and s["interrupted"] == 1 and s["clean"]["n"] == 7
    assert s["all"]["median_error_min"] == pytest.approx((4.9 + 9.6) / 2)
    assert s["all"]["p70_abs_error_min"] == 20.0  # nearest rank: 6th of 8 sorted |e|
    assert s["all"]["inside_range"] == 5
    assert {c["minutes"]: c["inside"] for c in s["coverage"]}[5] == 3
    bins = s["histogram"]
    assert (bins[0]["lo"], bins[0]["hi"], bins[0]["rows"]) == (None, -30.0, [0])
    assert bins[-1]["lo"] == 45.0 and bins[-1]["hi"] is None and bins[-1]["interrupted"] == 1
    zero = next(b for b in bins if b["lo"] == 0.0)
    assert zero["rows"] == [2, 3] and zero["hi"] == 5.0
    assert sum(b["n"] for b in bins) == 8


def test_percentiles_are_nearest_rank():
    assert C.percentile([1, 2, 3, 4, 5, 6, 7, 8, 9, 10], 70) == 7
    assert C.percentile([], 70) is None and C.median([]) is None
    assert C.median([3, 1, 2]) == 2


def test_times_become_utc_text():
    naive = datetime(2026, 12, 15, 23, 13, 6)
    aware = datetime(2026, 12, 16, 0, 13, 6, tzinfo=timezone(timedelta(hours=1)))
    assert C.jsonable({"a": [naive], "b": aware}) == {
        "a": ["2026-12-15T23:13:06Z"],
        "b": "2026-12-15T23:13:06Z",
    }


def entry(delay, ship_type="Cargo", length=120.0, month=8, passed=False):
    return {
        "arrival": datetime(2026, month, 3, 12, tzinfo=timezone.utc),
        "type": ship_type,
        "length": length,
        "delay_minutes": delay,
        "eta_passed": passed,
    }


def test_crew_eta_at_entry_by_merchant_group_type_and_month():
    entries = [
        entry(-53.0),
        entry(-120.0, passed=True),
        entry(70.0, month=9),
        entry(-104.0, "HSC", 30.0),
        entry(10.0, "Cargo", 25.0),
    ]
    out = job.crew_eta(entries)
    assert out["all"]["arrivals"] == 5 and out["all"]["median_min"] == -53.0
    assert (out["all"]["within_1h"], out["all"]["before_over_1h"], out["all"]["after_over_1h"]) == (
        2, 2, 1,
    )  # fmt: skip
    assert out["all"]["crew_eta_already_past"] == 1
    merchant = {g["key"]: g["arrivals"] for g in out["by_merchant"]}
    assert merchant == {"merchant": 3, "other": 2}
    assert {g["key"] for g in out["by_group"]} == {"merchant", "wind_crew", "offshore_service"}
    assert [m["key"] for m in out["by_month"]] == ["2026-08", "2026-09"]
    assert out["first_arrival"].month == 8


def test_crew_entries_take_the_snapshot_nearest_the_arrival(spark, tmp_path):
    arrival = datetime(2026, 8, 3, 12, 0)
    rows = [
        (0, "1", arrival, arrival - timedelta(minutes=30), 30.0, "Cargo", 120.0,
         arrival + timedelta(minutes=53), -53.0),
        (0, "1", arrival, arrival - timedelta(minutes=1), 1.0, "Cargo", 120.0,
         arrival - timedelta(minutes=5), 5.0),
        (0, "1", arrival, arrival - timedelta(seconds=10), 0.2, "Cargo", 120.0, None, None),
    ]  # fmt: skip
    spark.createDataFrame(
        rows,
        "block int, mmsi string, arrival timestamp, snapshot_ts timestamp, "
        "minutes_to_arrival double, type string, length double, eta_broadcast timestamp, "
        "delay_minutes double",
    ).write.parquet(str(tmp_path / "t"))
    (e,) = job.crew_entries(spark, str(tmp_path / "t"))
    assert e["delay_minutes"] == 5.0 and e["eta_passed"] is True
    assert e["arrival"] == arrival.replace(tzinfo=timezone.utc)


def test_eta_test_keeps_the_bands_and_names_the_model():
    evaluation = {
        "created": "2026-12-12T04:57:41+00:00",
        "trained_on": {"arrivals": 1270},
        "test": {"arrivals": 230, "ships": 79},
        "all_rows": [{"band": "0-30 min", "distance_speed": {"median": 5.4}}],
        "crew_rows": [],
    }
    metadata = {"hybrid": {"cutoff_min": 240.0, "rule": "distance / speed below the cutoff"}}
    out = job.eta_test(evaluation, metadata, "hdfs://nn:8020/models/eta-vedat/v=20261212T045908Z")
    assert out["model"] == "v=20261212T045908Z" and out["cutoff_min"] == 240.0
    assert out["bands"][0]["band"] == "0-30 min" and out["test"]["ships"] == 79


def test_crew_eta_groups_use_the_overrides():
    esvagt = entry(-20.0) | {"mmsi": "220600000"}  # ESVAGT BETA, typed Cargo, 77 m
    out = job.crew_eta([esvagt, entry(-30.0) | {"mmsi": "219596000"}])
    assert {g["key"]: g["arrivals"] for g in out["by_merchant"]} == {"merchant": 1, "other": 1}
    assert {g["key"] for g in out["by_group"]} == {"merchant", "rescue_standby"}


def test_quality_lists_the_vessels_classified_by_hand_that_have_a_profile():
    profiles = [
        {"mmsi": 220600000, "vessel_group": "rescue_standby", "sources": "dma", "flag": "Denmark"},
        {"mmsi": 219596000, "vessel_group": "merchant", "sources": "dma", "flag": "Denmark"},
    ]
    hand = job.quality(profiles)["classified_by_hand"]
    assert [(h["mmsi"], h["name"], h["group"]) for h in hand] == [
        (220600000, "ESVAGT BETA", "rescue_standby")
    ]
    assert hand[0]["reason"]


def test_quality_counts_fill_groups_and_aircraft():
    profiles = [
        {"mmsi": 219596000, "name": "ARK DANIA", "imo": "9609964", "ship_type": "Cargo",
         "length": 196.0, "width": 33.0, "draught_max": 7.3, "destinations": ["ESBJERG"],
         "flag": "Denmark", "vessel_group": "merchant", "sources": "dma"},
        {"mmsi": 111219500, "name": None, "imo": None, "ship_type": "SAR", "length": None,
         "width": None, "draught_max": None, "destinations": [], "flag": "unknown",
         "vessel_group": "rescue_standby", "sources": "dma"},
    ]  # fmt: skip
    q = job.quality(profiles)
    assert q["profiles"] == 2 and q["sar_aircraft"] == 1
    assert q["fill_pct"]["imo"] == 50.0 and q["fill_pct"]["destinations"] == 50.0
    assert q["by_group"] == {"merchant": 1, "rescue_standby": 1}


class FakeSession:
    def __init__(self):
        self.executed = []

    def execute(self, cql, params=None):
        self.executed.append((cql, params))


def test_a_document_is_written_as_compact_json_with_utc_times():
    s = FakeSession()
    now = datetime(2026, 12, 17, 0, 55, tzinfo=timezone.utc)
    job.write(s, "eta_live", {"first_run": datetime(2026, 12, 14, 9, 21)}, now)
    ((cql, (name, text, updated)),) = s.executed
    assert cql.startswith("INSERT INTO dashboard_stats (name, json, updated_at)")
    assert (name, updated) == ("eta_live", now)
    assert json.loads(text) == {"first_run": "2026-12-14T09:21:00Z"}


def test_the_table_holds_what_the_job_writes():
    cql = SCHEMA_CQL.read_text()
    body = re.search(r"CREATE TABLE IF NOT EXISTS dashboard_stats \((.*?)PRIMARY KEY", cql, re.S)
    assert re.findall(r"^\s+(\w+)\s+\w+", body.group(1), re.M) == ["name", "json", "updated_at"]


def test_pipeline_counts_the_runs():
    runs = [{"scored_at": at(0), "heading_in": 2}, {"scored_at": at(15), "heading_in": 0}]
    p = job.pipeline({"ais.position": 11000}, {"zones": {}}, runs, 110, 2382, 900)
    assert p["cassandra"]["eta_runs"] == 2 and p["cassandra"]["eta_predictions"] == 2
    assert p["cassandra"]["first_run"] == at(0) and p["cassandra"]["visits"] == 2382


def test_an_unknown_name_is_refused():
    with pytest.raises(SystemExit):
        job.main(["--model", "x", "--only", "eta_tset"])
