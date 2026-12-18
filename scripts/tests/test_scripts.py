"""The helper scripts: schema registration (offline parts) and connector rendering."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

import register_schemas
import render_connectors

REPO = Path(__file__).resolve().parents[2]


# --- register_schemas -------------------------------------------------------------------------


def test_subject_is_the_topic_name_plus_value():
    assert register_schemas.subject_for(Path("ais.position.avsc")) == "ais.position-value"


def test_every_real_schema_file_passes_the_offline_check():
    for path in sorted((REPO / "schemas" / "avro").glob("*.avsc")):
        register_schemas.check_file(path)


def test_a_schema_that_is_not_a_record_is_rejected(tmp_path):
    bad = tmp_path / "bad.avsc"
    bad.write_text(json.dumps({"type": "string"}))

    with pytest.raises(ValueError):
        register_schemas.check_file(bad)


def test_create_topics_script_and_schema_files_list_the_same_topics():
    script = (REPO / "scripts" / "create_topics.sh").read_text()
    topics = set(re.findall(r"^\s+([a-z][a-z._]*):\d+$", script, flags=re.MULTILINE))
    schemas = {p.stem for p in (REPO / "schemas" / "avro").glob("*.avsc")}

    assert topics == schemas


# --- render_connectors ------------------------------------------------------------------------


def render(tmp_path, monkeypatch, **env):
    for name in ("ALERT_WEBHOOK_URL",):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    render_connectors.render(tmp_path)
    return {p.stem: json.loads(p.read_text()) for p in tmp_path.glob("*.json")}


def test_a_worker_setting_is_not_a_missing_secret():
    assert render_connectors.is_worker_setting("CONNECT_BOOTSTRAP_SERVERS")
    assert not render_connectors.is_worker_setting("SOME_OTHER_SECRET")


def test_every_rendered_config_carries_its_own_name(tmp_path, monkeypatch):
    # Connect's /config/validate rejects a config without "name" (seen on Kafka 4.4).
    rendered = render(tmp_path, monkeypatch)

    assert rendered
    assert all(config["name"] == name for name, config in rendered.items())


def test_weather_connectors_are_rendered_for_the_configured_port(tmp_path, monkeypatch):
    rendered = render(tmp_path, monkeypatch)

    wind = rendered["open-meteo-wind-dkebj"]
    assert wind["transforms.Port.static.value"] == "dkebj"
    assert "{{" not in json.dumps(wind)
    assert "latitude=55.45&longitude=8.2&" in wind["camel.kamelet.http-source.url"]
    assert "open-meteo-marine-dkebj" in rendered
    assert sorted(name for name in rendered if name.startswith("open-meteo")) == [
        "open-meteo-marine-dkebj",
        "open-meteo-wind-dkebj",
    ]


def test_expansions_cover_every_port_and_dmi_only_where_a_station_exists():
    """The project has one port, so this uses invented ports to keep the multi-port rules tested."""
    ports = [
        {
            "id": "aa",
            "weather": {"open_meteo": {"lat": 1, "lon": 2}, "dmi_station_ids": ["1", "2"]},
        },
        {"id": "bb", "weather": {"open_meteo": {"lat": 3, "lon": 4}, "dmi_station_ids": []}},
        {"id": "cc", "weather": {"open_meteo": {"lat": 5, "lon": 6}}},
    ]

    per_port = list(render_connectors.expansions("{{PORT_ID}} {{OPEN_METEO_LAT}}", ports))
    per_station = list(render_connectors.expansions("{{PORT_ID}} {{DMI_STATION_ID}}", ports))
    plain = list(render_connectors.expansions("no tokens here", ports))

    assert [t["{{PORT_ID}}"] for t in per_port] == ["aa", "bb", "cc"]
    assert per_port[1]["{{OPEN_METEO_LAT}}"] == "3"
    assert [(t["{{PORT_ID}}"], t["{{DMI_STATION_ID}}"]) for t in per_station] == [
        ("aa", "1"),
        ("aa", "2"),
    ]
    assert plain == [{}]


def test_dmi_connector_is_per_station_and_needs_no_key(tmp_path, monkeypatch):
    # DMI dropped API keys on 2 Dec 2025, so the connector renders without any secret.
    rendered = render(tmp_path, monkeypatch)

    dmi = sorted(name for name in rendered if name.startswith("dmi-"))
    assert dmi == ["dmi-wind-dkebj-06080"]
    url = rendered["dmi-wind-dkebj-06080"]["camel.kamelet.http-source.url"]
    assert "api-key" not in url


def test_validate_response_errors_are_reported(tmp_path, capsys):
    response = tmp_path / "validate.json"
    response.write_text(
        json.dumps(
            {
                "error_count": 1,
                "configs": [{"value": {"name": "topics", "errors": ["Missing required value"]}}],
            }
        )
    )

    assert render_connectors.show_errors(response) == 1
    assert "topics: Missing required value" in capsys.readouterr().out
    response.write_text(json.dumps({"error_count": 0, "configs": []}))
    assert render_connectors.show_errors(response) == 0
