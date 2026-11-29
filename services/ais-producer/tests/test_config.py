"""Environment settings and repository-relative config paths."""

from __future__ import annotations

from pathlib import Path

import pytest

from ais_producer.config import load_settings

REPO = Path(__file__).resolve().parents[3]


def test_timeout_defaults_and_can_be_overridden(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AISSTREAM_API_KEY", "test-key")
    monkeypatch.delenv("AISSTREAM_OPEN_TIMEOUT", raising=False)

    assert load_settings().websocket_open_timeout == 60

    monkeypatch.setenv("AISSTREAM_OPEN_TIMEOUT", "75")
    assert load_settings().websocket_open_timeout == 75


def test_relative_config_paths_resolve_from_repo_root(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("AISSTREAM_API_KEY", "test-key")
    monkeypatch.setenv("PORTS_CONFIG", "config/ports.yaml")
    monkeypatch.chdir(tmp_path)

    settings = load_settings()

    assert settings.ports_config == REPO / "config" / "ports.yaml"
    assert settings.ports_config.is_file()
