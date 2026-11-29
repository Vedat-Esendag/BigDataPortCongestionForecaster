"""Readiness depends on recent AIS messages, not just HTTP server availability."""

from __future__ import annotations

import pytest

from ais_producer import metrics


@pytest.fixture(autouse=True)
def reset_last_message(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(metrics, "_last_message_timestamp", 0.0)
    metrics.LAST_MESSAGE.set(0)


def test_readiness_requires_a_recent_message() -> None:
    assert not metrics.is_ready(600, now=1_000)

    metrics.record_message(timestamp=1_000)
    assert metrics.is_ready(600, now=1_300)  # five minutes old
    assert not metrics.is_ready(600, now=1_660)  # eleven minutes old
