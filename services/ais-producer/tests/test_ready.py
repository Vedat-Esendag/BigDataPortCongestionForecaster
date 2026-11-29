"""/ready over HTTP, the connect timeout, and when ais_websocket_connected turns 1.

Ported from the readiness tests on fix/ais-producer-readiness (ec1892c), adapted to the code that
runs on school (metrics.is_ready, metrics.start_metrics_server, Settings.websocket_open_timeout).
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import socket
import urllib.error
import urllib.request

import pytest
import websockets
from test_mapping import position_envelope
from test_stream import FakeSink, make_settings

from ais_producer import metrics
from ais_producer.backoff import Backoff
from ais_producer.config import load_settings
from ais_producer.main import FatalError, Handler, stream


@pytest.fixture(autouse=True)
def no_message_yet(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(metrics, "_last_message_timestamp", 0.0)
    metrics.LAST_MESSAGE.set(0)
    metrics.CONNECTED.set(0)


def test_a_new_message_makes_it_ready_again() -> None:
    metrics.record_message(timestamp=1_000)
    assert not metrics.is_ready(600, now=1_700)

    metrics.record_message(timestamp=1_700)
    assert metrics.is_ready(600, now=1_700)


def test_readiness_window_defaults_to_ten_minutes_and_can_be_overridden(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("AISSTREAM_API_KEY", "k")
    monkeypatch.delenv("PRODUCER_READINESS_MAX_AGE_SECONDS", raising=False)
    assert load_settings().readiness_max_age_seconds == 600

    monkeypatch.setenv("PRODUCER_READINESS_MAX_AGE_SECONDS", "120")
    assert load_settings().readiness_max_age_seconds == 120


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _get(url: str) -> tuple[int, str, str]:
    try:
        with urllib.request.urlopen(url, timeout=5) as response:
            return response.status, response.headers["Content-Type"], response.read().decode()
    except urllib.error.HTTPError as err:
        return err.code, err.headers["Content-Type"], err.read().decode()


def test_http_server_serves_ready_and_metrics() -> None:
    """The paths the Deployment probes: /ready (readiness) and /metrics (liveness)."""
    port = _free_port()
    metrics.start_metrics_server(port, readiness_max_age_seconds=600)
    base = f"http://127.0.0.1:{port}"

    assert _get(f"{base}/ready") == (503, "text/plain; charset=utf-8", "not ready\n")
    metrics.record_message()
    assert _get(f"{base}/ready") == (200, "text/plain; charset=utf-8", "ready\n")

    status, content_type, body = _get(f"{base}/metrics")
    assert status == 200
    assert content_type.startswith("text/plain")
    assert "ais_websocket_connected" in body
    assert _get(f"{base}/nothing")[0] == 404


def test_connected_is_set_only_after_the_first_frame_and_readiness_follows_frames() -> None:
    """The gauge stays 0 after subscribing until a frame arrives; then 1; then 0 on drop."""
    seen: dict[str, object] = {}

    async def fake_aisstream(ws) -> None:
        await ws.recv()  # the subscription
        await asyncio.sleep(0.2)
        seen["before_frame"] = metrics.CONNECTED._value.get()
        seen["ready_before_frame"] = metrics.is_ready(600)
        await ws.send(json.dumps(position_envelope()))
        await asyncio.sleep(0.2)
        seen["after_frame"] = metrics.CONNECTED._value.get()
        seen["ready_after_frame"] = metrics.is_ready(600)
        await ws.send(json.dumps({"error": "Api Key Is Not Valid"}))
        await asyncio.sleep(0.3)

    async def scenario() -> None:
        async with websockets.serve(fake_aisstream, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            settings = make_settings(f"ws://127.0.0.1:{port}")
            with pytest.raises(FatalError):
                await asyncio.wait_for(
                    stream(settings, Handler(FakeSink()), asyncio.Event()), timeout=15
                )

    asyncio.run(scenario())

    assert seen == {
        "before_frame": 0,
        "ready_before_frame": False,
        "after_frame": 1,
        "ready_after_frame": True,
    }
    assert metrics.CONNECTED._value.get() == 0


def test_a_handshake_that_never_finishes_times_out_and_is_retried(caplog) -> None:
    """A server that accepts TCP but never answers the WebSocket handshake must not hang."""
    connections = 0

    async def silent(reader, writer) -> None:
        nonlocal connections
        connections += 1
        await asyncio.sleep(5)  # never answer the upgrade request
        writer.close()

    async def scenario() -> None:
        server = await asyncio.start_server(silent, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        settings = dataclasses.replace(
            make_settings(f"ws://127.0.0.1:{port}"), websocket_open_timeout=0.2
        )
        stop = asyncio.Event()
        task = asyncio.create_task(
            stream(settings, Handler(FakeSink()), stop, Backoff(base=0.01, cap=0.02))
        )
        while connections < 2:
            await asyncio.sleep(0.05)
        stop.set()
        await asyncio.wait_for(task, timeout=5)
        server.close()

    with caplog.at_level("WARNING", logger="ais_producer"):
        asyncio.run(asyncio.wait_for(scenario(), timeout=10))

    assert connections >= 2
    assert any("TimeoutError" in r.getMessage() for r in caplog.records)
