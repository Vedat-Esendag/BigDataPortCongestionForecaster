"""Prometheus metrics. Scraped from http://<host>:PRODUCER_METRICS_PORT/metrics."""

from __future__ import annotations

import time
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest

MESSAGES_RECEIVED = Counter(
    "ais_messages_received_total", "Messages received from aisstream", ["message_type"]
)
MESSAGES_PRODUCED = Counter("ais_messages_produced_total", "Messages delivered to Kafka", ["topic"])
PRODUCE_ERRORS = Counter(
    "ais_produce_errors_total", "Messages that could not be serialized or delivered", ["stage"]
)
MAP_ERRORS = Counter("ais_map_errors_total", "Messages that could not be mapped")
RECONNECTS = Counter("ais_reconnects_total", "WebSocket reconnect attempts")
CONNECTED = Gauge("ais_websocket_connected", "1 while the aisstream WebSocket is open")
LAST_MESSAGE = Gauge("ais_last_message_timestamp_seconds", "Unix time of the last message received")
_last_message_timestamp = 0.0


def record_message(timestamp: float | None = None) -> None:
    """Record the latest message time for both Prometheus and readiness checks."""
    global _last_message_timestamp
    _last_message_timestamp = time.time() if timestamp is None else timestamp
    LAST_MESSAGE.set(_last_message_timestamp)


def is_ready(max_age_seconds: int, now: float | None = None) -> bool:
    """Whether a message has arrived within the configured freshness window."""
    if _last_message_timestamp <= 0:
        return False
    age = (time.time() if now is None else now) - _last_message_timestamp
    return 0 <= age < max_age_seconds


class _MetricsRequestHandler(BaseHTTPRequestHandler):
    def __init__(
        self,
        *args: object,
        readiness_max_age_seconds: int,
        **kwargs: object,
    ) -> None:
        self.readiness_max_age_seconds = readiness_max_age_seconds
        super().__init__(*args, **kwargs)

    def do_GET(self) -> None:
        if self.path == "/ready":
            ready = is_ready(self.readiness_max_age_seconds)
            self.send_response(200 if ready else 503)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.end_headers()
            self.wfile.write(b"ready\n" if ready else b"not ready\n")
            return
        if self.path == "/metrics":
            payload = generate_latest()
            self.send_response(200)
            self.send_header("Content-Type", CONTENT_TYPE_LATEST)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return
        self.send_error(404)

    def log_message(self, format: str, *args: object) -> None:
        # Prometheus probes and scrapes should not produce one access-log line per request.
        return


def start_metrics_server(port: int, readiness_max_age_seconds: int = 600) -> None:
    handler = partial(_MetricsRequestHandler, readiness_max_age_seconds=readiness_max_age_seconds)
    server = ThreadingHTTPServer(("", port), handler)
    Thread(target=server.serve_forever, daemon=True).start()
