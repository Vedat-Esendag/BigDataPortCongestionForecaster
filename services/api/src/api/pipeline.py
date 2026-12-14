"""Summarise the existing k8s_health.py report without exposing pod names or logs."""

from __future__ import annotations

import os
import re
from datetime import datetime, timedelta
from pathlib import Path


def pipeline_status(now: datetime) -> dict:
    filename = os.getenv("PIPELINE_HEALTH_REPORT")
    if not filename:
        return {"state": "unmonitored"}
    try:
        lines = Path(filename).read_text(encoding="utf-8").splitlines()
        match = re.search(r"round 2 at ([0-9: -]+Z)", lines[0])
        if not match or not re.fullmatch(r"\d+ OK, \d+ WARN, \d+ FAIL\.", lines[-1]):
            return {"state": "invalid"}
        at = datetime.fromisoformat(match[1])
    except (OSError, ValueError, IndexError, TypeError):
        return {"state": "unavailable"}
    if not timedelta() <= now - at <= timedelta(minutes=15):
        return {"state": "stale", "at": at}
    stages = {}
    for prefix in ("producer", "kafka", "connector", "recorder", "pod"):
        checks = [
            line.split("|")[3].strip()
            for line in lines
            if line.startswith(prefix) and line.count("|") >= 4
        ]
        stages[prefix] = next((v for v in ("FAIL", "WARN", "OK") if v in checks), "Unknown")
    return {"state": "measured", "at": at, "stages": stages}
