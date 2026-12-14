"""Use timestamped AIS snapshots for provisional evidence between DMA releases."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from statistics import mean

from api.stores.cassandra import CassandraStore

WINDOW = timedelta(minutes=30)


def summarise(records: list) -> dict:
    previous = {}
    starts = {}
    estimates = {}
    errors = []
    arrivals = 0
    for at, positions, predictions in records:
        current = {p.mmsi: p for p in positions if at - WINDOW <= p.position_ts <= at}
        next_starts = {}
        for mmsi, point in current.items():
            if point.status != "in_port":
                continue
            old = previous.get(mmsi)
            next_starts[mmsi] = point.position_ts
            if old is None or not old.position_ts <= point.position_ts <= old.position_ts + WINDOW:
                continue
            if old.status == "in_port":
                next_starts[mmsi] = starts[mmsi]
            elif old.position_ts < point.position_ts:
                arrivals += 1
                choices = estimates.pop(mmsi, [])
                eligible = [
                    eta
                    for score, eta in choices
                    if WINDOW <= point.position_ts - score <= 2 * WINDOW
                ]
                if eligible:
                    errors.append((eligible[-1] - point.position_ts).total_seconds() / 60)
        starts, previous = next_starts, current
        for ship in predictions:
            if ship.status == "heading_in" and ship.eta and ship.eta > at:
                estimates.setdefault(ship.mmsi, []).append((at, ship.eta))
    return {
        "scored": records[-1][0] if records else None,
        "since": starts,
        "arrivals": arrivals,
        "matched": len(errors),
        "mae": round(mean(abs(e) for e in errors), 1) if errors else None,
        "bias": round(mean(errors), 1) if errors else None,
    }


class Observations:
    def __init__(self) -> None:
        self.cache: dict = {}
        self.lock = asyncio.Lock()

    async def recent(self, store: CassandraStore, now: datetime) -> dict:
        async with self.lock:
            runs = await store._query(
                "SELECT scored_at, data_until, model_version, model_git_sha, ships "
                "FROM eta_runs_by_port WHERE port = ? AND scored_at >= ? AND scored_at <= ? "
                "LIMIT 100",
                "dkebj",
                now - timedelta(days=1),
                now,
            )
            valid = [
                r
                for r in runs
                if r["data_until"] and r["scored_at"] - WINDOW <= r["data_until"] <= r["scored_at"]
            ]
            if not valid or now - valid[0]["scored_at"] > WINDOW:
                return summarise([])
            # Only fetch newly published partitions. Bound concurrent reads on the shared store.
            semaphore = asyncio.Semaphore(3)

            async def read(run):
                at = run["scored_at"]
                if at not in self.cache:
                    async with semaphore:
                        positions = await store.positions("dkebj", run)
                        predictions = await store.predictions("dkebj", run) if run["ships"] else []
                        self.cache[at] = (at, positions, predictions)

            await asyncio.gather(*(read(r) for r in valid))
            self.cache = {r["scored_at"]: self.cache[r["scored_at"]] for r in reversed(valid)}
            return summarise(list(self.cache.values()))
