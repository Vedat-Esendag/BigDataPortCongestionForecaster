"""Visits and the live forecast from Cassandra, the tables in cassandra/schema.cql.

    visits_by_port_month  ((port, month), arrival, mmsi)   visits in a time range
    stays_by_vessel       ((mmsi), arrival DESC, port)      one vessel's stays, newest first
    eta_runs_by_port      ((port), scored_at DESC)         one row per scoring run (#78)
    eta_ships_by_run      ((port, scored_at), mmsi)        the ships of one run
    live_positions_by_run ((port, scored_at), mmsi)        the live positions of one run (#81)
    vessel_profiles       ((port), mmsi)                   one profile per vessel (M2)
    dashboard_stats       ((name))                         one JSON document per name (M2)

The visits tables, loaded by the Spark job of #21, hold every column of the visits contract, so a
row reads straight into `Visit`. The forecast tables are written by spark/jobs/score_eta.py: the
ships and live positions of a run first and the run row last, so a run found in eta_runs_by_port
has all its ships and positions.

A range that crosses months needs one read per month, since the month is part of the partition
key. Which months exist is read with SELECT DISTINCT on the partition key: a handful of rows (one
per port and month), so the API can answer "all visits" without the caller naming months.

Three things about the Python driver shape this file:

* It is not asyncio-based. Each query runs in a worker thread with the driver's blocking
  `execute`, which also fetches every page of a large result (a month can hold more rows than one
  page), so the event loop never waits on Cassandra.
* Connecting (and preparing statements) blocks for up to a few seconds, so that runs in a worker
  thread too. The connection is made on first use, so the API starts, and its tests run, without
  Cassandra.
* Timestamps come back as naive datetimes that are really UTC. They are marked as UTC here.
  Otherwise they reach the dashboard without a time zone and the browser reads them as local
  time, one hour off in Denmark in winter.
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
from datetime import UTC, datetime, timedelta
from typing import Any

from api.errors import StoreUnavailable, parse_documents
from api.models import LivePosition, RunInfo, ShipForecast, StatDocument, VesselProfile, Visit
from api.settings import Settings
from api.stores import RUN_FIELDS, live_positions, ship_forecasts

log = logging.getLogger(__name__)

MONTHS_CQL = "SELECT DISTINCT port, month FROM visits_by_port_month"
VISITS_CQL = (
    "SELECT * FROM visits_by_port_month"
    " WHERE port = ? AND month = ? AND arrival >= ? AND arrival < ?"
)
STAYS_CQL = "SELECT * FROM stays_by_vessel WHERE mmsi = ? AND arrival >= ? AND arrival < ?"
# The clustering order is scored_at DESC, so the first row is the newest run.
NEWEST_RUN_CQL = f"SELECT {', '.join(RUN_FIELDS)} FROM eta_runs_by_port WHERE port = ? LIMIT 1"
RUN_SHIPS_CQL = "SELECT * FROM eta_ships_by_run WHERE port = ? AND scored_at = ?"
RUN_LIVE_CQL = "SELECT * FROM live_positions_by_run WHERE port = ? AND scored_at = ?"
RUN_INFO_FIELDS = (
    "port", "scored_at", "data_until", "ships", "heading_in", "waiting_off_port", "leaving",
    "model_version", "model_git_sha",
)  # fmt: skip
RUNS_CQL = f"SELECT {', '.join(RUN_INFO_FIELDS)} FROM eta_runs_by_port WHERE port = ? LIMIT ?"
RUN_AT_CQL = (
    f"SELECT {', '.join(RUN_INFO_FIELDS)} FROM eta_runs_by_port WHERE port = ? AND scored_at = ?"
)
PROFILES_CQL = "SELECT * FROM vessel_profiles WHERE port = ?"
STAT_CQL = "SELECT name, json, updated_at FROM dashboard_stats WHERE name = ?"

# Stand-ins for "no limit" in a range query on a timestamp column.
EARLIEST = datetime(1970, 1, 1, tzinfo=UTC)
LATEST = datetime(9999, 1, 1, tzinfo=UTC)


class CassandraStore:
    name = "cassandra"

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._cluster: Any = None
        self._session: Any = None
        self._prepared: dict[str, Any] = {}
        self._lock = threading.Lock()  # two first requests at once must not open two connections

    # ------------------------------------------------------------------ connection

    def _connect(self) -> Any:
        """Return the session, connecting first if needed. Blocking: call it from a thread."""
        with self._lock:
            if self._session is not None:
                return self._session
            from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
            from cassandra.policies import DCAwareRoundRobinPolicy
            from cassandra.query import dict_factory

            profile = ExecutionProfile(
                load_balancing_policy=DCAwareRoundRobinPolicy(
                    local_dc=self._settings.cassandra_local_dc
                ),
                row_factory=dict_factory,  # rows as {column: value}, ready for pydantic
                request_timeout=10,
            )
            cluster = Cluster(
                list(self._settings.cassandra_contact_points),
                port=self._settings.cassandra_port,
                execution_profiles={EXEC_PROFILE_DEFAULT: profile},
                connect_timeout=5,
            )
            try:
                session = cluster.connect(self._settings.cassandra_keyspace)
            except Exception:
                cluster.shutdown()  # don't leak its threads; the next request tries again
                raise
            self._cluster, self._session = cluster, session
            log.info("Connected to Cassandra, keyspace %s", self._settings.cassandra_keyspace)
            return session

    def try_connect(self) -> None:
        """Connect now if possible, and stay quiet if not. Run at startup, in a thread."""
        try:
            self._connect()
        except Exception as error:
            log.warning("Cassandra is not reachable yet (%s); will retry on first query", error)

    def close(self) -> None:
        if self._cluster is not None:
            self._cluster.shutdown()
            self._cluster = None
            self._session = None
            self._prepared.clear()

    def _run(self, cql: str, params: tuple[Any, ...]) -> list[dict[str, Any]]:
        """Prepare (once per process) and run one query, all pages. Blocking."""
        session = self._connect()
        if cql not in self._prepared:
            self._prepared[cql] = session.prepare(cql)
        return [_utc(row) for row in session.execute(self._prepared[cql], params)]

    async def _query(self, cql: str, *params: Any) -> list[dict[str, Any]]:
        try:
            return await asyncio.to_thread(self._run, cql, params)
        except Exception as error:
            # "No host available", timeouts, a missing keyspace or table: for the dashboard they
            # all mean "visits can't be loaded right now".
            raise StoreUnavailable("cassandra", str(error)) from error

    # ------------------------------------------------------------------ the store

    async def ready(self) -> bool:
        """Ready means the visits table answers, not only that a node is up."""
        try:
            await self._query(MONTHS_CQL)
        except StoreUnavailable:
            return False
        return True

    async def visits(self, port: str, start: datetime | None, end: datetime | None) -> list[Visit]:
        months = [
            month
            for row_port, month in await self._months()
            if row_port == port and _month_overlaps(month, start, end)
        ]
        rows: list[dict[str, Any]] = []
        for month in sorted(months):
            rows += await self._query(VISITS_CQL, port, month, start or EARLIEST, end or LATEST)
        return parse_documents(Visit, rows, store="cassandra")

    async def stays(self, mmsi: int, start: datetime | None, end: datetime | None) -> list[Visit]:
        # The clustering order is arrival DESC, so the rows come newest first.
        rows = await self._query(STAYS_CQL, mmsi, start or EARLIEST, end or LATEST)
        return parse_documents(Visit, rows, store="cassandra")

    async def _months(self) -> list[tuple[str, str]]:
        return [(row["port"], row["month"]) for row in await self._query(MONTHS_CQL)]

    async def _find_run(self, port: str, scored_at: datetime | None) -> dict[str, Any] | None:
        if scored_at is None:
            runs = await self._query(NEWEST_RUN_CQL, port)
        else:
            runs = await self._query(RUN_AT_CQL, port, scored_at)
        return runs[0] if runs else None

    async def forecast(self, port: str, scored_at: datetime | None = None) -> list[ShipForecast]:
        run = await self._find_run(port, scored_at)
        if run is None:
            return []
        ships = await self._query(RUN_SHIPS_CQL, port, run["scored_at"])
        return ship_forecasts(run, ships, store="cassandra")

    async def live(self, port: str, scored_at: datetime | None = None) -> list[LivePosition]:
        run = await self._find_run(port, scored_at)
        if run is None:
            return []
        rows = await self._query(RUN_LIVE_CQL, port, run["scored_at"])
        return live_positions(rows, store="cassandra")

    async def runs(self, port: str, limit: int) -> list[RunInfo]:
        return parse_documents(RunInfo, await self._query(RUNS_CQL, port, limit), "cassandra")

    async def run_at(self, port: str, scored_at: datetime) -> RunInfo | None:
        rows = parse_documents(RunInfo, await self._query(RUN_AT_CQL, port, scored_at), "cassandra")
        return rows[0] if rows else None

    async def run_ships(self, port: str, scored_ats: list[datetime]) -> list[dict[str, Any]]:
        parts = await asyncio.gather(*(self._query(RUN_SHIPS_CQL, port, t) for t in scored_ats))
        return [row for part in parts for row in part]

    async def profiles(self, port: str) -> list[VesselProfile]:
        return parse_documents(VesselProfile, await self._query(PROFILES_CQL, port), "cassandra")

    async def stat(self, name: str) -> StatDocument | None:
        rows = await self._query(STAT_CQL, name)
        if not rows:
            return None
        row = rows[0]
        return StatDocument(
            name=row["name"], updated_at=row["updated_at"], data=json.loads(row["json"])
        )


def _month_overlaps(month: str, start: datetime | None, end: datetime | None) -> bool:
    """Can visits arriving in `month` ("YYYY-MM", UTC) fall in [start, end)?"""
    first = start.astimezone(UTC).strftime("%Y-%m") if start is not None else None
    # The last moment of the range decides the last month: an end of 1 Nov 00:00 excludes November.
    last = (end - timedelta(microseconds=1)).astimezone(UTC).strftime("%Y-%m") if end else None
    return (first is None or month >= first) and (last is None or month <= last)


def _utc(row: dict[str, Any]) -> dict[str, Any]:
    """Mark every naive datetime in a row as UTC (Cassandra stores timestamps in UTC)."""
    return {
        column: value.replace(tzinfo=UTC)
        if isinstance(value, datetime) and value.tzinfo is None
        else value
        for column, value in row.items()
    }
