// The rules of the Now page, as pure functions (now.test.ts).

import type { ForecastVessel, LiveVessel, RunInfo, Status, Visit } from "../api.ts";
import { RUN_BUTTONS, RUNS_LOADED, STALE_MIN } from "../settings.ts";
import { ago, clock, dateKey, dayClock, hour, minutesBetween, plural, weekday } from "../time.ts";

// ---- the run in the address: #/now?run=2026-12-15T17:15:00Z

export type Place = { kind: "live" } | { kind: "replay"; run: string } | { kind: "nonsense" };

export function runInAddress(address: string): Place {
  const [page, query] = address.replace(/^#\/?/, "").split("?");
  const run = new URLSearchParams(query).get("run");
  if (run === null || (page !== "" && page !== "now")) return { kind: "live" };
  // Only a time in UTC, as the API writes it, and one that exists: 30 Feb would come back as 2 Mar
  const time = /^\d{4}-\d\d-\d\dT\d\d:\d\d(:\d\d(\.\d+)?)?Z$/.test(run) ? Date.parse(run) : NaN;
  const exists = Number.isFinite(time) && new Date(time).toISOString().startsWith(run.slice(0, 16));
  return exists ? { kind: "replay", run } : { kind: "nonsense" };
}

export const addressOf = (run: string | null) => (run ? `#/now?run=${run}` : "#/now");

// ---- how fresh the live page is

// What is wrong with the live page, if anything. `since` is the time the page says it with.
export type Freshness =
  | { kind: "loading" | "current" }
  // No ETA run is stored at all
  | { kind: "no_runs" }
  // No ships in the newest run: since the last position, null when no stored run has one
  | { kind: "silent"; since: string | null }
  // The time of the newest run could not be loaded
  | { kind: "run_unknown" }
  // The ETA job stopped: since its last run
  | { kind: "run_stopped"; since: string }
  // The run is fresh, but its newest position is not. A few minutes in every feed outage
  | { kind: "old_positions"; since: string };

const newestOf = (times: (string | null)[]): string | null =>
  times.reduce((m, t) => (t !== null && (m === null || Date.parse(t) > Date.parse(m)) ? t : m), null);

// The last position any of these runs saw. The newest runs of a long outage have none.
export const lastPosition = (runs: RunInfo[]) => newestOf(runs.map((r) => r.data_until));

// `ships` and `newest` are the last answers for the newest run, null before they are in. The first
// problem that fits is the one the page shows.
export function freshness(
  ships: LiveVessel[] | null,
  newest: { data: RunInfo[] | null; error: string | null },
  lastSeen: string | null,
  now: number,
): Freshness {
  const old = (time: string | null) => time === null || now - Date.parse(time) > STALE_MIN * 60_000;
  const run = newest.data?.[0] ?? null;
  if (newest.data && !run) return { kind: "no_runs" };
  if (ships && !ships.length && old(lastSeen) && (run || lastSeen)) return { kind: "silent", since: lastSeen };
  if (newest.error && (!run || old(run.scored_at))) return { kind: "run_unknown" };
  if (!run || !ships) return { kind: "loading" };
  if (old(run.scored_at)) return { kind: "run_stopped", since: run.scored_at };
  const position = newestOf(ships.map((v) => v.position_ts));
  return position && old(position) ? { kind: "old_positions", since: position } : { kind: "current" };
}

// The state in words, a sentence each; null when there is nothing to say. `earlier`: is there a
// button for an earlier run with ships, null while the list of runs is not there.
export function freshnessText(state: Freshness, now: number, earlier: boolean | null = null): string[] | null {
  const at = (time: string) => `${dayClock(time)} (${ago(time, now)}).`;
  switch (state.kind) {
    case "no_runs":
      return ["No ETA run is stored yet."];
    case "silent": {
      const text = ["The live feed is silent, so the list and the map are empty."];
      if (state.since) text.unshift(`No new positions since ${at(state.since)}`);
      if (earlier) text.push("Pick an earlier run above to see one with ships.");
      if (earlier === false) text.push(`None of the newest ${RUNS_LOADED} runs has a ship coming in.`);
      return text;
    }
    case "run_unknown":
      return ["The list of ETA runs could not be loaded, so the page cannot tell how fresh the positions and ETAs are."];
    case "run_stopped":
      return [`The last ETA run was at ${at(state.since)}`, "The ETAs are paused until a new run comes in."];
    case "old_positions":
      return [`No new positions since ${at(state.since)}`, "The ETAs are paused until new positions come in."];
    default:
      return null;
  }
}

// The stored runs, newest first, with one more; the same list when the run is in it already.
export function withRun(runs: RunInfo[], run: RunInfo): RunInfo[] {
  if (runs.some((r) => r.scored_at === run.scored_at)) return runs;
  return [...runs, run].sort((a, b) => b.scored_at.localeCompare(a.scored_at));
}

// The earlier runs with a ship coming in, oldest first: the ones with a button. `runs`: newest
// first. The newest has none, because "Latest" shows it.
export function replayRuns(runs: RunInfo[]): RunInfo[] {
  return runs.slice(1).filter((r) => r.heading_in > 0).slice(0, RUN_BUTTONS).reverse();
}

// A run sees the ships with a position in the 30 minutes before it (spark/common/eta_live.py)
const SEEN_MIN = 30;

// How many ships were coming in at a run, null when it saw no ships at all or is not loaded.
export function comingIn(run: RunInfo | null): number | null {
  if (!run?.data_until || minutesBetween(run.data_until, run.scored_at) > SEEN_MIN) return null;
  return run.heading_in;
}

// The line under the page's title. Without ships it has no count: a silent feed is not "0 ships".
export function headText(ships: LiveVessel[]): string {
  const count = ships.length ? `${plural(ships.length, "ship")} near the port at the ${clock(ships[0].scored_at)} run. ` : "";
  return `${count}Positions come with each run, every 15 minutes.`;
}

export interface EtaView {
  // The range text next to our ETA, or null when none is shown
  range: string | null;
  // One line on where the ETA comes from and how far to trust it
  note: string;
  // The crew's ETA is not after the run time: shown greyed as already passed
  crewPassed: boolean | null;
}

// How the range did live: inside of n ETAs that got a range (those up to maxLeadMin out).
export interface LiveShare {
  inside: number;
  n: number;
  maxLeadMin: number;
}

export function etaView(f: ForecastVessel, liveShare: LiveShare | null): EtaView {
  const crewPassed = f.crew_eta === null ? null : Date.parse(f.crew_eta) <= Date.parse(f.scored_at);
  if (f.method === "model") {
    return { range: null, note: "From the model. No live accuracy yet: the model has not answered live before.", crewPassed };
  }
  if (f.range_min === null) {
    return { range: null, note: "From distance and speed. No range: more than 2 hours out, too few such approaches to measure.", crewPassed };
  }
  const held = liveShare && liveShare.n > 0
    ? `, held ${Math.round((100 * liveShare.inside) / liveShare.n)} % of the time live (${liveShare.inside} of ${liveShare.n} ETAs up to ${leadText(liveShare.maxLeadMin)} out)`
    : "";
  return { range: `±${f.range_min} min`, note: `From distance and speed${held}.`, crewPassed };
}

// 120 -> "2 hours", 90 -> "90 minutes"
export function leadText(minutes: number): string {
  if (minutes % 60 === 0) return minutes === 60 ? "1 hour" : `${minutes / 60} hours`;
  return `${minutes} minutes`;
}

export interface LiveFilter {
  q: string;
  status: Status | "all";
  group: string | "all";
  merchantOnly: boolean;
}

export function matchesFilter(v: LiveVessel, f: LiveFilter): boolean {
  const q = f.q.trim().toLowerCase();
  return (
    (f.status === "all" || v.status === f.status) &&
    (f.group === "all" || v.group === f.group) &&
    (!f.merchantOnly || v.merchant) &&
    (!q || (v.name ?? "").toLowerCase().includes(q) || String(v.mmsi).includes(q))
  );
}

// Vessels moving first (heading in, waiting, leaving), then in port; merchant first, by name.
export function listOrder(a: LiveVessel, b: LiveVessel): number {
  const rank: Record<string, number> = { heading_in: 0, waiting_off_port: 1, leaving: 2, in_port: 3 };
  return (
    rank[a.status] - rank[b.status] ||
    Number(b.merchant) - Number(a.merchant) ||
    (a.name ?? "~").localeCompare(b.name ?? "~") ||
    a.mmsi - b.mmsi
  );
}

export function countBy<T>(rows: T[], key: (r: T) => string): Record<string, number> {
  const out: Record<string, number> = {};
  for (const r of rows) out[key(r)] = (out[key(r)] ?? 0) + 1;
  return out;
}

// ---- may a ship coming in have to wait?

// The most ships seen in port at one moment, null when no visit has ended.
export interface PortLimits {
  merchant: number | null;
  all: number | null;
}

// Only visits with a departure count: without one, nobody knows how long the ship was there.
function mostAtOnce(visits: Visit[]): number | null {
  const moves = visits
    .filter((v) => v.departure)
    .flatMap((v) => [{ at: Date.parse(v.arrival), step: 1 }, { at: Date.parse(v.departure!), step: -1 }])
    // In the same minute the ship that leaves goes first, so it makes room for the one arriving
    .sort((a, b) => a.at - b.at || a.step - b.step);
  if (!moves.length) return null;
  let inPort = 0;
  let most = 0;
  for (const { step } of moves) {
    inPort += step;
    most = Math.max(most, inPort);
  }
  return most;
}

export function portLimits(visits: Visit[]): PortLimits {
  return { merchant: mostAtOnce(visits.filter((v) => v.merchant)), all: mostAtOnce(visits) };
}

export interface Wait {
  answer: "No wait expected." | "May have to wait." | "Wait unknown";
  // The two numbers behind the answer, empty when it is unknown
  why: string;
}

// A merchant ship is compared with the merchant ships in port, every other ship with all of them.
// `ships`: every ship of the run, whatever the page's filters show.
export function waitText(merchant: boolean, ships: LiveVessel[], limits: PortLimits | null): Wait {
  const most = limits && (merchant ? limits.merchant : limits.all);
  if (most === null) return { answer: "Wait unknown", why: "" };
  const inPort = ships.filter((v) => v.status === "in_port" && (v.merchant || !merchant)).length;
  return {
    answer: inPort < most ? "No wait expected." : "May have to wait.",
    why: `${plural(inPort, merchant ? "merchant ship" : "ship")} in port, the most seen before is ${most}.`,
  };
}

export interface HourlyArrivals {
  weekday: number;
  // How many such weekdays the history covers
  days: number;
  // Average arrivals per hour of the day (Danish time)
  perHour: number[];
  perDay: number;
}

// Average arrivals per hour on `day` (0 Monday), over every such weekday from the first to the
// last known arrival. Known arrivals only (visits.known_arrival).
export function arrivalsByHour(visits: Visit[], day: number): HourlyArrivals {
  const known = visits.filter((v) => v.known_arrival);
  const counts = new Array(24).fill(0);
  if (!known.length) return { weekday: day, days: 0, perHour: counts, perDay: 0 };
  for (const v of known) if (weekday(v.arrival) === day) counts[hour(v.arrival)] += 1;
  const first = dateKey(known[0].arrival);
  const last = dateKey(known[known.length - 1].arrival);
  let days = 0;
  for (let t = Date.parse(first + "T12:00:00Z"); t <= Date.parse(last + "T12:00:00Z"); t += 86_400_000) {
    if (weekday(t) === day) days += 1;
  }
  const perHour = counts.map((c) => (days ? c / days : 0));
  return { weekday: day, days, perHour, perDay: perHour.reduce((a, b) => a + b, 0) };
}

// Where a vessel will be in `minutes` at its speed and course (a straight line), for the map's
// heading line. Null when it is not moving or has no course.
export function aheadPoint(
  lat: number,
  lon: number,
  sogKn: number | null,
  cogDeg: number | null,
  minutes = 10,
): [number, number] | null {
  if (sogKn === null || cogDeg === null || sogKn < 0.5) return null;
  const nm = (sogKn * minutes) / 60;
  const rad = (cogDeg * Math.PI) / 180;
  const dLat = (nm * Math.cos(rad)) / 60;
  const dLon = (nm * Math.sin(rad)) / (60 * Math.cos((lat * Math.PI) / 180));
  return [lon + dLon, lat + dLat];
}

// Padding for fitting the map to the vessels. The "Map layers" panel floats over the bottom right
// of the map, so on wide screens the right side keeps clear of it, or the vessels there are fitted
// under the panel. `panelWidth` is the open panel's width, or 0 when it is closed or hidden.
export function fitPadding(panelWidth: number, mapWidth: number) {
  const base = 40;
  // Only when the map stays wide enough to show the harbour beside the panel.
  const right = panelWidth > 0 && mapWidth - panelWidth >= 480 ? panelWidth + 24 : base;
  return { top: base, bottom: base, left: base, right };
}
