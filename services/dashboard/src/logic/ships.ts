// The ships of the run the Now page shows: what is known of each, which ones the filters leave, in
// which order and with which words, as pure functions (ships.test.ts). The list, the map and the
// card of a ship draw what comes out of here.

import type { ForecastVessel, LiveVessel, RunInfo, Status } from "../api.ts";
import { typeName } from "../groups.ts";
import { clock, dateKey, day, duration } from "../time.ts";
import { gapText, judge, type EtaState, type Judged } from "./late.ts";
import { countBy, type Freshness } from "./now.ts";

export type { EtaState };

export interface Ship {
  v: LiveVessel;
  // Its row of /forecast, null when it has none there or the rows are not loaded
  f: ForecastVessel | null;
  // Is it late? Only for a ship coming in, and only while the ETAs are current
  judged: Judged | null;
}

// Some crews type two spaces in the name. A page shows one, so the search and the order go by one too
export const nameOf = (v: { name: string | null; mmsi: number }) => v.name?.replace(/\s+/g, " ").trim() || `MMSI ${v.mmsi}`;

// ---- the ETAs of this run

// The rows of /forecast, null unless they are of the run the ships of /live are from: the two are
// asked for apart, and a request that fails keeps its old answer. An empty answer does not say which
// run it is of, but the run itself says how many rows it has. When no run could be loaded at all, the
// answer stands: the page then says that it can't tell how fresh the ETAs are.
export function rowsOfRun(ships: LiveVessel[], rows: ForecastVessel[] | null, runs: RunInfo[]): ForecastVessel[] | null {
  const at = ships[0]?.scored_at;
  if (!rows || !at) return null;
  if (rows.length) return rows[0].scored_at === at ? rows : null;
  return !runs.length || runs.find((r) => r.scored_at === at)?.ships === 0 ? rows : null;
}

// `ships` is null while /live loads. `rows`: rowsOfRun.
export function etaState(
  ships: LiveVessel[] | null,
  rows: ForecastVessel[] | null,
  failed: boolean,
  fresh: Freshness["kind"],
): EtaState {
  if (!ships) return "loading";
  if (!ships.length) return "no_ships";
  if (!rows) return failed ? "failed" : "loading";
  if (fresh === "loading") return "loading";
  return fresh === "current" ? "current" : "paused";
}

export function shipsOf(live: LiveVessel[], rows: ForecastVessel[] | null, state: EtaState): Ship[] {
  const byMmsi = new Map((rows ?? []).map((f) => [f.mmsi, f]));
  return live.map((v) => {
    const f = byMmsi.get(v.mmsi) ?? null;
    return { v, f, judged: v.status === "heading_in" && state === "current" ? judge(f) : null };
  });
}

// ---- the filters

export type Show = "all" | "late" | Status;
export const SHOWS: Show[] = ["all", "heading_in", "late", "waiting_off_port", "leaving", "in_port"];

export interface LiveFilter {
  q: string;
  show: Show;
  // As typeName gives it, null for every type
  type: string | null;
  merchantOnly: boolean;
}

// The search, the merchant button and the type; `inShow` is the row of six filters.
export function matches({ v }: Ship, f: LiveFilter): boolean {
  const q = f.q.trim().toLowerCase();
  return (
    (f.type === null || typeName(v.ship_type) === f.type) &&
    (!f.merchantOnly || v.merchant) &&
    (!q || nameOf(v).toLowerCase().includes(q) || String(v.mmsi).includes(q))
  );
}

const isLate = (s: Ship) => s.judged?.verdict === "late";
const inShow = (s: Ship, show: Show) => show === "all" || (show === "late" ? isLate(s) : s.v.status === show);

export const shown = (ships: Ship[], f: LiveFilter) => ships.filter((s) => matches(s, f) && inShow(s, f.show));

// How many ships each of the six filters would show. A dash is "not known": the run has no ships, or
// nobody is known to be late while the late ships can't be counted.
export function counts(ships: Ship[], f: LiveFilter, lateKnown: boolean): Record<Show, string> {
  const left = ships.filter((s) => matches(s, f));
  const count = (show: Show) => {
    const n = left.filter((s) => inShow(s, show)).length;
    return !ships.length || (show === "late" && !n && !lateKnown) ? "–" : String(n);
  };
  return Object.fromEntries(SHOWS.map((show) => [show, count(show)])) as Record<Show, string>;
}

// How many ships there are of each type, the most first.
export function typeCounts(ships: Ship[]): [type: string, ships: number][] {
  return Object.entries(countBy(ships, (s) => typeName(s.v.ship_type))).sort(([a, n], [b, m]) => m - n || a.localeCompare(b));
}

// ---- the order of the list

const byName = (a: Ship, b: Ship) => nameOf(a.v).localeCompare(nameOf(b.v)) || a.v.mmsi - b.v.mmsi;
const etaTime = (s: Ship) => (s.f?.eta ? Date.parse(s.f.eta) : Number.MAX_SAFE_INTEGER);

// The ships coming in: late ones first, then by our ETA, the ones without an ETA last.
export function coming(ships: Ship[]): Ship[] {
  return ships
    .filter((s) => s.v.status === "heading_in")
    .sort((a, b) => Number(isLate(b)) - Number(isLate(a)) || etaTime(a) - etaTime(b) || byName(a, b));
}

// The others by state, each by name. A state without ships is left out.
export function others(ships: Ship[]): { status: Status; ships: Ship[] }[] {
  return (["waiting_off_port", "leaving", "in_port"] as const)
    .map((status) => ({ status, ships: ships.filter((s) => s.v.status === status).sort(byName) }))
    .filter((g) => g.ships.length);
}

// ---- the words

export interface EtaCells {
  provided: { time: string; note: string };
  predicted: { time: string; range: string; note: string };
  late: boolean;
}

// The two ETAs of a ship coming in, null when "Not predicted" stands in place of both.
export function etaCells({ f, judged }: Ship, state: EtaState): EtaCells | null {
  if (state !== "current" && state !== "paused") {
    return { provided: { time: "–", note: "" }, predicted: { time: "–", range: "", note: "" }, late: false };
  }
  if (!f?.eta) return null;
  let provided = { time: "None", note: "not sent" };
  if (f.crew_eta) {
    const otherDay = dateKey(f.crew_eta) !== dateKey(f.eta) ? `, ${day(f.crew_eta)}` : "";
    provided = {
      time: clock(f.crew_eta),
      note: judge(f).verdict === "out_of_date" ? `out of date${otherDay}` : "from the ship",
    };
  }
  return {
    provided,
    predicted: {
      time: clock(f.eta),
      range: f.range_min === null ? "" : `±${f.range_min} min`,
      note: judged ? gapText(judged) : "paused",
    },
    late: judged?.verdict === "late",
  };
}

// One fact on the card of a ship. The two ETAs have the same notes as in the list; the tone is for
// ours, when the ship is late or the ETA is paused.
export interface Fact {
  label: string;
  value: string;
  note?: string;
  tone?: "late" | "paused";
}

// What /vessels/{mmsi} says about the visits of a ship. Only the card of a ship in port shows them.
export type Stays = "loading" | "failed" | { visits: number; usual_stay_min: number | null };

// What matters of a ship in its state. `period`: the days the visits cover, "1 Aug to 8 Dec", null until
// they are loaded.
export function cardFacts(s: Ship, state: EtaState, stays: Stays, period: string | null): Fact[] {
  const { v, f } = s;
  if (v.status === "in_port") {
    const seen = (known: (d: Exclude<Stays, string>) => string) =>
      stays === "loading" ? "Loading" : stays === "failed" ? "Not loaded" : known(stays);
    return [
      { label: "Length", value: v.length === null ? "Unknown" : `${v.length} m` },
      { label: "Kind", value: v.merchant ? "Merchant" : "Other" },
      { label: period ? `Visits ${period}` : "Visits", value: seen((d) => (d.visits ? String(d.visits) : "None seen")) },
      { label: "Usual stay", value: seen((d) => (d.usual_stay_min === null ? "Unknown" : duration(d.usual_stay_min))) },
    ];
  }
  const way: Fact[] = [{ label: "Speed", value: v.sog === null ? "Unknown" : `${v.sog.toFixed(1)} kn` }];
  if (f) way.unshift({ label: "Distance", value: `${f.distance_nm.toFixed(1)} nm` });
  if (v.status !== "heading_in") return way;
  const cells = etaCells(s, state);
  if (!cells) return [{ label: "ETA", value: "Not predicted" }, ...way];
  const { provided, predicted, late } = cells;
  return [
    { label: "Provided ETA", value: provided.time, note: provided.note },
    {
      label: "Predicted ETA",
      value: `${predicted.time} ${predicted.range}`.trim(),
      note: predicted.note,
      tone: late ? "late" : state === "paused" ? "paused" : undefined,
    },
    ...way,
  ];
}

const DOING: Record<Status, string> = {
  heading_in: "coming in",
  waiting_off_port: "waiting off port",
  leaving: "leaving",
  in_port: "in port",
};

// What the list says when the filters leave no ship to show: under "Coming in" for the first three
// filters, else in place of the list. Null when there is one.
export function emptyText(ships: Ship[], f: LiveFilter, lateKnown: boolean): string | null {
  const show = f.show === "all" ? "heading_in" : f.show;
  if (ships.some((s) => matches(s, f) && inShow(s, show))) return null;
  if (show === "late" && !lateKnown) return "Late ships unknown";
  if (ships.some((s) => inShow(s, show))) {
    return show === "late" || show === "heading_in" ? "No incoming ship matches the filters." : "No ship matches the filters.";
  }
  // Nobody is coming in, but then the list is empty for another reason
  if (f.show === "all" && !ships.some((s) => matches(s, f))) return "No ship matches the filters.";
  return show === "late" ? "No late ships." : `No ships were ${DOING[show]} at this run.`;
}

// In place of the whole list, and as the reason beside the gauge, when the run has no ships.
export function noShipsText(fresh: Freshness["kind"]): string {
  if (fresh === "silent") return "No positions: the live feed is silent.";
  if (fresh === "ships_unknown") return "No positions: the newest ships could not be loaded.";
  return fresh === "no_runs" ? "No positions: no ETA run is stored yet." : "No ships in this run.";
}
