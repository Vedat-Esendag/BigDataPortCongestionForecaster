// Which ships coming in are late, and what the gauge says about them, as pure functions
// (late.test.ts). The limits are in settings.ts.

import type { ForecastVessel } from "../api.ts";
import { GAUGE, LATE_MIN, ON_TIME_MIN, OUT_OF_DATE_MIN } from "../settings.ts";
import { plural, shortDuration } from "../time.ts";

// Our ETA against the ship's own. The last three can't be judged: the ship's own ETA is too far
// away to be true, the ship sent none, or we have none.
export type Verdict = "late" | "later" | "on_time" | "early" | "out_of_date" | "no_eta" | "not_predicted";

export interface Judged {
  verdict: Verdict;
  // Our ETA minus the ship's own, in whole minutes between the two times the page shows
  gap: number | null;
}

const minute = (iso: string) => Math.floor(Date.parse(iso) / 60_000);

export function judge(f: Pick<ForecastVessel, "eta" | "crew_eta"> | null | undefined): Judged {
  if (!f?.eta) return { verdict: "not_predicted", gap: null };
  if (!f.crew_eta) return { verdict: "no_eta", gap: null };
  const gap = minute(f.eta) - minute(f.crew_eta);
  if (Math.abs(gap) > OUT_OF_DATE_MIN) return { verdict: "out_of_date", gap };
  if (Math.abs(gap) < ON_TIME_MIN) return { verdict: "on_time", gap };
  if (gap < 0) return { verdict: "early", gap };
  return { verdict: gap > LATE_MIN ? "late" : "later", gap };
}

// "5 h 31 late", "9 min later", "2 h 07 early", "on time"; empty for a ship that can't be judged.
export function gapText({ verdict, gap }: Judged): string {
  if (verdict === "on_time") return "on time";
  if (gap === null || verdict === "out_of_date") return "";
  return `${shortDuration(Math.abs(gap))} ${verdict}`;
}

// What the page knows of the ETAs of the run it shows. Only current ones are judged: paused ones are
// from an old run or from old positions.
export type EtaState = "current" | "paused" | "loading" | "failed" | "no_ships";

// ---- the gauge: how many merchant ships are late

export type GaugeLimits = typeof GAUGE;
export type Level = "green" | "yellow" | "red";

export interface Gauge {
  // Null when it is not known: the ships that can't be judged could change the colour
  level: Level | null;
  late: number;
  smallerLate: number;
  // Merchant ships coming in that can't be judged, by reason
  unjudged: { no_eta: number; out_of_date: number; not_predicted: number };
}

export function levelOf(late: number, limits: GaugeLimits = GAUGE): Level {
  if (late >= limits.red) return "red";
  return late >= limits.yellow ? "yellow" : "green";
}

// `ships`: every ship coming in, whatever the page's filters show.
export function gauge(ships: { merchant: boolean; verdict: Verdict }[], limits: GaugeLimits = GAUGE): Gauge {
  const count = (verdict: Verdict, merchant = true) =>
    ships.filter((s) => s.verdict === verdict && s.merchant === merchant).length;
  const late = count("late");
  const unjudged = {
    no_eta: count("no_eta"),
    out_of_date: count("out_of_date"),
    not_predicted: count("not_predicted"),
  };
  // The colour as it is, and as it would be if every ship that can't be judged were late too
  const level = levelOf(late, limits);
  const atMost = levelOf(late + unjudged.no_eta + unjudged.out_of_date + unjudged.not_predicted, limits);
  return { level: level === atMost ? level : null, late, smallerLate: count("late", false), unjudged };
}

// "1 incoming merchant ship can't be judged: no ETA sent."
export function unjudgedText({ unjudged }: Gauge): string | null {
  const { no_eta, out_of_date, not_predicted } = unjudged;
  const n = no_eta + out_of_date + not_predicted;
  if (!n) return null;
  const are = (k: number) => (k === 1 ? "is" : "are");
  const why =
    n === 1
      ? no_eta ? "no ETA sent" : out_of_date ? "its ETA is out of date" : "not predicted"
      : [
          no_eta && `${no_eta} sent no ETA`,
          out_of_date && `${out_of_date} ${are(out_of_date)} out of date`,
          not_predicted && `${not_predicted} ${are(not_predicted)} not predicted`,
        ].filter(Boolean).join(", ");
  return `${plural(n, "incoming merchant ship")} can't be judged: ${why}.`;
}

export function smallerText({ smallerLate }: Gauge): string | null {
  return smallerLate ? `+ ${plural(smallerLate, "smaller ship")} late` : null;
}

export function fineText({ yellow, red }: GaugeLimits = GAUGE): string {
  return `${yellow > 1 ? `Up to ${yellow - 1}` : "0"} is fine, ${red} or more is serious.`;
}

const ACTION: Record<Level, string> = {
  green: "Normal crew is enough",
  yellow: "Get extra people ready",
  red: "Call in more people",
};

export interface GaugeText {
  // The colour of the dial, null for grey
  level: Level | null;
  title: string;
  action: string;
  note: string;
}

// The words beside the dial. While it is grey they never give a number of late merchant ships.
// `noShips`: why the run has no ships.
export function gaugeText(state: EtaState, g: Gauge, noShips: string, limits: GaugeLimits = GAUGE): GaugeText {
  const unknown = (note: string) => ({ level: null, title: "Late ships unknown", action: "", note });
  if (state === "loading") return { ...unknown(""), title: "Loading the ETAs" };
  if (state === "paused") return unknown("The ETAs are paused.");
  if (state === "failed") return unknown("The ETAs could not be loaded.");
  if (state === "no_ships") return unknown(noShips);
  const smaller = g.smallerLate ? `${smallerText(g)}.` : null;
  const note = (...parts: (string | null)[]) => parts.filter(Boolean).join(" ");
  if (!g.level) return unknown(note(unjudgedText(g), smaller));
  return {
    level: g.level,
    title: `${plural(g.late, "merchant ship")} late`,
    action: ACTION[g.level],
    note: note(smaller, fineText(limits), unjudgedText(g)),
  };
}

// The dial runs from 0 to a little past red. A colour starts half a ship before its limit, so the
// needle always points into the colour of its number.
export function dial({ yellow, red }: GaugeLimits = GAUGE) {
  const top = red + 2;
  const arcs: { level: Level; from: number; to: number }[] = [
    { level: "green", from: 0, to: yellow - 0.5 },
    { level: "yellow", from: yellow - 0.5, to: red - 0.5 },
    { level: "red", from: red - 0.5, to: top },
  ];
  return { top, arcs };
}

// Where the needle points: at the number of late ships, but not flat on either end of the dial.
export function needle(late: number, limits: GaugeLimits = GAUGE): number {
  return Math.min(Math.max(late, 0.25), dial(limits).top - 0.25);
}
