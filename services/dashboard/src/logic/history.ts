// The History page's figures from the visit rows of /visits, as pure functions (history.test.ts).
// Days, weekdays and hours are Danish. Arrival charts use known arrivals only.

import type { Visit } from "../api.ts";
import { dateKey, day as dayLabel, hour, weekday } from "../time.ts";

export interface Period {
  id: string;
  label: string;
  // Danish dates, inclusive
  from: string;
  to: string;
}

const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
const MONTH_NAMES = [
  "January", "February", "March", "April", "May", "June", "July", "August", "September",
  "October", "November", "December",
];

function addDays(key: string, n: number): string {
  const t = Date.parse(key + "T12:00:00Z") + n * 86_400_000;
  return new Date(t).toISOString().slice(0, 10);
}

// The presets, ending on the day of the last arrival in the data (DMA comes days late).
export function periods(visits: Visit[]): Period[] {
  if (!visits.length) return [];
  const first = dateKey(visits[0].arrival);
  const last = dateKey(visits[visits.length - 1].arrival);
  const out: Period[] = [
    { id: "all", label: `Since ${dayLabel(visits[0].arrival)}`, from: first, to: last },
    { id: "30d", label: "Last 30 days", from: addDays(last, -29), to: last },
    { id: "14d", label: "Last 14 days", from: addDays(last, -13), to: last },
  ];
  const months = [...new Set(visits.map((v) => dateKey(v.arrival).slice(0, 7)))].sort();
  for (const m of months) {
    const [y, mo] = m.split("-").map(Number);
    const end = new Date(Date.UTC(y, mo, 0)).toISOString().slice(0, 10);
    out.push({
      id: m,
      label: MONTH_NAMES[mo - 1],
      from: `${m}-01`,
      to: end < last ? end : last,
    });
  }
  return out;
}

export function inPeriod(visits: Visit[], p: Period): Visit[] {
  return visits.filter((v) => {
    const k = dateKey(v.arrival);
    return k >= p.from && k <= p.to;
  });
}

export function inGroup(visits: Visit[], group: string): Visit[] {
  return group === "all" ? visits : visits.filter((v) => v.group === group);
}

export function median(values: number[]): number | null {
  if (!values.length) return null;
  const s = [...values].sort((a, b) => a - b);
  const m = Math.floor(s.length / 2);
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
}

export interface Cards {
  arrivals: number;
  vessels: number;
  usualStayMin: number | null;
  completeStays: number;
  busiestDay: { date: string; n: number } | null;
}

// arrivals: known arrivals; vessels: every vessel with a visit in the period; usual stay: the
// median of complete stays; busiest day: the most known arrivals in one Danish day.
export function cards(visits: Visit[]): Cards {
  const known = visits.filter((v) => v.known_arrival);
  const stays = visits.filter((v) => v.quality === "complete" && v.stay_min !== null);
  const days = perDayCounts(known);
  let busiest: { date: string; n: number } | null = null;
  for (const [date, n] of Object.entries(days)) {
    if (!busiest || n > busiest.n || (n === busiest.n && date < busiest.date)) busiest = { date, n };
  }
  return {
    arrivals: known.length,
    vessels: new Set(visits.map((v) => v.mmsi)).size,
    usualStayMin: median(stays.map((v) => v.stay_min as number)),
    completeStays: stays.length,
    busiestDay: busiest,
  };
}

function perDayCounts(visits: Visit[]): Record<string, number> {
  const out: Record<string, number> = {};
  for (const v of visits) {
    const k = dateKey(v.arrival);
    out[k] = (out[k] ?? 0) + 1;
  }
  return out;
}

// Known arrivals per Danish day of the period, days with none included as 0.
export function arrivalsPerDay(visits: Visit[], p: Period): Array<{ date: string; n: number }> {
  const counts = perDayCounts(visits.filter((v) => v.known_arrival));
  const out = [];
  for (let k = p.from; k <= p.to; k = addDays(k, 1)) out.push({ date: k, n: counts[k] ?? 0 });
  return out;
}

export const BLOCKS = ["00 to 04", "04 to 08", "08 to 12", "12 to 16", "16 to 20", "20 to 24"];

// Known arrivals per weekday (rows, Monday first) and 4-hour block (columns).
export function heatmap(visits: Visit[]): number[][] {
  const cells = Array.from({ length: 7 }, () => new Array(6).fill(0));
  for (const v of visits) {
    if (!v.known_arrival) continue;
    cells[weekday(v.arrival)][Math.floor(hour(v.arrival) / 4)] += 1;
  }
  return cells;
}

export function inCell(visits: Visit[], wd: number, block: number): Visit[] {
  return visits.filter(
    (v) => v.known_arrival && weekday(v.arrival) === wd && Math.floor(hour(v.arrival) / 4) === block,
  );
}

export const STAY_BINS: Array<{ label: string; lo: number; hi: number }> = [
  { label: "Under 2 h", lo: 0, hi: 120 },
  { label: "2 to 6 h", lo: 120, hi: 360 },
  { label: "6 to 12 h", lo: 360, hi: 720 },
  { label: "12 to 24 h", lo: 720, hi: 1440 },
  { label: "1 to 2 days", lo: 1440, hi: 2880 },
  { label: "2 to 4 days", lo: 2880, hi: 5760 },
  { label: "4 days or more", lo: 5760, hi: Infinity },
];

// Complete stays only, per length bin.
export function stayBins(visits: Visit[]): Array<{ label: string; visits: Visit[] }> {
  const complete = visits.filter((v) => v.quality === "complete" && v.stay_min !== null);
  return STAY_BINS.map((b) => ({
    label: b.label,
    visits: complete.filter((v) => (v.stay_min as number) >= b.lo && (v.stay_min as number) < b.hi),
  }));
}

// Visits per group (every group, whatever the group filter).
export function visitsByGroup(visits: Visit[]): Record<string, Visit[]> {
  const out: Record<string, Visit[]> = {};
  for (const v of visits) (out[v.group] ??= []).push(v);
  return out;
}

export interface DayBar {
  visit: Visit;
  // Minutes from the start of the Danish day, clipped to 0 and 1440
  start: number;
  end: number;
  // Arrived before this day / still there after it / end unknown
  before: boolean;
  after: boolean;
  open: boolean;
}

// Who was in port on a Danish day: every visit that overlaps it. A visit without a departure is
// drawn to its last known moment only if it arrived that day (else it is open-ended).
export function inPortOnDay(visits: Visit[], date: string): DayBar[] {
  const startMs = dayStartMs(date);
  const endMs = dayStartMs(addDays(date, 1));
  const out: DayBar[] = [];
  for (const v of visits) {
    const a = Date.parse(v.arrival);
    const d = v.departure ? Date.parse(v.departure) : null;
    if (a >= endMs || (d !== null && d < startMs)) continue;
    if (d === null && dateKey(v.arrival) !== date) continue;
    const s = Math.max(0, (a - startMs) / 60_000);
    const e = d === null ? 1440 : Math.min(1440, (d - startMs) / 60_000);
    out.push({ visit: v, start: s, end: Math.max(e, s + 5), before: a < startMs, after: d === null || d > endMs, open: d === null });
  }
  return out.sort((x, y) => x.start - y.start || (x.visit.name ?? "").localeCompare(y.visit.name ?? ""));
}

// The UTC ms of 00:00 Danish time on a Danish date.
export function dayStartMs(date: string): number {
  // Danish time is UTC+1 in winter and UTC+2 in summer: try both and keep the one that maps back.
  for (const offset of [1, 2]) {
    const t = Date.parse(`${date}T00:00:00Z`) - offset * 3_600_000;
    if (dateKey(t) === date && hour(t) === 0) return t;
  }
  return Date.parse(`${date}T00:00:00Z`);
}

export function monthShort(date: string): string {
  return `${Number(date.slice(8, 10))} ${MONTHS[Number(date.slice(5, 7)) - 1]}`;
}
