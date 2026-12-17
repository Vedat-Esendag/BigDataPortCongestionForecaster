// The Vessels page: search, sort and the split by group, as pure functions (vessels.test.ts).

import type { VesselSummary } from "../api.ts";

export type SortKey =
  | "name"
  | "flag"
  | "length"
  | "visits"
  | "usual_stay_min"
  | "time_in_port_min"
  | "last_arrival";

export function search(list: VesselSummary[], q: string): VesselSummary[] {
  const t = q.trim().toLowerCase();
  if (!t) return list;
  return list.filter(
    (v) =>
      (v.name ?? "").toLowerCase().includes(t) ||
      String(v.mmsi).includes(t) ||
      (v.imo ?? "").includes(t),
  );
}

// Missing values sort last in both directions.
export function sortVessels(list: VesselSummary[], key: SortKey, ascending: boolean): VesselSummary[] {
  const value = (v: VesselSummary): string | number | null => {
    const x = v[key];
    return x === undefined ? null : (x as string | number | null);
  };
  return [...list].sort((a, b) => {
    const x = value(a);
    const y = value(b);
    if (x === null && y === null) return a.mmsi - b.mmsi;
    if (x === null) return 1;
    if (y === null) return -1;
    const c = typeof x === "number" && typeof y === "number" ? x - y : String(x).localeCompare(String(y));
    return (ascending ? c : -c) || a.mmsi - b.mmsi;
  });
}

export interface GroupSplit {
  group: string;
  vessels: number;
  visits: number;
}

export function splitByGroup(list: VesselSummary[]): GroupSplit[] {
  const out: Record<string, GroupSplit> = {};
  for (const v of list) {
    const g = (out[v.group] ??= { group: v.group, vessels: 0, visits: 0 });
    g.vessels += 1;
    g.visits += v.visits;
  }
  return Object.values(out);
}
