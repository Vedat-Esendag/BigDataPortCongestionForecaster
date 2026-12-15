export interface Horizon {
  hours: number;
  arrivals: number;
  expected: number | null;
  no_departures: number;
}
export interface Snapshot {
  in_port: number;
  observed: number;
  stationary: number;
  outside_berth: number;
  sample: number;
  // stays still running when the data ends (counted as "at least this long")
  open?: number;
  // ships in port of a type with no stay history, assumed to stay
  unmodelled?: number;
  horizons: Horizon[];
}
export interface Plan {
  source: "fixture" | "cassandra" | "mock";
  state: "live" | "offline" | "replay" | "stale" | "missing" | "incomplete";
  history?: string;
  schedule?: string;
  checked: string;
  scored?: string;
  ais?: string;
  as_of?: string;
  projection?: Snapshot;
  pipeline?: { state: string; at?: string; stages?: Record<string, string> };
}
export interface Accuracy {
  checked: string;
  // the latest complete calls looked at; evaluated: those that a scoring run came before
  considered?: number;
  evaluated: number;
  matched: number;
  models: string[];
  mae: number | null;
  bias: number | null;
  last_arrival: string | null;
}

export function usable(plan: Plan, now: number): boolean {
  if (plan.source === "fixture") return plan.state === "replay";
  return plan.source === "cassandra" && plan.state === "live" &&
    [plan.scored, plan.ais, plan.checked].every(value => {
      const age = now - Date.parse(value ?? "");
      return age >= -60_000 && age <= 30 * 60_000;
    });
}

export function pressure(snapshot: Snapshot, capacity: number, threshold: number) {
  if (!Number.isInteger(capacity) || capacity < 1 ||
      !Number.isInteger(threshold) || threshold < 1 || threshold > 100) return null;
  const exceeds = (count: number) => count * 100 >= threshold * capacity;
  const first = snapshot.horizons.find(h => h.expected !== null && exceeds(h.expected));
  return {
    free: capacity - snapshot.in_port,
    current: exceeds(snapshot.in_port),
    hours: first?.hours,
  };
}
