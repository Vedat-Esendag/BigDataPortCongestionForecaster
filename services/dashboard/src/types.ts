// Mirrors services/api/src/api/models.py. Keep the two in step.

/** How far a visit can be trusted. The rules are in issue #20 and docs/spark-milestones.md. */
export type Quality = "complete" | "incomplete" | "ambiguous";

export const QUALITIES: Quality[] = ["complete", "incomplete", "ambiguous"];

/** One stay of one ship in the harbour: a row of the visits table (#20), from GET /visits. */
export interface Visit {
  port: string;
  /** `<mmsi>-<arrival>`, stable across reruns. */
  visit_id: string;
  mmsi: number;
  name: string | null;
  ship_type: string;
  length: number | null;
  large: boolean;
  /** ISO 8601, UTC. */
  arrival: string;
  /** Empty when the ship was never seen leaving. */
  departure: string | null;
  stay_min: number | null;
  quality: Quality;
  quality_reason: string | null;
  messages: number;
  max_gap_min: number;
  block: number;
  month: string;
}

export type QualityCounts = Record<Quality, number>;

/** Arrivals and departures in one day or hour, counted per quality value. From GET /movements. */
export interface MovementBucket {
  /** "2026-10-01" for a day, "2026-10-01T06:00:00Z" for an hour. */
  bucket: string;
  arrivals: QualityCounts;
  departures: QualityCounts;
}

export interface PortInfo {
  id: string;
  name: string;
  country: string;
  center: { lat: number; lon: number };
  bbox: { min_lat: number; min_lon: number; max_lat: number; max_lon: number };
  /** Polygons are [lon, lat] pairs, closed. */
  approach_zone: number[][];
  anchorage: number[][];
  berth_area: number[][];
}

export interface Ship {
  mmsi: number;
  port: string;
  broadcast_eta: string | null;
  predicted_eta: string;
  eta_lower: string;
  eta_upper: string;
  model_version: string;
  reason_codes: string[];
  lat: number | null;
  lon: number | null;
  event_time: string;
  /** When Spark produced this prediction: use it to show how old the numbers are. */
  processing_time?: string | null;
}

export interface OutlookSlot {
  slot_start: string;
  slot_end: string;
  expected_arrivals: number;
  late_count: number;
  bunching_flag: boolean;
  expected_waiting_ships: number;
  computed_at: string;
}

export interface Outlook {
  port: string;
  slots: OutlookSlot[];
}

/**
 * Messages pushed over /ws (services/api/src/api/routes/ws.py). Until the client sends
 * {"type": "subscribe", "port": "<id>"}, it receives changes for every port.
 */
export type LiveMessage =
  | { type: "hello"; ports: string[] }
  | { type: "ship"; ship: Ship }
  | { type: "outlook"; port: string; slot: OutlookSlot }
  | { type: "subscribed"; port: string | null }
  | { type: "error"; detail: string };
