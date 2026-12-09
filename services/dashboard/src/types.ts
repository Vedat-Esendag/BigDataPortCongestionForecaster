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


/** Expected arrivals in the next `horizon_h` hours and ships in port then. From GET /forecast. */
export interface HorizonForecast {
  horizon_h: number;
  arrivals: number;
  large_arrivals: number;
  in_port: number | null;
  large_in_port: number | null;
}

/** One ship in view at the forecast hour, with its chances of arriving and its ETA. */
export interface ShipForecast {
  mmsi: number;
  name: string | null;
  ship_type: string | null;
  large: boolean | null;
  lat: number;
  lon: number;
  sog: number | null;
  distance_nm: number | null;
  /** esbjerg, offshore, elsewhere or none: what the crew typed as destination. */
  destination: string | null;
  p_arrive_6h: number | null;
  p_arrive_12h: number | null;
  p_arrive_24h: number | null;
  eta: string | null;
  eta_lower: string | null;
  eta_upper: string | null;
}

/** One hour of the weather outlook (Open-Meteo's forecast), with whether it reaches the limits. */
export interface WeatherHour {
  hour: string;
  wind_speed_kn: number | null;
  wind_gust_kn: number | null;
  wind_dir_deg: number | null;
  wave_height_m: number | null;
  wave_period_s: number | null;
  gust_over: boolean | null;
  wave_over: boolean | null;
}

/** Gusts that stop cranes and waves that stop crew boats (config/thresholds.yaml). */
export interface WeatherLimits {
  gust_kn: number;
  wave_m: number;
}

/** The newest live forecast (spark/jobs/score_live.py), from GET /forecast. */
export interface PortForecast {
  port: string;
  forecast_ts: string;
  in_port_now: number;
  large_in_port_now: number;
  ships_in_view: number;
  level: number | null;
  eta_version: string | null;
  congestion_version: string | null;
  horizons: HorizonForecast[];
  /** Most likely to arrive first. */
  ships: ShipForecast[];
  /** The next 48 hours, oldest first; empty without a recorded weather forecast. */
  weather?: WeatherHour[];
  weather_issued_at?: string | null;
  weather_limits?: WeatherLimits | null;
}
