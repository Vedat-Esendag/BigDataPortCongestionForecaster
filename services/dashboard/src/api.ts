// The API's answers, as services/api/src/api/models.py defines them. Keep the two in step.
// Times are UTC ISO text; the page shows them in Danish time (time.ts).

export type Status = "heading_in" | "waiting_off_port" | "leaving" | "in_port";
export type Quality = "complete" | "incomplete" | "ambiguous";

// The group of a vessel (config/dashboard.yaml): served by the API, never computed here.
export interface GroupFields {
  group: string;
  merchant: boolean;
  profiled: boolean;
}

export interface LiveVessel extends GroupFields {
  port: string;
  scored_at: string;
  mmsi: number;
  name: string | null;
  ship_type: string | null;
  lat: number;
  lon: number;
  sog: number | null;
  cog: number | null;
  position_ts: string;
  status: Status;
  length: number | null;
  width: number | null;
  flag: string | null;
  imo: string | null;
}

export interface ForecastVessel extends GroupFields {
  port: string;
  scored_at: string;
  data_until: string | null;
  model_version: string;
  mmsi: number;
  name: string | null;
  ship_type: string | null;
  destination: string | null;
  position_ts: string;
  lat: number;
  lon: number;
  sog: number | null;
  cog: number | null;
  distance_nm: number;
  closing_speed_kn: number | null;
  status: Exclude<Status, "in_port">;
  eta: string | null;
  minutes_to_arrival: number | null;
  method: "distance_speed" | "model" | null;
  crew_eta: string | null;
  range_min: number | null;
  length: number | null;
  flag: string | null;
}

export interface RunInfo {
  port: string;
  scored_at: string;
  data_until: string | null;
  ships: number;
  heading_in: number;
  waiting_off_port: number;
  leaving: number;
  model_version: string;
}

export interface Visit extends GroupFields {
  port: string;
  visit_id: string;
  mmsi: number;
  name: string | null;
  ship_type: string;
  length: number | null;
  large: boolean;
  arrival: string;
  departure: string | null;
  stay_min: number | null;
  quality: Quality;
  quality_reason: string | null;
  messages: number;
  max_gap_min: number;
  block: number;
  month: string;
  known_arrival: boolean;
}

export interface StripItem {
  visit_id: string;
  arrival: string;
  departure: string | null;
  stay_min: number | null;
  quality: Quality;
}

export interface VesselSummary extends GroupFields {
  mmsi: number;
  name: string | null;
  ship_type: string | null;
  length: number | null;
  flag: string | null;
  imo: string | null;
  visits: number;
  complete_visits: number;
  usual_stay_min: number | null;
  longest_stay_min: number | null;
  time_in_port_min: number | null;
  first_arrival: string | null;
  last_arrival: string | null;
  strip: StripItem[];
}

export interface VesselProfile {
  mmsi: number;
  name: string | null;
  imo: string | null;
  ship_type: string | null;
  length: number | null;
  width: number | null;
  draught_min: number | null;
  draught_max: number | null;
  destinations: string[] | null;
  flag: string;
  first_seen: string;
  last_seen: string;
  vessel_group: string;
  sources: string;
}

export interface VesselDetail extends VesselSummary {
  profile: VesselProfile | null;
  same_type: {
    ship_type: string;
    vessels: number;
    usual_stay_min: number | null;
    length_m: number | null;
    visits: number | null;
  } | null;
  live: LiveVessel | null;
}

export interface VesselEta {
  scored_at: string;
  position_ts: string;
  distance_nm: number | null;
  sog: number | null;
  eta: string;
  minutes_to_arrival: number;
  method: string | null;
  range_min: number | null;
  crew_eta: string | null;
  checked: boolean;
  arrival: string | null;
  error_min: number | null;
  interrupted: boolean | null;
  inside_range: boolean | null;
}

export interface VesselEtaHistory {
  mmsi: number;
  checked_until: string | null;
  rows: VesselEta[];
}

export interface StatDocument<T> {
  name: string;
  updated_at: string;
  data: T;
}

// ---- the stats documents (spark/jobs/build_dashboard_stats.py)

export interface Cell {
  n: number;
  arrivals: number;
  ships: number;
  median: number;
  median_lo: number;
  median_hi: number;
}

export interface EtaTest {
  model: string;
  created: string;
  cutoff_min: number;
  test: { snapshots: number; arrivals: number; ships: number; first_arrival: string; last_arrival: string };
  trained_on: { arrivals: number; ships: number; first_arrival: string; last_arrival: string };
  bands: Array<{ band: string; hybrid: Cell; model: Cell; distance_speed: Cell; crew_eta: Cell }>;
  crew_bands: Array<{ band: string; hybrid: Cell; model: Cell; distance_speed: Cell; crew_eta: Cell }>;
}

export interface Figures {
  n: number;
  vessels: number;
  median_error_min: number | null;
  median_abs_error_min: number | null;
  p70_abs_error_min: number | null;
  p90_abs_error_min: number | null;
  with_range: number;
  inside_range: number;
}

export interface LiveCheckRow {
  scored_at: string;
  mmsi: number;
  name: string | null;
  ship_type: string | null;
  eta: string;
  minutes_to_arrival: number;
  lead: "under_30" | "30_120" | "over_120";
  method: string | null;
  range_min: number | null;
  arrival: string | null;
  error_min: number | null;
  interrupted: boolean | null;
  inside_range: boolean | null;
}

export interface Bin {
  lo: number | null;
  hi: number | null;
  n: number;
  interrupted: number;
  rows: number[];
}

export interface EtaLive {
  summary: {
    range: { minutes: number; method: string; max_lead_min: number };
    first_run: string | null;
    predictions: number;
    no_arrival_yet: number;
    interrupted: number;
    methods: { distance_speed: number; model: number };
    all: Figures;
    clean: Figures;
    by_lead: Record<"under_30" | "30_120" | "over_120", Figures>;
    coverage: Array<{ minutes: number; n: number; inside: number }>;
    histogram: Bin[];
  };
  rows: LiveCheckRow[];
}

export interface CrewFigures {
  key?: string;
  arrivals: number;
  median_min: number | null;
  within_1h: number;
  before_over_1h: number;
  after_over_1h: number;
  within_1h_pct: number | null;
  crew_eta_already_past: number;
}

export interface CrewEta {
  source: string;
  first_arrival: string | null;
  last_arrival: string | null;
  all: CrewFigures;
  by_merchant: CrewFigures[];
  by_group: CrewFigures[];
  by_type: CrewFigures[];
  by_month: CrewFigures[];
}

export interface Size {
  bytes: number;
  files: number;
}

export interface Pipeline {
  kafka_last_24h: Record<string, number | null> | string;
  lake: {
    zones: Record<string, Size | null>;
    datasets: Record<string, Size | null>;
    models: Size | null;
  };
  cassandra: {
    eta_runs: number;
    first_run: string | null;
    last_run: string | null;
    live_positions: number;
    eta_predictions: number;
    visits: number;
    vessel_profiles: number;
  };
}

export interface QualityStats {
  profiles: number;
  fill_pct: Record<string, number>;
  by_group: Record<string, number>;
  by_source: Record<string, number>;
  sar_aircraft: number;
  classified_by_hand?: Array<{ mmsi: number; name: string; group: string; reason: string }>;
}
