// Fields used from GET /forecast (api.models.ShipForecast).
export interface Forecast {
  mmsi: number;
  name: string | null;
  large: boolean | null;
  status: "heading_in" | "waiting_off_port" | "leaving";
  eta: string | null;
  typical_error_min: number | null;
  scored_at: string;
  model_version: string;
}

export function arrivals(rows: Forecast[], merchantOnly: boolean) {
  return rows
    .filter((row): row is Forecast & { eta: string } =>
      row.status === "heading_in" && row.eta !== null &&
      Number.isFinite(Date.parse(row.eta)) && (!merchantOnly || row.large === true))
    .sort((a, b) => Date.parse(a.eta) - Date.parse(b.eta));
}

export function utc(ms: number) {
  return new Date(ms).toISOString().slice(5, 16).replace("T", " ");
}

export function typicalRange(eta: string, minutes: number | null) {
  if (minutes === null || !Number.isFinite(minutes) || minutes < 0) return "Unavailable";
  const center = Date.parse(eta);
  const offset = minutes * 60_000;
  const start = utc(center - offset);
  const end = utc(center + offset);
  return start + " – " + (start.slice(0, 5) === end.slice(0, 5) ? end.slice(6) : end);
}
