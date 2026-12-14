// Fields of GET /live (api.models.LivePosition, #81): each ship's last live position in the port
// box, as of the newest scoring run.
export interface LivePosition {
  mmsi: number;
  name: string | null;
  ship_type: string | null;
  lat: number;
  lon: number;
  sog: number | null;
  cog: number | null;
  position_ts: string;
  status: "heading_in" | "waiting_off_port" | "leaving" | "in_port";
  scored_at: string;
}

// A ship is drawn while its position is at most this old (#81: old positions are not shown).
export const MAX_AGE_MIN = 30;

// The positions to draw at `now`: a valid time no older than MAX_AGE_MIN, and a valid place.
export function currentPositions(rows: LivePosition[], now: number, maxAgeMin = MAX_AGE_MIN) {
  return rows.filter((row) => {
    const ms = Date.parse(row.position_ts);
    return (
      Number.isFinite(ms) &&
      ms <= now &&
      now - ms <= maxAgeMin * 60_000 &&
      Number.isFinite(row.lat) &&
      Number.isFinite(row.lon)
    );
  });
}

// GeoJSON points for the map layer, one per ship, with what a popup or a style might need.
export function shipCollection(rows: LivePosition[]) {
  return {
    type: "FeatureCollection" as const,
    features: rows.map((row) => ({
      type: "Feature" as const,
      properties: {
        mmsi: row.mmsi,
        name: row.name ?? "",
        ship_type: row.ship_type ?? "",
        status: row.status,
        sog: row.sog,
        cog: row.cog,
        position_ts: row.position_ts,
      },
      geometry: { type: "Point" as const, coordinates: [row.lon, row.lat] },
    })),
  };
}
