// A fake API for `npm run dev:mock`, until the real one (#12) is ready.
// It answers the same paths the real API will have, from the files in this folder.
// /movements is counted from visits.json, so the chart and the table always agree.
import type { Plugin } from "vite";
// A copy of services/api/src/api/fixtures/forecast_sample.json: the dashboard image is built
// from services/dashboard alone, so the mock can't import from the API's folder.
import forecast from "./forecast.json";
import ports from "./ports.json";
import visits from "./visits.json";

type Visit = (typeof visits)[number];
type Quality = "complete" | "incomplete" | "ambiguous";
type Counts = Record<Quality, number>;

const zero = (): Counts => ({ complete: 0, incomplete: 0, ambiguous: 0 });

// "2026-10-01T06:10:00Z" -> "2026-10-01" (day) or "2026-10-01T06:00:00Z" (hour), in UTC.
function bucketOf(iso: string, bucket: string): string {
  return bucket === "hour" ? `${iso.slice(0, 13)}:00:00Z` : iso.slice(0, 10);
}

// Keeps large ships only for `large=true`, small ones for `large=false`, all without it.
function sizeMatches(v: Visit, large: string | null): boolean {
  return large === null || v.large === (large === "true");
}

// Keeps visits that arrive between `from` and `to`. Either may be missing.
function inRange(v: Visit, from: string | null, to: string | null): boolean {
  const t = Date.parse(v.arrival);
  return (!from || t >= Date.parse(from)) && (!to || t < Date.parse(to));
}

function movements(list: Visit[], bucket: string) {
  const rows = new Map<string, { bucket: string; arrivals: Counts; departures: Counts }>();
  const row = (key: string) => {
    if (!rows.has(key)) rows.set(key, { bucket: key, arrivals: zero(), departures: zero() });
    return rows.get(key)!;
  };
  for (const v of list) {
    const quality = v.quality as Quality;
    row(bucketOf(v.arrival, bucket)).arrivals[quality] += 1;
    if (v.departure) row(bucketOf(v.departure, bucket)).departures[quality] += 1;
  }
  return [...rows.values()].sort((a, b) => a.bucket.localeCompare(b.bucket));
}

export function mockApi(): Plugin {
  return {
    name: "mock-api",
    configureServer(server) {
      server.middlewares.use("/api", (req, res) => {
        // The project has no Node type definitions, so `req.url` is not typed. It is the path
        // after /api, for example "/visits?quality=complete".
        const path = (req as { url?: string }).url ?? "/";
        const url = new URL(path, "http://mock");
        const q = url.searchParams;
        const from = q.get("from");
        const to = q.get("to");
        let body: unknown;

        if (url.pathname === "/ports") {
          body = ports;
        } else if (url.pathname === "/forecast") {
          // the API's own sample, shaped like the rows: the API sorts and groups them
          body = {
            port: forecast.port,
            ...forecast.horizons[0],
            horizons: forecast.horizons,
            ships: [...forecast.ships].sort((a, b) => b.p_arrive_24h - a.p_arrive_24h),
            weather: forecast.weather,
            weather_issued_at: forecast.weather[0]?.issued_at ?? null,
            weather_limits: forecast.weather[0]
              ? { gust_kn: forecast.weather[0].gust_limit_kn, wave_m: forecast.weather[0].wave_limit_m }
              : null,
          };
        } else if (url.pathname === "/visits") {
          body = visits.filter(
            (v) =>
              inRange(v, from, to) &&
              sizeMatches(v, q.get("large")) &&
              (!q.get("quality") || v.quality === q.get("quality")) &&
              (!q.get("ship_type") || v.ship_type === q.get("ship_type")),
          );
        } else if (url.pathname === "/movements") {
          body = movements(
            visits.filter((v) => inRange(v, from, to) && sizeMatches(v, q.get("large"))),
            q.get("bucket") ?? "day",
          );
        } else {
          const stays = url.pathname.match(/^\/vessels\/(\d+)\/stays$/);
          if (stays) {
            body = visits
              .filter((v) => v.mmsi === Number(stays[1]) && inRange(v, from, to))
              .sort((a, b) => b.arrival.localeCompare(a.arrival));
          }
        }

        res.setHeader("Content-Type", "application/json");
        if (body === undefined) {
          res.statusCode = 404;
          res.end(JSON.stringify({ detail: `mock has no ${url.pathname}` }));
        } else {
          res.end(JSON.stringify(body));
        }
      });
    },
  };
}
