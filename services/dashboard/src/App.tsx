import { useEffect, useMemo, useState } from "react";
import { ForecastPanel } from "./components/ForecastPanel";
import { MovementsChart, type Bucket } from "./components/MovementsChart";
import { PortMap } from "./components/PortMap";
import { StaysTable } from "./components/StaysTable";
import type { MovementBucket, PortForecast, PortInfo, Visit } from "./types";

async function getJson<T>(path: string): Promise<T> {
  const response = await fetch(`/api${path}`);
  if (!response.ok) throw new Error(`${path}: HTTP ${response.status}`);
  return (await response.json()) as T;
}

// `large=true` asks the API for merchant calls only (Cargo, Tanker, or 90 m and up); most visits
// are harbour craft such as pilots, tugs and ferries.
function withLarge(path: string, merchantOnly: boolean): string {
  if (!merchantOnly) return path;
  return `${path}${path.includes("?") ? "&" : "?"}large=true`;
}

// An MMSI always has 9 digits. Shorter input filters the loaded visits as you type.
const FULL_MMSI = /^\d{9}$/;

export default function App() {
  const [ports, setPorts] = useState<PortInfo[]>([]);
  const [portId, setPortId] = useState<string | null>(null);
  const [bucket, setBucket] = useState<Bucket>("day");
  // On by default: the customer is a port planner, and most visits are harbour craft.
  const [merchantOnly, setMerchantOnly] = useState(true);
  const [movements, setMovements] = useState<MovementBucket[]>([]);
  const [visits, setVisits] = useState<Visit[]>([]);
  const [mmsi, setMmsi] = useState("");
  const [stays, setStays] = useState<Visit[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [forecast, setForecast] = useState<PortForecast | null>(null);

  // The first configured port is the default, so the map starts there.
  useEffect(() => {
    getJson<PortInfo[]>("/ports")
      .then((list) => {
        setPorts(list);
        setPortId(list[0]?.id ?? null);
      })
      .catch((e: Error) => setError(e.message));
  }, []);

  // Arrivals and departures for the chart, again whenever the bucket size or the filter changes.
  useEffect(() => {
    getJson<MovementBucket[]>(withLarge(`/movements?bucket=${bucket}`, merchantOnly))
      .then(setMovements)
      .catch((e: Error) => setError(e.message));
  }, [bucket, merchantOnly]);

  useEffect(() => {
    getJson<Visit[]>(withLarge("/visits", merchantOnly))
      .then((list) => {
        setVisits(list);
        setError(null);
      })
      .catch((e: Error) => setError(e.message));
  }, [merchantOnly]);

  // The live forecast, refreshed every 5 minutes (it is computed once an hour). No forecast yet
  // (404) or none reachable just hides the panel: the history views work without it.
  useEffect(() => {
    if (!portId) return;
    const load = () =>
      getJson<PortForecast>(`/forecast?port=${portId}`)
        .then(setForecast)
        .catch(() => setForecast(null));
    load();
    const timer = setInterval(load, 5 * 60 * 1000);
    return () => clearInterval(timer);
  }, [portId]);

  // A full MMSI asks the API for that vessel's stays, newest first.
  useEffect(() => {
    if (!FULL_MMSI.test(mmsi)) {
      setStays(null);
      return;
    }
    let current = true; // ignore a late answer for an MMSI that is no longer typed
    getJson<Visit[]>(`/vessels/${mmsi}/stays`)
      .then((list) => current && setStays(list))
      .catch((e: Error) => setError(e.message));
    return () => {
      current = false;
    };
  }, [mmsi]);

  const port = useMemo(() => ports.find((p) => p.id === portId) ?? null, [ports, portId]);
  // One vessel's stays come from their own endpoint, which has no large filter, so filter here.
  const shown = useMemo(
    () =>
      stays?.filter((v) => !merchantOnly || v.large) ??
      visits.filter((v) => String(v.mmsi).startsWith(mmsi)),
    [stays, visits, mmsi, merchantOnly],
  );

  return (
    <div className="app">
      <header>
        <h1>Port Analysis Tool</h1>
        <label>
          Port{" "}
          <select value={portId ?? ""} onChange={(e) => setPortId(e.target.value)}>
            {ports.map((p) => (
              <option key={p.id} value={p.id}>
                {p.name}
              </option>
            ))}
          </select>
        </label>
        <label>
          <input
            type="checkbox"
            checked={merchantOnly}
            onChange={(e) => setMerchantOnly(e.target.checked)}
          />{" "}
          Merchant ships only
        </label>
      </header>

      {error && <p role="alert">Could not reach the API: {error}</p>}

      <main>
        <div className="map-column">{port ? <PortMap port={port} /> : <p>Loading ports...</p>}</div>
        <div className="side-column">
          {forecast && <ForecastPanel forecast={forecast} merchantOnly={merchantOnly} />}
          <MovementsChart movements={movements} bucket={bucket} onBucketChange={setBucket} />
          <StaysTable visits={shown} mmsi={mmsi} onMmsiChange={setMmsi} />
        </div>
      </main>
    </div>
  );
}
