import { useEffect, useMemo, useState } from "react";
import { ForecastPanel } from "./components/ForecastPanel";
import { MovementsChart, type Bucket } from "./components/MovementsChart";
import { PortMap } from "./components/PortMap";
import { StaysTable } from "./components/StaysTable";
import type { MovementBucket, PortInfo, Visit } from "./types";
import { useRows } from "./useRows";
import { useLive } from "./useLive";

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
  const [mmsi, setMmsi] = useState("");
  const [error, setError] = useState<string | null>(null);

  // The first configured port is the default, so the map starts there.
  useEffect(() => {
    getJson<PortInfo[]>("/ports")
      .then((list) => {
        setPorts(list);
        setPortId(list[0]?.id ?? null);
      })
      .catch((e: Error) => setError(e.message));
  }, []);

  const port = ports.find((p) => p.id === portId);
  const live = useLive(portId);
  const query = portId && "?port=" + encodeURIComponent(portId);
  const movements = useRows<MovementBucket>(
    query && withLarge("/movements" + query + "&bucket=" + bucket, merchantOnly),
  );
  const full = FULL_MMSI.test(mmsi);
  const visits = useRows<Visit>(
    query && (full ? "/vessels/" + mmsi + "/stays" + query : withLarge("/visits" + query, merchantOnly)),
  );
  // The vessel endpoint returns stays across all ports and ship sizes.
  const shown = useMemo(
    () => visits.rows?.filter((v) =>
      v.port === portId && (!merchantOnly || v.large) && String(v.mmsi).startsWith(mmsi)
    ) ?? [],
    [visits.rows, portId, merchantOnly, mmsi],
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
        <div className="map-column">
          {port && live.message && (
            <p className="map-status" role={live.warning ? "alert" : "status"}>{live.message}</p>
          )}
          {port ? <PortMap port={port} ships={live.positions} /> : <p>Loading ports...</p>}
        </div>
        <div className="side-column">
          {port && <ForecastPanel key={port.id} port={port.id} merchantOnly={merchantOnly} />}
          <MovementsChart
            movements={movements.rows ?? []}
            failed={movements.failed}
            loading={!movements.rows}
            bucket={bucket}
            onBucketChange={setBucket}
          />
          <StaysTable
            visits={shown}
            failed={visits.failed}
            loading={!visits.rows}
            filterKey={JSON.stringify([portId, mmsi, merchantOnly])}
            mmsi={mmsi}
            onMmsiChange={setMmsi}
          />
        </div>
      </main>
    </div>
  );
}
