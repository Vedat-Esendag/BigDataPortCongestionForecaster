import { useEffect, useMemo, useState } from "react";
import { ForecastPanel } from "./components/ForecastPanel";
import { MovementsChart, type Bucket } from "./components/MovementsChart";
import { PortMap } from "./components/PortMap";
import { StaysTable } from "./components/StaysTable";
import type { MovementBucket, PortInfo, Visit } from "./types";
import { useRows } from "./useRows";
import { Planner } from "./components/Planner";
import { Traffic } from "./components/Traffic";
import { useLive } from "./useLive";

// `large=true` asks the API for merchant calls only (Cargo, Tanker, or 90 m and up); most visits
// are harbour craft such as pilots, tugs and ferries.
function withLarge(path: string, merchantOnly: boolean): string {
  if (!merchantOnly) return path;
  return `${path}${path.includes("?") ? "&" : "?"}large=true`;
}

// An MMSI always has 9 digits. Shorter input filters the loaded visits as you type.
const FULL_MMSI = /^\d{9}$/;

export default function App() {
  const directory = useRows<PortInfo>("/ports");
  const ports = directory.rows ?? [];
  const [portId, setPortId] = useState<string | null>(null);
  const [bucket, setBucket] = useState<Bucket>("day");
  // On by default: the customer is a port planner, and most visits are harbour craft.
  const [merchantOnly, setMerchantOnly] = useState(true);
  const [mmsi, setMmsi] = useState("");

  // Retry an unavailable directory without resetting active filters on each poll.
  useEffect(() => {
    const list = directory.rows;
    if (!list?.length || list.some(p => p.id === portId)) return;
    setPortId(list[0].id);
    setMerchantOnly(!list[0].school);
  }, [directory.rows, portId]);

  const port = ports.find((p) => p.id === portId);
  const live = useLive(portId);
  const query = port?.school ? null : portId && "?port=" + encodeURIComponent(portId);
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
        <h1>Harbour planner</h1>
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
          Merchant ships only (arrivals and movements)
        </label>
      </header>

      {directory.failed && <p role="alert">Port directory unavailable. Retrying automatically.</p>}

      <main>
        <div className="map-column">
          {port && <Planner key={port.id} port={port} />}
          {port && live.message && (
            <p className="map-status" role={live.warning ? "alert" : "status"}>{live.message}</p>
          )}
          {port ? <PortMap key={"map-" + port.id} port={port} ships={live.positions} /> : <p>Loading ports...</p>}
        </div>
        <div className="side-column">
          {port?.school ? <Traffic positions={live.positions} merchant={merchantOnly} /> : <>
          {port && <ForecastPanel key={port.id} port={port.id} merchantOnly={merchantOnly} />}
          <h2 className="history-title">Historical visits</h2>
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
          </>}
        </div>
      </main>
    </div>
  );
}
