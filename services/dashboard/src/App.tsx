import { useEffect, useMemo, useState } from "react";
import { MovementsChart, type Bucket } from "./components/MovementsChart";
import { PortMap } from "./components/PortMap";
import { ShipTable } from "./components/ShipTable";
import { useLiveSocket } from "./hooks/useLiveSocket";
import type { MovementBucket, PortInfo, Ship } from "./types";

async function getJson<T>(path: string): Promise<T> {
  const response = await fetch(`/api${path}`);
  if (!response.ok) throw new Error(`${path}: HTTP ${response.status}`);
  return (await response.json()) as T;
}

export default function App() {
  const [ports, setPorts] = useState<PortInfo[]>([]);
  const [portId, setPortId] = useState<string | null>(null);
  const [ships, setShips] = useState<Record<number, Ship>>({});
  const [bucket, setBucket] = useState<Bucket>("day");
  const [movements, setMovements] = useState<MovementBucket[]>([]);
  const [error, setError] = useState<string | null>(null);
  const { status, lastMessage } = useLiveSocket();

  // The first configured port is the default, so the map starts there.
  useEffect(() => {
    getJson<PortInfo[]>("/ports")
      .then((list) => {
        setPorts(list);
        setPortId(list[0]?.id ?? null);
      })
      .catch((e: Error) => setError(e.message));
  }, []);

  // First load of the selected port; the socket keeps it current afterwards.
  useEffect(() => {
    if (!portId) return;
    const query = `?port=${encodeURIComponent(portId)}`;
    getJson<Ship[]>(`/ships${query}`)
      .then((shipList) => {
        setShips(Object.fromEntries(shipList.map((ship) => [ship.mmsi, ship])));
        setError(null);
      })
      .catch((e: Error) => setError(e.message));
  }, [portId]);

  // Arrivals and departures for the chart, again whenever the bucket size changes.
  useEffect(() => {
    getJson<MovementBucket[]>(`/movements?bucket=${bucket}`)
      .then(setMovements)
      .catch((e: Error) => setError(e.message));
  }, [bucket]);

  useEffect(() => {
    if (!lastMessage) return;
    if (lastMessage.type === "ship" && lastMessage.ship.port === portId) {
      const { ship } = lastMessage;
      setShips((current) => ({ ...current, [ship.mmsi]: ship }));
    }
  }, [lastMessage, portId]);

  const port = useMemo(() => ports.find((p) => p.id === portId) ?? null, [ports, portId]);
  const shipList = useMemo(() => Object.values(ships), [ships]);

  return (
    <div className="app">
      <header>
        <h1>Port Congestion Forecaster</h1>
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
        <span className={`status status-${status}`}>live feed: {status}</span>
      </header>

      {error && <p role="alert">Could not reach the API: {error}</p>}

      <main>
        <div className="map-column">{port ? <PortMap port={port} ships={shipList} /> : <p>Loading ports...</p>}</div>
        <div className="side-column">
          <MovementsChart movements={movements} bucket={bucket} onBucketChange={setBucket} />
          <ShipTable ships={shipList} />
        </div>
      </main>
    </div>
  );
}
