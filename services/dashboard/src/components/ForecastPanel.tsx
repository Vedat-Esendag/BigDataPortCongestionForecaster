import { useEffect, useState } from "react";
import { arrivals, isStale, typicalRange, utc, type Forecast } from "../forecast";

interface Props {
  port: string;
  merchantOnly: boolean;
}

export function ForecastPanel({ port, merchantOnly }: Props) {
  const [rows, setRows] = useState<Forecast[] | null>(null);
  const [failed, setFailed] = useState(false);

  useEffect(() => {
    const controller = new AbortController();
    let timer: number;
    async function refresh() {
      try {
        const response = await fetch(`/api/forecast?port=${encodeURIComponent(port)}`, {
          signal: AbortSignal.any([controller.signal, AbortSignal.timeout(15_000)]),
          cache: "no-store",
        });
        if (!response.ok) throw new Error(String(response.status));
        const data: Forecast[] = await response.json();
        if (!Array.isArray(data)) throw new Error("Invalid forecast");
        if (controller.signal.aborted) return;
        setRows(data);
        setFailed(false);
      } catch {
        if (controller.signal.aborted) return;
        setFailed(true);
      }
      timer = window.setTimeout(refresh, 60_000);
    }
    void refresh();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [port]);

  const run = rows?.[0];
  const ships = arrivals(rows ?? [], merchantOnly);
  return (
    <section aria-label="Expected arrivals">
      <div className="section-head">
        <h2>Expected arrivals (UTC)</h2>
        {run && <small>{ships.length} shown</small>}
      </div>
      {failed && <p role="alert">Forecast refresh failed. {run && "Showing stale results. "}Retrying in one minute.</p>}
      {run && !failed && isStale(run, Date.now()) && (
        <p role="alert">Stale forecast. The run or AIS data is over 30 minutes old or has no timestamp.</p>
      )}
      {!rows && !failed && <p role="status">Loading forecast…</p>}
      {rows && !run && <p className="empty">No forecast available for this port.</p>}
      {run && (
        <>
          <small>Scored {utc(Date.parse(run.scored_at))} UTC · Model {run.model_version}</small>
          {run.data_until && <small> · AIS through {utc(Date.parse(run.data_until))} UTC</small>}
          {ships.length === 0 ? (
            <p className="empty">No inbound {merchantOnly ? "merchant ships" : "ships"} in this forecast.</p>
          ) : (
            <>
              <div className="table-scroll forecast-scroll">
                <table>
                  <thead><tr><th>Vessel</th><th>ETA</th><th>Typical range</th></tr></thead>
                  <tbody>
                    {ships.map((ship) => (
                      <tr key={ship.mmsi}>
                        <td>{ship.name || "Unnamed"}<span className="mmsi">{ship.mmsi}</span></td>
                        <td className="when">{utc(Date.parse(ship.eta))}</td>
                        <td className="when">{typicalRange(ship.eta, ship.typical_error_min)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <small>Range uses ETA ± median validation error for that lead time.</small>
            </>
          )}
        </>
      )}
    </section>
  );
}
