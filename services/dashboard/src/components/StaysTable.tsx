import type { Visit } from "../types";

// Times in UTC, the same as the chart, so a visit lines up with its bar.
const time = (iso: string | null) =>
  iso ? new Date(iso).toLocaleString([], { dateStyle: "short", timeStyle: "short", timeZone: "UTC" }) : "not seen";

// 510 -> "8 h 30 min", 12 -> "12 min".
function duration(minutes: number | null): string {
  if (minutes === null) return "unknown";
  const h = Math.floor(minutes / 60);
  const m = Math.round(minutes % 60);
  return h > 0 ? `${h} h ${m} min` : `${m} min`;
}

interface Props {
  visits: Visit[];
  mmsi: string;
  onMmsiChange: (mmsi: string) => void;
}

export function StaysTable({ visits, mmsi, onMmsiChange }: Props) {
  return (
    <section aria-labelledby="stays-heading">
      <div className="section-head">
        <h2 id="stays-heading">Stays per vessel (UTC)</h2>
        <input
          type="search"
          inputMode="numeric"
          placeholder="Filter by MMSI"
          aria-label="Filter by MMSI"
          value={mmsi}
          onChange={(e) => onMmsiChange(e.target.value.replace(/\D/g, ""))}
        />
      </div>
      <div className="table-scroll">
        <table>
          <thead>
            <tr>
              <th>MMSI</th>
              <th>Name</th>
              <th>Type</th>
              <th>Arrival</th>
              <th>Departure</th>
              <th>Time in port</th>
              <th>Quality</th>
            </tr>
          </thead>
          <tbody>
            {visits.length === 0 ? (
              <tr>
                <td colSpan={7} className="empty">
                  No visits{mmsi ? ` for MMSI ${mmsi}` : ""}.
                </td>
              </tr>
            ) : (
              visits.map((v) => (
                <tr key={v.visit_id}>
                  <td>{v.mmsi}</td>
                  <td>{v.name ?? "unknown"}</td>
                  <td>{v.ship_type}</td>
                  <td>{time(v.arrival)}</td>
                  <td>{time(v.departure)}</td>
                  <td>{duration(v.stay_min)}</td>
                  <td>
                    {/* Hover shows why a visit is not complete, e.g. "no exit seen before window end". */}
                    <span className={`badge badge-${v.quality}`} title={v.quality_reason ?? undefined}>
                      {v.quality}
                    </span>
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>
    </section>
  );
}
