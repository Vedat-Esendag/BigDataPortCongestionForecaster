import { useEffect, useMemo, useState } from "react";
import { duration } from "../format";
import type { Visit } from "../types";

// Months of visits are thousands of rows: show them a page at a time, newest first.
const PAGE_SIZE = 50;

// Times in UTC, the same as the chart, so a visit lines up with its bar.
const time = (iso: string | null) =>
  iso ? new Date(iso).toLocaleString([], { dateStyle: "short", timeStyle: "short", timeZone: "UTC" }) : "not seen";

interface Props {
  visits: Visit[];
  mmsi: string;
  onMmsiChange: (mmsi: string) => void;
}

export function StaysTable({ visits, mmsi, onMmsiChange }: Props) {
  const [page, setPage] = useState(0);
  // A new list (another filter, MMSI or the merchant toggle) starts again at the first page.
  useEffect(() => setPage(0), [visits]);

  const newestFirst = useMemo(
    () => [...visits].sort((a, b) => b.arrival.localeCompare(a.arrival)),
    [visits],
  );
  const pages = Math.max(1, Math.ceil(newestFirst.length / PAGE_SIZE));
  const shown = newestFirst.slice(page * PAGE_SIZE, (page + 1) * PAGE_SIZE);
  const first = newestFirst.length === 0 ? 0 : page * PAGE_SIZE + 1;
  const last = page * PAGE_SIZE + shown.length;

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
              shown.map((v) => (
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
      {newestFirst.length > PAGE_SIZE && (
        <nav className="pager" aria-label="Pages of visits">
          <button type="button" onClick={() => setPage(page - 1)} disabled={page === 0}>
            Newer
          </button>
          <span>
            {first.toLocaleString()}–{last.toLocaleString()} of {newestFirst.length.toLocaleString()},
            newest first
          </span>
          <button type="button" onClick={() => setPage(page + 1)} disabled={page >= pages - 1}>
            Older
          </button>
        </nav>
      )}
    </section>
  );
}
