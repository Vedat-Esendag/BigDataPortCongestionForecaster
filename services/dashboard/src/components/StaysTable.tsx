import { useEffect, useMemo, useState } from "react";
import { duration } from "../format";
import type { Visit } from "../types";

// Months of visits are thousands of rows: show them a page at a time, newest first.
const PAGE_SIZE = 50;

// Times in UTC, the same as the chart, so a visit lines up with its bar. Short ("26 Nov 21:30")
// so all seven columns fit the side column; the full date with the year is in the tooltip.
const time = (iso: string | null) =>
  iso
    ? new Date(iso).toLocaleString([], {
        day: "numeric",
        month: "short",
        hour: "2-digit",
        minute: "2-digit",
        timeZone: "UTC",
      })
    : "not seen";
const fullTime = (iso: string | null) =>
  iso ? new Date(iso).toLocaleString([], { dateStyle: "medium", timeStyle: "short", timeZone: "UTC" }) : undefined;

interface Props {
  failed: boolean;
  loading: boolean;
  filterKey: string;
  visits: Visit[];
  mmsi: string;
  onMmsiChange: (mmsi: string) => void;
}

export function StaysTable({ failed, loading, filterKey, visits, mmsi, onMmsiChange }: Props) {
  const [page, setPage] = useState(0);
  // A new list (another filter, MMSI or the merchant toggle) starts again at the first page.
  useEffect(() => setPage(0), [filterKey]);

  const newestFirst = useMemo(
    () => [...visits].sort((a, b) => b.arrival.localeCompare(a.arrival)),
    [visits],
  );
  const pages = Math.max(1, Math.ceil(newestFirst.length / PAGE_SIZE));
  useEffect(() => setPage((p) => Math.min(p, pages - 1)), [pages]);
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
      {failed && <p role="alert">Could not refresh stays. {!loading && "Showing previous results. "}Retrying in one minute.</p>}
      <div className="table-scroll">
        <table>
          <thead>
            <tr>
              <th>Ship</th>
              <th>Type</th>
              <th>Arrival</th>
              <th>Departure</th>
              <th>Time in port</th>
              <th>Quality</th>
            </tr>
          </thead>
          <tbody>
            {loading ? (
              <tr><td colSpan={6}>{failed ? "Stays unavailable." : "Loading stays..."}</td></tr>
            ) : visits.length === 0 ? (
              <tr>
                <td colSpan={6} className="empty">
                  No visits{mmsi ? ` for MMSI ${mmsi}` : ""}.
                </td>
              </tr>
            ) : (
              shown.map((v) => (
                <tr key={v.visit_id}>
                  {/* Name and MMSI share one cell, so all columns fit the side column. */}
                  <td>
                    {v.name ?? "unknown"}
                    <span className="mmsi">{v.mmsi}</span>
                  </td>
                  <td>{v.ship_type}</td>
                  <td className="when" title={fullTime(v.arrival)}>
                    {time(v.arrival)}
                  </td>
                  <td className="when" title={fullTime(v.departure)}>
                    {time(v.departure)}
                  </td>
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
