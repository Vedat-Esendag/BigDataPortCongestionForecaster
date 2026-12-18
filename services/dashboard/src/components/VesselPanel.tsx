import { useEffect, useMemo, useRef, useState } from "react";
import type { Visit, VesselDetail, VesselEtaHistory } from "../api.ts";
import { groupColor, groupLabel, STATUS_LABEL } from "../groups.ts";
import { clock, day, dayClock, duration } from "../time.ts";
import { useApi } from "../useApi.ts";
import { Failed, Loading } from "./State.tsx";

const QUALITY_COLOR: Record<string, string> = {
  complete: "#2B6A93",
  incomplete: "#E07B1F",
  ambiguous: "#7E6F8E",
};
const QUALITY_LABEL: Record<string, string> = {
  complete: "Complete",
  incomplete: "Incomplete",
  ambiguous: "Ambiguous",
};

// The vessel side panel, opened from the map, any list, table or chart. A dialog: focus moves
// into it, Tab stays inside, Escape or the close button closes it and focus goes back.
export function VesselPanel({ mmsi, onClose }: { mmsi: number; onClose: () => void }) {
  const detail = useApi<VesselDetail>(`/vessels/${mmsi}`);
  const stays = useApi<Visit[]>(`/vessels/${mmsi}/stays`);
  const etas = useApi<VesselEtaHistory>(`/forecast/${mmsi}/runs`);
  const panel = useRef<HTMLElement>(null);
  const closeButton = useRef<HTMLButtonElement>(null);

  useEffect(() => {
    closeButton.current?.focus();
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") onClose();
      if (e.key === "Tab" && panel.current) {
        const focusable = panel.current.querySelectorAll<HTMLElement>(
          'button, [href], input, select, [tabindex]:not([tabindex="-1"])',
        );
        const first = focusable[0];
        const last = focusable[focusable.length - 1];
        if (e.shiftKey && document.activeElement === first) {
          e.preventDefault();
          last.focus();
        } else if (!e.shiftKey && document.activeElement === last) {
          e.preventDefault();
          first.focus();
        }
      }
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, [mmsi, onClose]);

  const d = detail.data;
  return (
    <>
      <div className="scrim" onClick={onClose} aria-hidden="true" />
      <aside ref={panel} className="panel" role="dialog" aria-modal="true" aria-labelledby="panel-title">
        <div className="panel-head">
          <button ref={closeButton} type="button" className="close" onClick={onClose} aria-label="Close vessel details">
            ×
          </button>
          {d ? (
            <>
              <div className="small" style={{ display: "flex", gap: 12, flexWrap: "wrap" }}>
                <span style={{ display: "inline-flex", alignItems: "center", gap: 6 }}>
                  <span className="dot" style={{ background: groupColor(d.group) }} aria-hidden="true" />
                  {groupLabel(d.group)}
                  {!d.profiled && " (no profile yet)"}
                </span>
                <span>AIS type {d.ship_type ?? "not sent"}</span>
              </div>
              <h2 id="panel-title">{d.name ?? `MMSI ${d.mmsi}`}</h2>
              <p className="small">
                Flag {d.flag ?? "unknown"}, IMO {d.imo ?? "not sent"}, MMSI {d.mmsi}
              </p>
            </>
          ) : (
            <h2 id="panel-title">Vessel {mmsi}</h2>
          )}
        </div>
        <div className="panel-body">
          {detail.loading && <Loading what="the vessel" />}
          {detail.error && <Failed error={detail.error} retry={detail.retry} />}
          {d && <Profile d={d} />}
          {d && <Numbers d={d} />}
          {d && <Compare d={d} />}
          <section className="section" aria-labelledby="visits-h">
            <h3 id="visits-h">Visits</h3>
            {stays.loading && <Loading what="the visits" />}
            {stays.error && <Failed error={stays.error} retry={stays.retry} />}
            {stays.data && <VisitStrip visits={stays.data} />}
          </section>
          <section className="section" aria-labelledby="etas-h">
            <h3 id="etas-h">Our ETAs for this vessel</h3>
            {etas.loading && <Loading what="the ETAs" />}
            {etas.error && <Failed error={etas.error} retry={etas.retry} />}
            {etas.data && <EtaRows h={etas.data} />}
          </section>
        </div>
      </aside>
    </>
  );
}

function size(l: number | null, w: number | null): string {
  if (l === null) return "not sent";
  return w === null ? `${l} m long` : `${l} × ${w} m`;
}

function Profile({ d }: { d: VesselDetail }) {
  const p = d.profile;
  const draught =
    p?.draught_min == null ? "not sent" : p.draught_min === p.draught_max ? `${p.draught_min} m` : `${p.draught_min} to ${p.draught_max} m`;
  return (
    <section className="section" aria-label="Profile">
      <dl className="kv">
        <dt>Size</dt>
        <dd>{size(d.length, p?.width ?? null)}</dd>
        <dt>Draught</dt>
        <dd>{draught}</dd>
        <dt>Seen</dt>
        <dd>{p ? `${day(p.first_seen)} to ${day(p.last_seen)}` : "no profile yet"}</dd>
        <dt>Destinations typed by the crew</dt>
        <dd>{p?.destinations?.length ? p.destinations.join(", ") : "none sent"}</dd>
        <dt>Now</dt>
        <dd>
          {d.live
            ? `${STATUS_LABEL[d.live.status]}, position ${clock(d.live.position_ts)}${d.live.sog !== null ? ` at ${d.live.sog} kn` : ""}`
            : "Not in the port box in the newest run"}
        </dd>
      </dl>
    </section>
  );
}

function Numbers({ d }: { d: VesselDetail }) {
  const since = d.first_arrival ? day(d.first_arrival) : null;
  return (
    <section className="section" aria-label="Visit numbers">
      <div className="kpis">
        <div>
          <div className="label">Visits to the harbour</div>
          <div className="big">{d.visits}</div>
          {since && <div className="small">first {since}</div>}
        </div>
        <div>
          <div className="label">Usual stay</div>
          <div className="big">{d.usual_stay_min === null ? "none" : duration(d.usual_stay_min)}</div>
          <div className="small">{d.complete_visits} complete</div>
        </div>
        <div>
          <div className="label">Longest stay</div>
          <div className="big">{d.longest_stay_min === null ? "none" : duration(d.longest_stay_min)}</div>
        </div>
        <div>
          <div className="label">Time in port</div>
          <div className="big">{d.time_in_port_min === null ? "none" : duration(d.time_in_port_min)}</div>
        </div>
      </div>
    </section>
  );
}

function Compare({ d }: { d: VesselDetail }) {
  const t = d.same_type;
  if (!t || t.vessels < 2) return null;
  const rows = [
    ["Usual stay", d.usual_stay_min === null ? "none" : duration(d.usual_stay_min), t.usual_stay_min === null ? "none" : duration(t.usual_stay_min)],
    ["Length", d.length === null ? "not sent" : `${d.length} m`, t.length_m === null ? "unknown" : `${Math.round(t.length_m)} m`],
    ["Visits", String(d.visits), t.visits === null ? "unknown" : String(Math.round(t.visits * 10) / 10)],
  ];
  return (
    <section className="section" aria-labelledby="cmp-h">
      <h3 id="cmp-h">Compared with the {t.vessels} {t.ship_type.toLowerCase()} vessels that visited</h3>
      <div className="compare-row small" aria-hidden="true">
        <span />
        <span>This vessel</span>
        <span>Typical (median)</span>
      </div>
      {rows.map(([label, a, b]) => (
        <div key={label} className="compare-row">
          <span className="small">{label}</span>
          <span>
            <span className="visually-hidden">This vessel </span>
            {a}
          </span>
          <span>
            <span className="visually-hidden">Typical </span>
            {b}
          </span>
        </div>
      ))}
    </section>
  );
}

function VisitStrip({ visits }: { visits: Visit[] }) {
  // Oldest first on the strip
  const ordered = useMemo(() => [...visits].sort((a, b) => a.arrival.localeCompare(b.arrival)), [visits]);
  const [index, setIndex] = useState(ordered.length - 1);
  if (!ordered.length) return <p className="note">No visits to the harbour since the data starts.</p>;
  const start = Date.parse(ordered[0].arrival);
  const end = Math.max(
    ...ordered.map((v) => Date.parse(v.departure ?? v.arrival)),
    start + 86_400_000,
  );
  const span = end - start;
  const v = ordered[Math.min(index, ordered.length - 1)];
  return (
    <>
      <div className="vstrip" role="group" aria-label={`${ordered.length} visits, oldest on the left`}>
        {ordered.map((x, i) => {
          const a = Date.parse(x.arrival);
          const e = Date.parse(x.departure ?? x.arrival);
          return (
            <button
              key={x.visit_id}
              type="button"
              aria-pressed={i === index}
              aria-label={`Visit ${i + 1}: ${dayClock(x.arrival)}, ${QUALITY_LABEL[x.quality].toLowerCase()}`}
              title={`${dayClock(x.arrival)}, ${duration(x.stay_min)}`}
              onClick={() => setIndex(i)}
              style={{
                left: `${((a - start) / span) * 100}%`,
                width: `${Math.max(0.6, ((e - a) / span) * 100)}%`,
                background: QUALITY_COLOR[x.quality],
              }}
            />
          );
        })}
      </div>
      <div className="small" style={{ display: "flex", justifyContent: "space-between" }}>
        <span>{day(ordered[0].arrival)}</span>
        <span>{day(end)}</span>
      </div>
      <div style={{ marginTop: 12, background: "#fff", padding: "12px 14px" }} aria-live="polite">
        <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
          <strong style={{ flex: 1 }}>
            Visit {index + 1} of {ordered.length}
          </strong>
          <button type="button" className="btn" disabled={index === 0} onClick={() => setIndex(index - 1)} aria-label="Older visit">
            ‹
          </button>
          <button type="button" className="btn" disabled={index === ordered.length - 1} onClick={() => setIndex(index + 1)} aria-label="Newer visit">
            ›
          </button>
        </div>
        <dl className="kv">
          <dt>Arrival</dt>
          <dd>{v.known_arrival ? dayClock(v.arrival) : `${dayClock(v.arrival)} (already inside when the data starts)`}</dd>
          <dt>Departure</dt>
          <dd>{v.departure ? dayClock(v.departure) : "not seen leaving"}</dd>
          <dt>In port</dt>
          <dd>{duration(v.stay_min)}</dd>
          <dt>Quality</dt>
          <dd>
            {QUALITY_LABEL[v.quality]}
            {v.quality_reason ? `: ${v.quality_reason}` : ""}
          </dd>
          <dt>Longest signal gap</dt>
          <dd>{duration(v.max_gap_min)}</dd>
          <dt>AIS messages</dt>
          <dd>{v.messages.toLocaleString("en-GB")}</dd>
        </dl>
        <p className="small" style={{ marginTop: 8 }}>
          Track not available yet: the visit tracks need a job that is not built.
        </p>
      </div>
    </>
  );
}

function EtaRows({ h }: { h: VesselEtaHistory }) {
  if (!h.rows.length) {
    return <p className="note">No ETA for this vessel since the live ETAs started. It was not seen heading in.</p>;
  }
  return (
    <>
      <table className="cards-on-phone">
        <thead>
          <tr>
            <th>Run</th>
            <th>Our ETA</th>
            <th>Arrived</th>
            <th>Off by</th>
          </tr>
        </thead>
        <tbody>
          {h.rows.map((r) => (
            <tr key={r.scored_at}>
              <td className="first" data-label="Run">
                {dayClock(r.scored_at)}
              </td>
              <td data-label="Our ETA">
                {clock(r.eta)}
                {r.range_min !== null ? ` ±${r.range_min}` : ""}
              </td>
              <td data-label="Arrived">{!r.checked ? "not checked yet" : r.arrival ? clock(r.arrival) : "not seen arriving"}</td>
              <td data-label="Off by">
                {r.error_min === null ? (
                  ""
                ) : r.interrupted ? (
                  <span className="pill warn">approach interrupted, {duration(r.error_min)} later</span>
                ) : (
                  <span className={`pill ${r.inside_range ? "ok" : "warn"}`}>
                    {Math.abs(r.error_min) < 0.5 ? "on time" : `${duration(r.error_min)} ${r.error_min > 0 ? "later" : "earlier"}`}
                  </span>
                )}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      <p className="small" style={{ marginTop: 6 }}>
        Arrival: the first position inside the harbour zone after the run. {h.checked_until ? `Checked daily, last on ${dayClock(h.checked_until)}.` : "Not checked yet."}
      </p>
    </>
  );
}
