import { useState } from "react";
import { arrivals, isStale, typicalRange, utc, type Forecast } from "../forecast";
import type { LivePosition } from "../live";
import { useRecord, useRows } from "../useRows";
import type { MovementBucket } from "../types";
import { MovementsChart, type Bucket } from "./MovementsChart";

interface Call {
  name: string;
  kind: string;
  length: number | null;
  imo: string | null;
  time: string;
  event: "arr" | "dep" | "exp";
}
interface Schedule {
  at: string; expected: Call[]; calls: Call[];
  matches: number; mae: number | null; bias: number | null;
}

function buckets(calls: Call[], size: Bucket) {
  const rows = new Map<string, MovementBucket>();
  const zeros = () => ({ complete: 0, incomplete: 0, ambiguous: 0 });
  for (const call of calls) {
    const key = size === "day" ? call.time.slice(0, 10) : call.time.slice(0, 13) + ":00:00Z";
    const row = rows.get(key) ?? { bucket: key, arrivals: zeros(), departures: zeros() };
    // These are individual events. No completed stay is implied.
    if (call.event === "arr") row.arrivals.incomplete++;
    if (call.event === "dep") row.departures.incomplete++;
    rows.set(key, row);
  }
  return [...rows.values()].sort((a, b) => a.bucket.localeCompare(b.bucket));
}

export function Traffic({ positions, merchant }: { positions: LivePosition[]; merchant: boolean }) {
  const { data, failed } = useRecord<Schedule>("/traffic");
  const records = useRecord<{
    scored: string | null; since: Record<string, string>; arrivals: number;
    matched: number; mae: number | null; bias: number | null;
  }>("/observations");
  const stats = !records.failed && records.data?.scored &&
    Date.parse(records.data.scored) === Date.parse(positions[0]?.scored_at) ? records.data : null;
  const model = useRows<Forecast>("/forecast?port=dkebj");
  const [bucket, setBucket] = useState<Bucket>("hour");
  const [search, setSearch] = useState("");
  const now = Date.now();
  const valid = !failed && data && now - Date.parse(data.at) <= 600000;
  const matches = (c: Call) => !merchant || /cargo|tanker/i.test(c.kind) ||
    (c.kind === "Other" && (c.length ?? 0) >= 90);
  const recent = valid ? data.calls.filter(c => matches(c) &&
    now - Date.parse(c.time) <= 86400000) : [];
  const crew = valid ? data.expected.filter(c => matches(c) && Date.parse(c.time) > now) : [];
  const scored = !model.failed && model.rows?.[0] && !isStale(model.rows[0], now);
  const predicted = scored ? arrivals(model.rows ?? [], merchant).filter(s =>
    Date.parse(s.eta) > now && positions.some(p =>
      p.mmsi === s.mmsi && p.status === "heading_in" &&
      Date.parse(p.scored_at) === Date.parse(s.scored_at))) : [];
  const fleet = positions.filter(p => [p.name, String(p.mmsi)].some(
    v => v?.toLowerCase().includes(search.trim().toLowerCase())));
  const due = [
    ...predicted.map(s => ({ name: s.name ?? String(s.mmsi), eta: s.eta, source: "Model",
      detail: typicalRange(s.eta, s.typical_error_min), id: String(s.mmsi) })),
    ...crew.map(c => ({ name: c.name, eta: c.time, source: "Crew", detail: c.kind,
      id: c.imo ? "IMO " + c.imo : "" })),
  ].sort((a, b) => Date.parse(a.eta) - Date.parse(b.eta));
  return <>
    <section aria-label="Expected arrivals">
      <div className="section-head"><h2>Expected arrivals (UTC)</h2>
        <small>{new Set(due.map(s => s.name.toUpperCase())).size} vessels</small></div>
      {!valid && <p role="status">Waiting for a current crew schedule.</p>}
      {model.failed || (model.rows?.length && !scored) ?
        <p role="status">Model predictions unavailable. Retrying automatically.</p> : null}
      {due.length ? <div className="table-scroll"><table>
        <thead><tr><th>Vessel</th><th>ETA</th><th>Source</th><th>Range or type</th></tr></thead>
        <tbody>{due.map(s => <tr key={s.source + s.name + s.id + s.eta}>
          <td>{s.name}<span className="mmsi">{s.id}</span></td>
          <td className="when">{utc(Date.parse(s.eta))}</td><td>{s.source}</td><td>{s.detail}</td>
        </tr>)}</tbody>
      </table></div> : <p>No current inbound estimates for this filter.</p>}
      <p className="caption">Crew ETAs are self-reported. Model ranges use median validation error.</p>
      {scored && <small>Model {model.rows?.[0].model_version} at {utc(Date.parse(model.rows![0].scored_at))} UTC</small>}
      {stats && <p className="caption">Model accuracy over 24 hours &middot; {stats.matched ?
        stats.matched + " matched entries, mean absolute error " + stats.mae + " min, bias " + stats.bias + " min" :
        "No matched predictions yet."} Based on first AIS entry after an outside report.</p>}
    </section>
    <section aria-label="Port activity">
      <div className="section-head"><h2>Port movements</h2><small>Last 24 hours</small></div>
      {valid ? <>
        <p className="caption">Arrivals {recent.filter(c => c.event === "arr").length} / departures {recent.filter(c => c.event === "dep").length}.
          {" "}<a href="https://portlocals.com/dk/esbjerg/verwacht?hl=en" target="_blank" rel="noreferrer">PortLocals / AISHub</a>
          {" "}updated {utc(Date.parse(data.at))} UTC. Coverage can be partial.</p>
        <div className="table-scroll events"><table>
          <thead><tr><th>UTC</th><th>Vessel</th><th>Event</th><th>Type</th><th>Length</th></tr></thead>
          <tbody>{recent.map(c => <tr key={c.name + c.time + c.event}>
            <td className="when">{utc(Date.parse(c.time))}</td><td>{c.name}</td>
            <td><span className={"badge " + (c.event === "arr" ? "badge-complete" : "outbound")}>
              {c.event === "arr" ? "Arrived" : "Departed"}</span></td>
            <td>{c.kind}</td><td>{c.length ? c.length + " m" : "-"}</td>
          </tr>)}</tbody>
        </table></div>
        {!recent.length && <p>No matching recent events.</p>}
        <p className="caption">Crew ETA accuracy over 7 days &middot; {data.matches ?
          data.matches + " matched, mean absolute error " + data.mae + " min" :
          "Collecting pre-arrival reports for comparison."}</p>
      </> : <p role="status">No recent schedule available. Refreshing automatically.</p>}
    </section>
    {valid && <MovementsChart bucket={bucket} onBucketChange={setBucket} movements={buckets(recent, bucket)}
      failed={false} loading={false} eventsOnly />}
    <section aria-label="Recent AIS vessels">
      <div className="section-head"><h2>Recent AIS vessels ({positions.length})</h2>
        <input type="search" aria-label="Find vessel" placeholder="Name or MMSI" value={search}
          onChange={e => setSearch(e.target.value)} /></div>
      <p className="caption">All types reported within 30 minutes. In-port times start at the first consecutive observation in 24 hours. Signal loss does not confirm departure.</p>
      <div className="table-scroll events"><table>
        <thead><tr><th>Vessel</th><th>Status</th><th>Speed</th><th>Seen UTC</th><th>Observed inside since (UTC)</th></tr></thead>
        <tbody>{fleet.map(p => <tr key={p.mmsi}><td>{p.name || "Unnamed"}<span className="mmsi">{p.mmsi}</span></td>
          <td>{p.status.replaceAll("_"," ")}</td><td>{p.sog === null ? "-" : p.sog + " kn"}</td>
          <td>{utc(Date.parse(p.position_ts))}</td>
          <td>{stats?.since[p.mmsi] ? utc(Date.parse(stats.since[p.mmsi])) : "-"}</td></tr>)}</tbody>
      </table></div>
      {!fleet.length && <p>No recent matching positions.</p>}
    </section>
  </>;
}
