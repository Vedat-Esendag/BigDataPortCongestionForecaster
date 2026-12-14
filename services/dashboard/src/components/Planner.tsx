import { useState } from "react";
import { pressure, usable, type Accuracy, type Plan } from "../planning";
import type { PortInfo } from "../types";
import { useRecord } from "../useRows";

// "No data" for a missing or unreadable time: one bad value must not take the page down.
const stamp = (value?: string | null) => {
  const ms = value ? Date.parse(value) : NaN;
  return Number.isFinite(ms) ? new Date(ms).toISOString().slice(0, 16).replace("T", " ") : "No data";
};

function Setting({ label, value, max, change }: {
  label: string; value: string; max: number; change: (value: string) => void;
}) {
  return <label>{label}
    <input type="number" min="1" max={max} step="1" placeholder="Set" value={value}
      onChange={event => change(event.target.value)} />
  </label>;
}

export function Planner({ port }: { port: PortInfo }) {
  const query = "?port=" + encodeURIComponent(port.id);
  const { data: plan, failed } = useRecord<Plan>("/planning" + query);
  const accuracy = useRecord<Accuracy>(port.school ? null : "/planning/accuracy" + query);
  if (failed || !plan) return <section className="planner" role="status">
    {failed ? "Planner unavailable. Alerts paused until the next successful refresh." : "Checking port data..."}
  </section>;
  return <Board key={plan.source} port={port} plan={plan}
    accuracy={accuracy.failed ? null : accuracy.data} />;
}

function Board({ port, plan, accuracy }: {
  port: PortInfo; plan: Plan; accuracy: Accuracy | null;
}) {
  const demo = plan.source !== "cassandra";
  const now = Date.now();
  const valid = usable(plan, now);
  const snapshot = valid ? plan.projection : null;
  const mode = demo ? "Demo" : valid ? "Live" : plan.state === "live" ? "Stale" : plan.state;
  const storage = "harbour:" + port.id + ":" + plan.source;
  const [limit, setLimit] = useState(() => localStorage.getItem(storage + "/limit") ??
    String(port.vessel_limit ?? (demo ? 60 : "")));
  const [threshold, setThreshold] = useState(() => localStorage.getItem(storage + "/threshold") ?? "90");
  const capacity = Number(limit);
  const warning = Number(threshold);
  const status = snapshot && capacity <= 100000 ? pressure(snapshot, capacity, warning) : null;
  const staleHistory = plan.history && now - Date.parse(plan.history) > 7 * 86400000;
  return <section className="planner" aria-label="Harbour capacity">
    <div className="plan-title">
      <h2>Harbour occupancy</h2>
      <strong className={valid && !demo ? "fresh" : "caution"}>{mode}</strong>
    </div>
    <div className="caption">
      All vessels in the scoring area &middot; {demo ? "Sample replay" : "As of"} {stamp(plan.as_of)} UTC
    </div>
    {snapshot ? <>
      <div className="readout">
        <div><b>{snapshot.in_port}</b> in port</div>
        {status ? <>
          <div><b>{Math.abs(status.free)}</b> {status.free < 0 ? "over limit" : "spaces left"}</div>
          <div><b>{Math.round(snapshot.in_port / capacity * 100)}%</b> of limit</div>
        </> : <>
          <div><b>{snapshot.observed}</b> in coverage</div>
          <div><b>{snapshot.horizons.at(-1)?.arrivals}</b> due in 12 h</div>
        </>}
      </div>
      <div className="controls">
        <Setting label="Vessel limit" value={limit} max={100000}
          change={v => { setLimit(v); localStorage.setItem(storage + "/limit", v); }} />
        <Setting label="Alert at (%)" value={threshold} max={100}
          change={v => { setThreshold(v); localStorage.setItem(storage + "/threshold", v); }} />
      </div>
      <p className="caption">{demo && "Illustrative settings. "}The limit is a planning input. Berth availability is unverified.</p>
      {!status && <p role="status">Set a positive whole vessel limit and a threshold from 1 to 100 to enable alerts.</p>}
      {status && (status.current || status.hours) && <p role="alert" className="pressure">
        {demo ? "Demo alert" : "Capacity alert"} &mdash; {threshold}% threshold
        {status.current ? " reached at the snapshot." : " forecast at +" + status.hours + " h."}
      </p>}
      <h3>Projected occupancy</h3>
      <table className="projection">
        <thead><tr><th>Horizon</th><th>Due</th><th>Vessels</th><th>{status ? "Load" : "No departures"}</th></tr></thead>
        <tbody>{snapshot.horizons.map(h => {
          const load = status && h.expected !== null ? 100 * h.expected / capacity : null;
          return <tr key={h.hours}>
            <th>+{h.hours} h</th><td>{h.arrivals}</td><td>{h.expected ?? "N/A"}</td>
            <td>{!status ? h.no_departures : load === null ? "Unavailable" : <div className="load">
              <span><i style={{ width: Math.min(100, load) + "%" }}
                className={load >= warning ? "hot" : ""} /></span>
              {Math.round(load)}%
            </div>}</td>
          </tr>;
        })}</tbody>
      </table>
      <p className="caption">Baseline from {snapshot.sample} stays ({snapshot.open ?? 0} still open) and known arrivals only. Later arrivals may be missing.</p>
      {(snapshot.unmodelled ?? 0) > 0 && <p className="caption">{snapshot.unmodelled} in-port vessels are of types with
        no stay history, such as leisure boats, and are assumed to stay.</p>}
      <details>
        <summary>How the estimate works</summary>
        <p>Counts include all observed vessels in the scoring area. Due counts are cumulative.
          The baseline uses {snapshot.sample} stays that began in the preceding 120 days, per
          vessel type where a type has enough of them. A stay still running when the data ends
          counts as at least that long, so long stays are not lost. Known inbound ETAs add
          arrivals. Ships outside AIS coverage may be missing.
          Longer horizons can undercount arrivals.</p>
        <p>With no departures, vessel counts would be {snapshot.horizons.map(h =>
          "+" + h.hours + " h (" + h.no_departures + ")").join(", ")}.</p>
      </details>
    </> : <p className="pressure" role="status">Occupancy and alerts paused. No usable position and forecast snapshot.</p>}
    {snapshot && !snapshot.sample && <p className="late">No completed stays available. Future load alerts are paused.</p>}
    {port.school && <p className="caption">School AIS runs every 15 minutes. Counts can fall as signals expire. {plan.schedule ? "Crew ETAs supplement model arrivals by vessel name." : "Crew schedule unavailable."}</p>}
    <h3>Data freshness <small>UTC</small></h3>
    <dl className="checks">
      <dt>API / {demo ? "sample" : "Cassandra"}</dt><dd>{plan.state === "offline" ? "Offline" : stamp(plan.checked)}</dd>
      <dt>Latest AIS</dt><dd>{stamp(plan.ais)}</dd>
      <dt>Forecast run</dt><dd>{stamp(plan.scored)}</dd>
      {port.school ? <><dt>Port schedule</dt><dd>{stamp(plan.schedule)}</dd></> :
        <><dt>Last recorded arrival</dt><dd className={staleHistory ? "late" : ""}>{stamp(plan.history)}</dd></>}
    </dl>
    {!port.school && staleHistory && <small className="late">Visit history is over seven days old.</small>}
    <details open={Object.values(plan.pipeline?.stages ?? {}).some(v => v === "FAIL" || v === "WARN")}>
      <summary>Pipeline health &middot; {demo ? "Demo only" : plan.pipeline?.state ?? "Unknown"}</summary>
      {plan.pipeline?.stages ? <>
        <p>Cluster check {stamp(plan.pipeline.at)} UTC</p>
        <dl className="checks">{Object.entries(plan.pipeline.stages).map(([name, value]) =>
          <div className="stage" key={name}><dt>{name}</dt><dd className={value === "OK" ? "" : "late"}>{value}</dd></div>)}</dl>
      </> : <p>No current cluster report. Producer, Kafka and recorder health are unknown.</p>}
    </details>
    {snapshot && <details>
      <summary>Berth coverage check</summary>
      <p>{snapshot.outside_berth} of {snapshot.stationary} stationary in-port vessels fall outside the
        configured berth area. A stationary vessel may also be waiting or anchored.</p>
    </details>}
    {!port.school && <>
    <h3>ETA accuracy</h3>
    {!accuracy ? <p>ETA comparison unavailable. Retrying automatically.</p> : <>
      <p>{accuracy.evaluated
        ? accuracy.matched + " of " + accuracy.evaluated + " completed visits since live scoring began matched."
        : "No completed visits since live scoring began yet."}
        {accuracy.matched ? " Mean absolute error " + accuracy.mae + " min. Bias " +
          accuracy.bias + " min (positive means late predictions)." : ""}</p>
      <details><summary>Comparison window</summary>
        <p>Latest {accuracy.considered ?? 20} complete calls within 120 days; only those with a
          scoring run before them count. Each uses the latest run 30 to 60 minutes
          before arrival for the same vessel and port. Last complete arrival {stamp(accuracy.last_arrival)} UTC.
          {accuracy.models.length > 0 && " Models " + accuracy.models.join(", ")}</p>
      </details>
    </>}
    </>}
  </section>;
}
