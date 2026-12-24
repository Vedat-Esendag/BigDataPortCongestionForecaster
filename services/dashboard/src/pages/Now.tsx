import { useEffect, useMemo, useState } from "react";
import type { ForecastVessel, LiveVessel, RunInfo, Status, VesselDetail, Visit } from "../api.ts";
import { useOpenVessel } from "../App.tsx";
import { BarChart } from "../components/BarChart.tsx";
import { HarbourMap, type ColorBy, type MapFocus } from "../components/HarbourMap.tsx";
import { RunButtons } from "../components/RunButtons.tsx";
import { ShipPanel } from "../components/ShipPanel.tsx";
import { Failed, Loading } from "../components/State.tsx";
import {
  AMBER, byGroupOrder, GROUP_NOTE, GROUP_ORDER, groupColor, groupLabel, kindText, STATUS_COLOR,
  STATUS_LABEL,
} from "../groups.ts";
import {
  addressOf, arrivalsByHour, countBy, freshness, freshnessText, headText, lastPosition, portLimits, replayRuns,
  runInAddress, waitText, withRun, type Freshness,
} from "../logic/now.ts";
import { etaState, rowsOfRun, shipsOf, shown, type LiveFilter, type Ship } from "../logic/ships.ts";
import { RUNS_LOADED } from "../settings.ts";
import { clock, day, dayClock, duration, now, weekday, WEEKDAYS } from "../time.ts";
import { useApi, type ApiState } from "../useApi.ts";

const POLL = 60_000;
const STATUSES: Status[] = ["heading_in", "waiting_off_port", "leaving", "in_port"];

// Showing another run is going to its address, so a link, a reload and the Back button work.
const showRun = (run: string | null) => {
  window.location.hash = addressOf(run);
};

export default function Now({ address }: { address: string }) {
  const openVessel = useOpenVessel();
  const place = runInAddress(address);
  const replay = place.kind === "replay" ? place.run : null;
  const ask = (path: string) => (place.kind === "nonsense" ? null : replay ? `${path}?run=${encodeURIComponent(replay)}` : path);
  const live = useApi<LiveVessel[]>(ask("/live"), replay ? {} : { pollMs: POLL });
  const forecast = useApi<ForecastVessel[]>(ask("/forecast"), replay ? {} : { pollMs: POLL });
  // The header asks for the newest run every minute (App.tsx), and this page gets the same answer
  const newest = useApi<RunInfo[]>("/forecast/runs?limit=1");
  const lastRun = newest.data?.[0] ?? null;
  const { runs, list } = useRuns(lastRun);
  const visits = useApi<Visit[]>("/visits");

  const [filter, setFilter] = useState<LiveFilter>({ q: "", show: "all", group: "all", merchantOnly: false });
  const [selected, setSelected] = useState<number | null>(null);
  const [hovered, setHovered] = useState<number | null>(null);
  const [colorBy, setColorBy] = useState<ColorBy>("group");
  const [showZones, setShowZones] = useState(true);
  const [showHeading, setShowHeading] = useState(false);
  const [focus, setFocus] = useState<MapFocus | null>(null);
  const [fit, setFit] = useState(0);
  // Another run has other ships: let the selected one go. The search and the filters stay.
  const [shownRun, setShownRun] = useState(replay);
  if (shownRun !== replay) {
    setShownRun(replay);
    setSelected(null);
  }

  const rows = live.data ?? [];
  const state: Freshness = replay ? { kind: "current" } : freshness(live.data, newest, lastPosition(runs), now());
  // A replay asks for one run by its time, so its ETAs always fit its ships
  const etaRows = replay ? forecast.data : rowsOfRun(rows, forecast.data, runs);
  const failed = !etaRows && rows.length ? (forecast.error ?? live.error) : null;
  const etas = etaState(live.data, etaRows, failed !== null, state.kind);
  const paused = etas === "paused";
  const ships = useMemo(() => shipsOf(live.data ?? [], etaRows, etas), [live.data, etaRows, etas]);
  const visible = useMemo(() => shown(ships, filter), [ships, filter]);
  const drawn = useMemo(() => visible.map((s) => s.v), [visible]);
  const etaByVessel = new Map((etaRows ?? []).map((f) => [f.mmsi, f]));
  const limits = useMemo(() => (visits.data ? portLimits(visits.data) : null), [visits.data]);
  const waitOf = (s: Ship) =>
    paused ? waitText(s.v.merchant, rows, null) : visits.loading ? null : waitText(s.v.merchant, rows, limits);
  const sel = rows.find((v) => v.mmsi === selected) ?? null;
  const zoomTo = (mmsi: number) => setFocus({ mmsi, n: Date.now() });

  const groups = [...new Set(rows.map((v) => v.group))].sort(byGroupOrder);

  const head = (
    <div className="page-head">
      <div className="now-title">
        <h1>Harbour</h1>
        <p className="lede">{headText(rows)}</p>
      </div>
      <RunButtons runs={runs} list={list} place={place} onShow={showRun} />
    </div>
  );
  const noRun =
    place.kind === "nonsense"
      ? "This address does not name a run."
      : replay && live.status === 404
        ? `No run is stored at ${dayClock(replay)}.`
        : null;
  if (noRun) {
    return (
      <>
        {head}
        <div className="message" role="status">
          <strong>{noRun}</strong>
          <button type="button" className="btn" onClick={() => showRun(null)}>
            Back to live
          </button>
        </div>
      </>
    );
  }

  return (
    <>
      {head}

      {replay && (
        <div className="replay-label" role="status">
          <strong>Replay of {dayClock(replay)}, not live.</strong>
          <span>
            {live.data && !rows.length
              ? "No ships in this run: the live feed was silent then."
              : "The map and the list show that run's ships and ETAs."}
          </span>
          <button type="button" className="btn" onClick={() => showRun(null)}>
            Back to live
          </button>
        </div>
      )}

      <FreshnessMessage
        state={state}
        earlier={list.data ? replayRuns(runs).length > 0 : null}
        error={newest.error}
        retry={newest.retry}
      />

      {live.error && !live.data ? (
        <Failed title="The map and the list could not be loaded" error={live.error} retry={live.retry} />
      ) : (
        <div className="now-grid">
          <ShipPanel
            ships={ships}
            shown={visible}
            filter={filter}
            onFilter={setFilter}
            etas={etas}
            fresh={state.kind}
            waitOf={waitOf}
            failed={failed === null ? null : { error: failed, retry: () => { live.retry(); forecast.retry(); } }}
            selected={selected}
            hovered={hovered}
            onSelect={(mmsi) => {
              setSelected(mmsi);
              zoomTo(mmsi);
            }}
            onHover={setHovered}
          />

          <div className="map-wrap">
            <HarbourMap
              vessels={drawn}
              colorBy={colorBy}
              selected={selected}
              hovered={hovered}
              showZones={showZones}
              showHeading={showHeading}
              focus={focus}
              fitRequest={fit}
              onSelect={setSelected}
              onHover={setHovered}
            />
            {live.loading && (
              <div className="float" style={{ left: 12, top: 12, padding: 10 }}>
                <Loading what="the vessels" />
              </div>
            )}
            {sel && (
              <SelectedCard
                v={sel}
                f={etaByVessel.get(sel.mmsi) ?? null}
                paused={paused}
                onClose={() => setSelected(null)}
                onZoom={() => zoomTo(sel.mmsi)}
                onOpen={() => openVessel(sel.mmsi)}
              />
            )}
            <details className="float layers" open>
              <summary>Map layers</summary>
              <label className="check">
                <input type="checkbox" checked={showZones} onChange={(e) => setShowZones(e.target.checked)} />
                <span>Harbour zone (solid) and Nordby ferry zone (dashed)</span>
              </label>
              <label className="check">
                <input type="checkbox" checked={showHeading} onChange={(e) => setShowHeading(e.target.checked)} />
                <span>Next 10 minutes at current speed and course</span>
              </label>
              <div style={{ display: "flex", alignItems: "center", gap: 8, marginTop: 8 }}>
                <span>Colour by</span>
                <span className="seg" role="group" aria-label="Colour by">
                  <button type="button" aria-pressed={colorBy === "group"} onClick={() => setColorBy("group")}>
                    Group
                  </button>
                  <button type="button" aria-pressed={colorBy === "state"} onClick={() => setColorBy("state")}>
                    State
                  </button>
                </span>
              </div>
              <div className="legend">
                {colorBy === "group"
                  ? [...groups.map((g) => [g, groupColor(g), groupLabel(g)]), ["heading_in", AMBER, "Heading in (any group)"]].map(([k, c, l]) => (
                      <span key={k}>
                        <span className="dot" style={{ background: c }} aria-hidden="true" />
                        {l}
                      </span>
                    ))
                  : STATUSES.map((s) => (
                      <span key={s}>
                        <span className="dot" style={{ background: STATUS_COLOR[s] }} aria-hidden="true" />
                        {STATUS_LABEL[s]}
                      </span>
                    ))}
              </div>
              <button type="button" className="btn" style={{ marginTop: 10 }} onClick={() => setFit(fit + 1)}>
                Show the whole harbour
              </button>
            </details>
          </div>
        </div>
      )}

      <div className="now-below">
        <section className="section" aria-labelledby="groups-h">
          <div className="section-head">
            <h2 id="groups-h">In port by group</h2>
          </div>
          <InPortByGroup rows={rows} active={filter.group} onPick={(g) => setFilter({ ...filter, group: filter.group === g ? "all" : g })} />
        </section>

        <section className="section" aria-labelledby="hours-h">
          <ArrivalsByHour visits={visits} merchantOnly={filter.merchantOnly} />
        </section>
      </div>
    </>
  );
}

// Every stored run the page knows, newest first. The long list loads once; each newer run joins it,
// so a page left open keeps up.
function useRuns(newest: RunInfo | null): { runs: RunInfo[]; list: ApiState<RunInfo[]> } {
  const list = useApi<RunInfo[]>(`/forecast/runs?limit=${RUNS_LOADED}`);
  const [joined, setJoined] = useState<RunInfo[]>([]);
  useEffect(() => {
    if (newest) setJoined((runs) => withRun(runs, newest));
  }, [newest]);
  return { runs: useMemo(() => joined.reduce(withRun, list.data ?? []), [joined, list.data]), list };
}

function FreshnessMessage({ state, earlier, error, retry }: {
  state: Freshness; earlier: boolean | null; error: string | null; retry: () => void;
}) {
  const text = freshnessText(state, now(), earlier);
  if (!text) return null;
  if (state.kind === "no_runs") return <p className="message" style={{ marginBottom: 16 }} role="status">{text}</p>;
  const [first, ...rest] = text;
  return (
    <div className="banner stale" role="alert">
      <strong>{first}</strong> {rest.join(" ")}
      {state.kind === "run_unknown" && (
        <>
          {error}{" "}
          <button type="button" className="btn" onClick={retry}>
            Try again
          </button>
        </>
      )}
    </div>
  );
}

function SelectedCard({ v, f, paused, onClose, onZoom, onOpen }: {
  v: LiveVessel; f: ForecastVessel | null; paused: boolean; onClose: () => void; onZoom: () => void; onOpen: () => void;
}) {
  const detail = useApi<VesselDetail>(`/vessels/${v.mmsi}`);
  const p = detail.data?.profile ?? null;
  const size = v.length === null ? "not sent" : v.width ? `${v.length} × ${v.width} m` : `${v.length} m`;
  const draught = p?.draught_min == null ? "not sent" : p.draught_min === p.draught_max ? `${p.draught_min} m` : `${p.draught_min} to ${p.draught_max} m`;
  return (
    <section className="float selected-card" aria-labelledby="sel-h">
      <button type="button" className="close" onClick={onClose} aria-label="Close the selected vessel">
        ×
      </button>
      <h2 id="sel-h">{v.name ?? `MMSI ${v.mmsi}`}</h2>
      <p className="small">
        <span className="dot" style={{ background: groupColor(v.group), marginRight: 6 }} aria-hidden="true" />
        {kindText(v.group, v.ship_type)}
      </p>
      <p style={{ marginTop: 8 }}>
        <strong>{STATUS_LABEL[v.status]}</strong>
        <span className="small">, position {clock(v.position_ts)}</span>
        {f?.eta && !paused && <span>, our ETA {clock(f.eta)}{f.range_min !== null ? ` ±${f.range_min} min` : ""}</span>}
        {f?.eta && paused && <span className="small">, ETA {clock(f.eta)} from the run at {clock(f.scored_at)}, paused</span>}
      </p>
      <div className="quad">
        <div>
          <div className="label">Speed</div>
          <div className="value">{v.sog === null ? "none" : `${v.sog} kn`}</div>
        </div>
        <div>
          <div className="label">Course</div>
          <div className="value">{v.cog === null ? "none" : `${Math.round(v.cog)}°`}</div>
        </div>
        <div>
          <div className="label">Visits</div>
          <div className="value">{detail.data ? detail.data.visits : "none"}</div>
        </div>
        <div>
          <div className="label">Usual stay</div>
          <div className="value">{detail.data?.usual_stay_min ? duration(detail.data.usual_stay_min) : "none"}</div>
        </div>
      </div>
      <dl className="kv">
        <dt>Flag</dt>
        <dd>{v.flag ?? "unknown"}</dd>
        <dt>Size</dt>
        <dd>{size}</dd>
        <dt>Draught</dt>
        <dd>{draught}</dd>
        <dt>IMO</dt>
        <dd>{v.imo ?? "not sent"}</dd>
        <dt>Destination</dt>
        <dd>{p?.destinations?.[0] ?? "none sent"}</dd>
        <dt>Last seen</dt>
        <dd>{dayClock(v.position_ts)}</dd>
      </dl>
      <div className="actions">
        <button type="button" className="btn" onClick={onZoom}>
          Zoom to vessel
        </button>
        <button type="button" className="btn primary" onClick={onOpen}>
          Open vessel
        </button>
      </div>
    </section>
  );
}

function InPortByGroup({ rows, active, onPick }: { rows: LiveVessel[]; active: string; onPick: (g: string) => void }) {
  const inPort = rows.filter((v) => v.status === "in_port");
  const counts = countBy(inPort, (v) => v.group);
  const max = Math.max(1, ...Object.values(counts));
  const present = GROUP_ORDER.filter((g) => counts[g]);
  if (!rows.length) return <p className="note">No vessels in the port box.</p>;
  return (
    <div className="group-bars" role="group" aria-label="Vessels in port by group; select one to show only it">
      {present.map((g) => (
        <button key={g} type="button" aria-pressed={active === g} onClick={() => onPick(g)} title={GROUP_NOTE[g]}>
          <span style={{ display: "inline-flex", alignItems: "center", gap: 6 }}>
            <span className="dot" style={{ background: groupColor(g) }} aria-hidden="true" />
            {groupLabel(g)}
          </span>
          <span className="track" aria-hidden="true">
            <span style={{ width: `${(counts[g] / max) * 100}%`, background: groupColor(g) }} />
          </span>
          <span className="num">{counts[g]}</span>
        </button>
      ))}
      <p className="small" style={{ marginTop: 6 }}>
        {inPort.length} in port. Select a group to show only it on the map and in the list.
      </p>
    </div>
  );
}

function ArrivalsByHour({ visits, merchantOnly }: { visits: ApiState<Visit[]>; merchantOnly: boolean }) {
  const today = weekday(now());
  const data = useMemo(() => {
    if (!visits.data) return null;
    const rows = merchantOnly ? visits.data.filter((v) => v.merchant) : visits.data;
    return arrivalsByHour(rows, today);
  }, [visits.data, merchantOnly, today]);
  const current = Number(new Intl.DateTimeFormat("en-GB", { timeZone: "Europe/Copenhagen", hour: "2-digit", hourCycle: "h23" }).format(now()));
  const name = WEEKDAYS[today];
  return (
    <>
      <div className="section-head">
        <h2 id="hours-h">{name} arrivals by hour</h2>
      </div>
      {visits.loading && <Loading what="the visits" />}
      {visits.error && <Failed error={visits.error} retry={visits.retry} />}
      {data && data.days > 0 && visits.data && (
        <>
          <p className="note" style={{ marginBottom: 8 }}>
            About {Math.round(data.perDay)} {merchantOnly ? "merchant " : ""}arrivals on a {name}, average of {data.days} {name}s from{" "}
            {day(visits.data.find((v) => v.known_arrival)?.arrival ?? visits.data[0].arrival)} to {day(visits.data[visits.data.length - 1].arrival)}. Known arrivals only. The amber bar is the current hour.
          </p>
          <BarChart
            bars={data.perHour.map((v, h) => ({
              label: `${String(h).padStart(2, "0")}:00`,
              value: v,
              tick: h % 3 === 0 ? String(h).padStart(2, "0") : "",
              color: h === current ? AMBER : undefined,
            }))}
            summary={`Average ${merchantOnly ? "merchant " : ""}arrivals per hour on a ${name}, ${data.perDay.toFixed(1)} per day.`}
            valueLabel="average arrivals"
            height={130}
            format={(v) => v.toFixed(2)}
          />
        </>
      )}
    </>
  );
}
