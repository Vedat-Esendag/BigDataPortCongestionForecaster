import { useEffect, useMemo, useState } from "react";
import type { EtaLive, ForecastVessel, LiveVessel, RunInfo, StatDocument, Status, VesselDetail, Visit } from "../api.ts";
import { useOpenVessel } from "../App.tsx";
import { BarChart } from "../components/BarChart.tsx";
import { HarbourMap, type ColorBy, type MapFocus } from "../components/HarbourMap.tsx";
import { Failed, Loading } from "../components/State.tsx";
import {
  AMBER, byGroupOrder, GROUP_NOTE, GROUP_ORDER, groupColor, groupLabel, kindText, STATUS_COLOR,
  STATUS_LABEL,
} from "../groups.ts";
import {
  addressOf, arrivalsByHour, countBy, etaView, freshness, freshnessText, headText, lastPosition, listOrder,
  matchesFilter, replayRuns, runInAddress, withRun, type Freshness, type LiveFilter, type LiveShare,
} from "../logic/now.ts";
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
  const runs = useRuns(lastRun);
  const visits = useApi<Visit[]>("/visits");
  const liveCheck = useApi<StatDocument<EtaLive>>("/stats/eta_live");

  const [filter, setFilter] = useState<LiveFilter>({ q: "", status: "all", group: "all", merchantOnly: false });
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
  const shown = useMemo(() => rows.filter((v) => matchesFilter(v, filter)).sort(listOrder), [rows, filter]);
  const state: Freshness = replay ? { kind: "current" } : freshness(live.data, newest, lastPosition(runs), now());
  // While the positions or the runs are old, the last run's ETAs are shown greyed, as paused
  const paused = state.kind !== "current" && state.kind !== "loading";
  const forecastRun = forecast.data?.[0]?.scored_at ?? null;
  const etaByVessel = useMemo(() => new Map((forecast.data ?? []).map((f) => [f.mmsi, f])), [forecast.data]);
  const coming = (forecast.data ?? []).filter((f) => f.status === "heading_in");
  const share: LiveShare | null = liveCheck.data
    ? {
        inside: liveCheck.data.data.summary.all.inside_range,
        n: liveCheck.data.data.summary.all.with_range,
        maxLeadMin: liveCheck.data.data.summary.range.max_lead_min,
      }
    : null;
  const sel = rows.find((v) => v.mmsi === selected) ?? null;
  const zoomTo = (mmsi: number) => setFocus({ mmsi, n: Date.now() });

  const statusCounts = countBy(rows, (v) => v.status);
  const merchantCount = rows.filter((v) => v.merchant).length;
  const groups = [...new Set(rows.map((v) => v.group))].sort(byGroupOrder);

  const head = (
    <div className="page-head">
      <div>
        <h1>Harbour</h1>
        <p className="lede">{headText(rows)}</p>
      </div>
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
              : "The map and the list show that run's vessels and ETAs."}
          </span>
          <button type="button" className="btn" onClick={() => showRun(null)}>
            Back to live
          </button>
        </div>
      )}

      <FreshnessMessage state={state} error={newest.error} retry={newest.retry} />

      {live.error && !live.data ? (
        <Failed title="The map and the list could not be loaded" error={live.error} retry={live.retry} />
      ) : (
        <div className="now-grid">
          <section className="vessel-list" aria-labelledby="list-h">
            <div className="vessel-list-controls">
              <h2 id="list-h" className="visually-hidden">
                Vessels
              </h2>
              <label className="field">
                Find a vessel
                <input
                  type="search"
                  placeholder="Name or MMSI"
                  value={filter.q}
                  onChange={(e) => setFilter({ ...filter, q: e.target.value })}
                />
              </label>
              <div className="chips" role="group" aria-label="State">
                <button type="button" className="chip" aria-pressed={filter.status === "all"} onClick={() => setFilter({ ...filter, status: "all" })}>
                  All {rows.length}
                </button>
                {STATUSES.filter((s) => statusCounts[s]).map((s) => (
                  <button
                    key={s}
                    type="button"
                    className="chip"
                    aria-pressed={filter.status === s}
                    onClick={() => setFilter({ ...filter, status: filter.status === s ? "all" : s })}
                  >
                    <span className="dot" style={{ background: STATUS_COLOR[s] }} aria-hidden="true" />
                    {STATUS_LABEL[s]} {statusCounts[s]}
                  </button>
                ))}
              </div>
              <label className="field">
                Group
                <select value={filter.group} onChange={(e) => setFilter({ ...filter, group: e.target.value })}>
                  <option value="all">All groups</option>
                  {groups.map((g) => (
                    <option key={g} value={g}>
                      {groupLabel(g)}
                    </option>
                  ))}
                </select>
              </label>
              <label className="check">
                <input type="checkbox" checked={filter.merchantOnly} onChange={(e) => setFilter({ ...filter, merchantOnly: e.target.checked })} />
                <span>Merchant only ({merchantCount}): cargo, tanker or passenger, 50 m or longer, apart from a few vessels set by hand</span>
              </label>
            </div>
            <p className="small" style={{ padding: "8px 12px 4px" }} aria-live="polite">
              {live.loading ? "Loading" : `${shown.length} of ${rows.length} shown`}
            </p>
            <ul>
              {shown.map((v) => {
                const f = etaByVessel.get(v.mmsi);
                return (
                  <li key={v.mmsi}>
                    <button
                      type="button"
                      className={`vessel-row${hovered === v.mmsi ? " hover" : ""}`}
                      aria-current={selected === v.mmsi ? "true" : undefined}
                      onClick={() => {
                        setSelected(v.mmsi);
                        zoomTo(v.mmsi);
                      }}
                      onMouseEnter={() => setHovered(v.mmsi)}
                      onMouseLeave={() => setHovered(null)}
                      onFocus={() => setHovered(v.mmsi)}
                      onBlur={() => setHovered(null)}
                    >
                      <span
                        className="dot"
                        style={{ background: colorBy === "state" ? STATUS_COLOR[v.status] : v.status === "heading_in" ? AMBER : groupColor(v.group), width: v.merchant ? 12 : 9, height: v.merchant ? 12 : 9 }}
                        aria-hidden="true"
                      />
                      <span style={{ minWidth: 0 }}>
                        <span className="name">{v.name ?? `MMSI ${v.mmsi}`}</span>
                        <span className="sub">
                          {kindText(v.group, v.ship_type)}
                        </span>
                      </span>
                      <span className={`right${v.status === "heading_in" && !paused ? " in" : ""}`}>
                        {v.status === "heading_in" && f?.eta && !paused ? `ETA ${clock(f.eta)}` : STATUS_LABEL[v.status]}
                      </span>
                    </button>
                  </li>
                );
              })}
              {live.data && !shown.length && (
                <li className="note" style={{ padding: 12 }}>
                  {rows.length ? "No vessel matches. Clear the search or the filters." : "No vessel was in the port box in this run."}
                </li>
              )}
            </ul>
          </section>

          <div className="map-wrap">
            <HarbourMap
              vessels={shown}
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
        <section className="section" aria-labelledby="coming-h">
          <div className="section-head">
            <h2 id="coming-h">Coming in</h2>
            <span className="small">{forecast.data ? `${coming.length} heading in` : ""}</span>
          </div>
          {paused && coming.length > 0 && forecastRun && (
            <p className="note" style={{ marginBottom: 6 }}>
              These ETAs are from the run at {dayClock(forecastRun)}, which is out of date. They are paused until new runs come in.
            </p>
          )}
          {forecast.loading && <Loading what="the ETAs" />}
          {forecast.error && <Failed error={forecast.error} retry={forecast.retry} />}
          {coming.map((f) => (
            <ComingRow
              key={f.mmsi}
              f={f}
              share={share}
              paused={paused}
              onPick={() => {
                setSelected(f.mmsi);
                zoomTo(f.mmsi);
              }}
            />
          ))}
          {forecast.data && !coming.length && (
            <NobodyComing lastRun={lastRun} runs={runs} replay={replay} stale={paused} onReplay={showRun} />
          )}
        </section>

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
function useRuns(newest: RunInfo | null): RunInfo[] {
  const stored = useApi<RunInfo[]>(`/forecast/runs?limit=${RUNS_LOADED}`);
  const [joined, setJoined] = useState<RunInfo[]>([]);
  useEffect(() => {
    if (newest) setJoined((runs) => withRun(runs, newest));
  }, [newest]);
  return useMemo(() => joined.reduce(withRun, stored.data ?? []), [joined, stored.data]);
}

function FreshnessMessage({ state, error, retry }: { state: Freshness; error: string | null; retry: () => void }) {
  const text = freshnessText(state, now());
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

function ComingRow({ f, share, paused, onPick }: {
  f: ForecastVessel; share: LiveShare | null; paused: boolean; onPick: () => void;
}) {
  const view = etaView(f, share);
  return (
    <button type="button" className={`coming-row${paused ? " paused" : ""}`} onClick={onPick}>
      <span>
        <span className="cond" style={{ fontWeight: 600, fontSize: 17, display: "block" }}>{f.name ?? `MMSI ${f.mmsi}`}</span>
        <span className="small">
          {groupLabel(f.group)}, {f.distance_nm.toFixed(1)} nm out{f.sog !== null ? ` at ${f.sog} kn` : ""}
        </span>
      </span>
      <span>
        <span className="label">{paused ? `Our ETA from the ${clock(f.scored_at)} run, paused` : "Our ETA"}</span>
        <span className="eta">{f.eta ? clock(f.eta) : "none"}</span>
        {view.range && <span> {view.range}</span>}
      </span>
      <span>
        <span className="label">{view.crewPassed ? "Crew ETA (already passed)" : "Crew ETA"}</span>
        <span className={view.crewPassed ? "passed" : undefined}>{f.crew_eta ? dayClock(f.crew_eta) : "none sent"}</span>
      </span>
      <span className="small">{view.note}</span>
    </button>
  );
}

function NobodyComing({ lastRun, runs, replay, stale, onReplay }: {
  lastRun: RunInfo | null; runs: RunInfo[]; replay: string | null; stale: boolean; onReplay: (run: string) => void;
}) {
  const earlier = replayRuns(runs).filter((r) => r.scored_at !== replay);
  const [pick, setPick] = useState<string>("");
  const choice = pick || earlier[0]?.scored_at || "";
  return (
    <div className="message" role="status">
      <strong>No vessels heading in</strong>
      {replay
        ? "No vessel was heading in in this run."
        : stale
          ? `None in the last run${lastRun ? ` (${clock(lastRun.scored_at)})` : ""}, which is out of date: see the warning above.`
          : `The feed and the ETA job are running${lastRun ? `; the last run was at ${clock(lastRun.scored_at)}` : ""}. Esbjerg is often quiet for hours, even in daytime.`}
      {earlier.length > 0 && (
        <div style={{ display: "flex", flexWrap: "wrap", gap: 8, alignItems: "flex-end", marginTop: 10 }}>
          <label className="field">
            Earlier runs with vessels heading in
            <select value={choice} onChange={(e) => setPick(e.target.value)}>
              {earlier.slice(0, 50).map((r) => (
                <option key={r.scored_at} value={r.scored_at}>
                  {dayClock(r.scored_at)}, {r.heading_in} heading in
                </option>
              ))}
            </select>
          </label>
          <button type="button" className="btn primary" onClick={() => onReplay(choice)}>
            Show an earlier run
          </button>
        </div>
      )}
    </div>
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
