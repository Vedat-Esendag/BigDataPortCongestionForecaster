import { useEffect, useMemo, useState } from "react";
import type { ForecastVessel, LiveVessel, RunInfo, Visit } from "../api.ts";
import { useOpenVessel } from "../App.tsx";
import { BarChart } from "../components/BarChart.tsx";
import { HarbourMap } from "../components/HarbourMap.tsx";
import { RunButtons } from "../components/RunButtons.tsx";
import { ShipCard } from "../components/ShipCard.tsx";
import { ShipPanel } from "../components/ShipPanel.tsx";
import { Failed, Loading } from "../components/State.tsx";
import { AMBER } from "../groups.ts";
import {
  addressOf, arrivalsByHour, freshness, freshnessText, headText, lastPosition, missedRuns, portLimits, replayRuns,
  runInAddress, waitText, withRun, type Freshness,
} from "../logic/now.ts";
import { etaState, noShipsText, rowsOfRun, shipsOf, shown, typeCounts, type LiveFilter, type Ship } from "../logic/ships.ts";
import { RUNS_LOADED } from "../settings.ts";
import { day, dayClock, hour, now, weekday, WEEKDAYS } from "../time.ts";
import { useApi, type ApiState } from "../useApi.ts";

const POLL = 60_000;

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

  const [filter, setFilter] = useState<LiveFilter>({ q: "", show: "all", type: null, merchantOnly: false });
  const [selected, setSelected] = useState<number | null>(null);
  const [byKeyboard, setByKeyboard] = useState(false);
  const [hovered, setHovered] = useState<number | null>(null);
  // Another run has other ships and types: let the picked ones go. The search and the filters stay.
  const [shownRun, setShownRun] = useState(replay);
  if (shownRun !== replay) {
    setShownRun(replay);
    setSelected(null);
    setFilter({ ...filter, type: null });
  }

  const rows = live.data ?? [];
  const state: Freshness = replay ? { kind: "current" } : freshness(live, newest, lastPosition(runs), now());
  // A replay asks for one run by its time, so its ETAs always fit its ships
  const etaRows = replay ? forecast.data : rowsOfRun(rows, forecast.data, runs);
  const noEtas = !etaRows && rows.length ? (forecast.error ?? live.error) : null;
  const etas = etaState(live.data, etaRows, noEtas !== null, state.kind);
  const ships = useMemo(() => shipsOf(live.data ?? [], etaRows, etas), [live.data, etaRows, etas]);
  const visible = useMemo(() => shown(ships, filter), [ships, filter]);
  const limits = useMemo(() => (visits.data ? portLimits(visits.data) : null), [visits.data]);
  // Who is in port now? While the ships are old nobody knows, so nobody knows the wait either
  const waitOf = (s: Ship) =>
    state.kind === "loading" || visits.loading ? null : waitText(s.v.merchant, rows, state.kind === "current" ? limits : null);
  // The card of the selected ship. It closes for good when a filter hides the ship. Not the Late filter
  // while the ETAs of a new run are on their way: for that moment no ship counts as late.
  const waiting = filter.show === "late" && etas === "loading";
  const chosen = (waiting ? ships : visible).find((s) => s.v.mmsi === selected) ?? null;
  if (selected !== null && !chosen) setSelected(null);
  // A second click on the same ship lets it go
  const select = (mmsi: number | null, withKeyboard = false) => {
    setSelected(mmsi === selected ? null : mmsi);
    setByKeyboard(withKeyboard);
  };
  const closeCard = (withKeyboard: boolean) => {
    // The focus would go with the card: bring it back to the ship in the list
    if (withKeyboard) document.querySelector<HTMLElement>('.ship-row[aria-current="true"]')?.focus();
    setSelected(null);
  };
  const again = () => {
    live.retry();
    forecast.retry();
  };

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
      <div className="now-screen">
        {head}

        {replay && (
          <div className="replay-label" role="status">
            <strong>Replay of {dayClock(replay)}, not live.</strong>
            {live.data && (
              <span>
                {rows.length
                  ? `The map and the list show that run's ships${etaRows ? " and ETAs" : ""}.`
                  : "No ships in this run: the live feed was silent then."}
              </span>
            )}
            <button type="button" className="btn" onClick={() => showRun(null)}>
              Back to live
            </button>
          </div>
        )}

        <FreshnessMessage
          state={state}
          earlier={list.data ? replayRuns(runs).length > 0 : null}
          failed={state.kind === "run_unknown" ? newest : state.kind === "ships_unknown" ? { error: live.error, retry: again } : null}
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
              // The message above the page already says it when the ships failed too
              failed={noEtas === null || state.kind === "ships_unknown" ? null : { error: noEtas, retry: again }}
              selected={selected}
              hovered={hovered}
              onSelect={select}
              onHover={setHovered}
            />

            <div className="map-wrap">
              <HarbourMap
                ships={visible}
                etas={etas}
                run={replay}
                all={live.data}
                selected={selected}
                hovered={hovered}
                onSelect={select}
                onHover={setHovered}
              />
              {chosen && (
                <ShipCard
                  ship={chosen}
                  etas={etas}
                  period={visits.data?.length ? `${day(visits.data[0].arrival)} to ${day(visits.data[visits.data.length - 1].arrival)}` : null}
                  byKeyboard={byKeyboard}
                  onClose={closeCard}
                  onOpen={() => openVessel(chosen.v.mmsi)}
                />
              )}
              <aside className="float weather" aria-label="Weather">
                <strong>Weather is not in these ETAs.</strong>
                <p>Live wind and wave readings are not connected yet.</p>
              </aside>
            </div>
          </div>
        )}
      </div>

      <div className="now-below">
        <section className="section" aria-labelledby="types-h">
          <h2 id="types-h">Ships by type</h2>
          {ships.length ? (
            <ShipsByType ships={ships} picked={filter.type} onPick={(type) => setFilter({ ...filter, type: type === filter.type ? null : type })} />
          ) : live.loading ? (
            <Loading what="the ships" />
          ) : (
            <p className="note">{live.data ? noShipsText(state.kind) : "The ships could not be loaded."}</p>
          )}
        </section>

        <section className="section" aria-labelledby="hours-h">
          <ArrivalsByHour visits={visits} merchantOnly={filter.merchantOnly} replay={replay} />
        </section>
      </div>
    </>
  );
}

// Every stored run the page knows, newest first. The long list loads when the page opens and is not
// polled: each newer run joins it, so a page left open keeps up. Only when the page missed runs,
// because the computer slept, it loads again.
function useRuns(newest: RunInfo | null): { runs: RunInfo[]; list: ApiState<RunInfo[]> } {
  const list = useApi<RunInfo[]>(`/forecast/runs?limit=${RUNS_LOADED}`);
  const [joined, setJoined] = useState<RunInfo[]>([]);
  useEffect(() => {
    if (newest) setJoined((runs) => withRun(runs, newest));
  }, [newest]);
  const runs = useMemo(() => joined.reduce(withRun, list.data ?? []), [joined, list.data]);
  const missed = useMemo(() => missedRuns(runs, list.data), [runs, list.data]);
  useEffect(() => {
    if (missed) list.retry();
    // `newest` is new every minute: try again then, should this request fail
  }, [missed, newest]);
  return { runs, list };
}

function FreshnessMessage({ state, earlier, failed }: {
  // `failed`: the request behind the message, when it is about one
  state: Freshness; earlier: boolean | null; failed: { error: string | null; retry: () => void } | null;
}) {
  const text = freshnessText(state, now(), earlier);
  if (!text) return null;
  if (state.kind === "no_runs") return <p className="message" style={{ marginBottom: 16 }} role="status">{text}</p>;
  const [first, ...rest] = text;
  // The age, in brackets, is new every minute. Not for screen readers: they would read it all again
  const [said, age] = first.split(/(?= \()/);
  return (
    <div className="banner stale" role="alert">
      <strong>
        {said}
        {age && <span aria-hidden="true">{age}</span>}
      </strong>{" "}
      {rest.join(" ")}
      {failed && (
        <>
          {" "}
          {failed.error}{" "}
          <button type="button" className="btn" onClick={failed.retry}>
            Try again
          </button>
        </>
      )}
    </div>
  );
}

// Every ship of the run, whatever the filters show. A type filters the list and the map.
function ShipsByType({ ships, picked, onPick }: { ships: Ship[]; picked: string | null; onPick: (type: string) => void }) {
  const types = typeCounts(ships);
  return (
    <>
      <p className="note">Select a type to show only those ships in the list and on the map.</p>
      <div className="type-bars" role="group" aria-labelledby="types-h">
        {types.map(([type, n]) => (
          <button key={type} type="button" aria-pressed={type === picked} onClick={() => onPick(type)}>
            <span>{type}</span>
            <span className="bar" style={{ width: `${(100 * n) / types[0][1]}%` }} aria-hidden="true" />
            <strong>{n}</strong>
          </button>
        ))}
      </div>
    </>
  );
}

// The weekday and the hour of the run the page shows: a replayed one, else the present time
function ArrivalsByHour({ visits, merchantOnly, replay }: { visits: ApiState<Visit[]>; merchantOnly: boolean; replay: string | null }) {
  const at = replay ? Date.parse(replay) : now();
  const today = weekday(at);
  const data = useMemo(() => {
    if (!visits.data) return null;
    const rows = merchantOnly ? visits.data.filter((v) => v.merchant) : visits.data;
    return arrivalsByHour(rows, today);
  }, [visits.data, merchantOnly, today]);
  const name = WEEKDAYS[today];
  return (
    <>
      <h2 id="hours-h">{name} arrivals by hour</h2>
      {visits.loading && <Loading what="the visits" />}
      {visits.error && <Failed error={visits.error} retry={visits.retry} />}
      {data && data.days > 0 && visits.data && (
        <>
          <p className="note">
            About {Math.round(data.perDay)} {merchantOnly ? "merchant " : ""}arrivals on a {name}, average of {data.days} {name}s from{" "}
            {day(visits.data.find((v) => v.known_arrival)?.arrival ?? visits.data[0].arrival)} to {day(visits.data[visits.data.length - 1].arrival)}. Known arrivals only. The amber bar is {replay ? "the hour of this run" : "the current hour"}.
          </p>
          <BarChart
            bars={data.perHour.map((v, h) => ({
              label: `${String(h).padStart(2, "0")}:00`,
              value: v,
              tick: h % 3 === 0 ? String(h).padStart(2, "0") : "",
              color: h === hour(at) ? AMBER : undefined,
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
