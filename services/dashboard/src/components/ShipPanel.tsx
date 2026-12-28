// The panel beside the map: the search and the filters, the late gauge, and the ships of the run,
// those coming in first, each with its two ETAs and whether it may have to wait.

import { Fragment, type ReactNode } from "react";
import { GROUP_NOTE, LATE_COLOR, NO_ETA_TYPES, NO_TYPE, STATUS_COLOR, STATUS_LABEL, typeName } from "../groups.ts";
import { gauge, gaugeText, type EtaState } from "../logic/late.ts";
import type { Freshness, Wait } from "../logic/now.ts";
import {
  coming, counts, emptyText, etaCells, nameOf, noShipsText, others, SHOWS, type LiveFilter, type Ship, type Show,
} from "../logic/ships.ts";
import { LateGauge } from "./LateGauge.tsx";
import { Failed, Loading } from "./State.tsx";

const FILTER_LABEL: Record<Show, string> = {
  all: "All", heading_in: "Coming in", late: "Late", waiting_off_port: "Waiting", leaving: "Leaving", in_port: "In port",
};

interface Props {
  // Every ship of the run, and the ones the filters leave: the map draws those too
  ships: Ship[];
  shown: Ship[];
  filter: LiveFilter;
  onFilter: (f: LiveFilter) => void;
  etas: EtaState;
  fresh: Freshness["kind"];
  waitOf: (s: Ship) => Wait | null;
  // The request that keeps the ETAs away, if one failed
  failed: { error: string; retry: () => void } | null;
  selected: number | null;
  hovered: number | null;
  onSelect: (mmsi: number, byKeyboard: boolean) => void;
  onHover: (mmsi: number | null) => void;
}

export function ShipPanel({ ships, shown, filter, onFilter, etas, fresh, waitOf, failed, selected, hovered, onSelect, onHover }: Props) {
  // The gauge counts every ship of the run, whatever the filters show
  const g = gauge(ships.flatMap((s) => (s.judged ? [{ merchant: s.v.merchant, verdict: s.judged.verdict }] : [])));
  const words = gaugeText(etas, g, noShipsText(fresh));
  const lateKnown = words.level !== null;
  const count = counts(ships, filter, lateKnown);
  const empty = emptyText(ships, filter, lateKnown);
  const incoming = coming(shown);
  const showsIncoming = filter.show === "all" || filter.show === "heading_in" || filter.show === "late";

  const row = (s: Ship, className: string, children: ReactNode) => (
    <li key={s.v.mmsi}>
      <button
        type="button"
        className={`ship-row ${className}${hovered === s.v.mmsi ? " hover" : ""}`}
        aria-current={selected === s.v.mmsi ? "true" : undefined}
        // A click without a click count is Enter or Space
        onClick={(e) => onSelect(s.v.mmsi, e.detail === 0)}
        onMouseEnter={() => onHover(s.v.mmsi)}
        onMouseLeave={() => onHover(null)}
        onFocus={() => onHover(s.v.mmsi)}
        onBlur={() => onHover(null)}
      >
        {children}
      </button>
    </li>
  );

  return (
    <section className="ship-panel" aria-label="Ships">
      <div className="ship-controls">
        <div className="ship-search">
          <label>
            <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
              <circle cx="11" cy="11" r="7" />
              <path d="m20 20-4-4" />
            </svg>
            <input
              type="search"
              aria-label="Find a ship"
              placeholder="Ship name or MMSI"
              value={filter.q}
              onChange={(e) => onFilter({ ...filter, q: e.target.value })}
            />
          </label>
          <button
            type="button"
            title={GROUP_NOTE.merchant}
            aria-pressed={filter.merchantOnly}
            onClick={() => onFilter({ ...filter, merchantOnly: !filter.merchantOnly })}
          >
            Merchant only
          </button>
        </div>
        <div className="ship-filters" role="group" aria-label="Filter ships">
          {SHOWS.map((show) => (
            <button key={show} type="button" aria-pressed={filter.show === show} onClick={() => onFilter({ ...filter, show })}>
              <span className="count">
                {show !== "all" && <span className="dot" style={{ background: show === "late" ? LATE_COLOR : STATUS_COLOR[show] }} aria-hidden="true" />}
                {count[show]}
              </span>
              <span>{FILTER_LABEL[show]}</span>
            </button>
          ))}
        </div>
        {filter.type !== null && (
          <button type="button" className="ship-chip" onClick={() => onFilter({ ...filter, type: null })}>
            {filter.type === NO_TYPE ? filter.type : `Type: ${filter.type}`} <span aria-hidden="true">×</span>
            <span className="visually-hidden">, show every type</span>
          </button>
        )}
        <p className="visually-hidden" aria-live="polite">
          {ships.length ? `${shown.length} of ${ships.length} ships shown` : ""}
        </p>
      </div>

      <LateGauge text={words} late={g.late} />

      <div className="ship-list">
        {failed && <Failed title="The ETAs could not be loaded" error={failed.error} retry={failed.retry} />}
        {!ships.length ? (
          etas === "loading" ? <Loading what="the ships" /> : <p className="ship-empty">{noShipsText(fresh)}</p>
        ) : (
          <>
            {showsIncoming && (
              <>
                <div className="eta-head">
                  <h2>Coming in</h2>
                  <span aria-hidden="true">Provided ETA</span>
                  <span aria-hidden="true">Predicted ETA</span>
                </div>
                {incoming.length > 0 && (
                  <p className="eta-note">
                    The ship's own ETA is often its berth time. Ours is when it enters the harbour, typically 40 to 55 min earlier.
                  </p>
                )}
                <ul>{incoming.map((s) => row(s, "coming", <Incoming s={s} etas={etas} wait={waitOf(s)} />))}</ul>
              </>
            )}
            {empty && <p className="ship-empty">{empty}</p>}
            {others(shown).map((group) => (
              <Fragment key={group.status}>
                <h2 className="ship-group">{STATUS_LABEL[group.status]}</h2>
                <ul>
                  {group.ships.map((s) =>
                    row(s, "", (
                      <>
                        <span className="dot" style={{ background: STATUS_COLOR[s.v.status] }} aria-hidden="true" />
                        <span className="name">{nameOf(s.v)}</span>
                        <span className="small">{typeName(s.v.ship_type)}</span>
                      </>
                    )),
                  )}
                </ul>
              </Fragment>
            ))}
          </>
        )}
      </div>
    </section>
  );
}

function Incoming({ s, etas, wait }: { s: Ship; etas: EtaState; wait: Wait | null }) {
  const cells = etaCells(s, etas);
  return (
    <>
      <span>
        <span className="name">{nameOf(s.v)}</span>
        <span className="small">
          {typeName(s.v.ship_type)}
          {s.f && `, ${s.f.distance_nm.toFixed(1)} nm out`}
        </span>
      </span>
      {cells ? (
        <>
          <span>
            <span className="visually-hidden">Provided ETA </span>
            <span className="time">{cells.provided.time}</span>
            <span className="small">{cells.provided.note}</span>
          </span>
          <span className={etas === "paused" ? "paused" : undefined}>
            <span className="visually-hidden">Predicted ETA </span>
            <span className="time">
              <strong>{cells.predicted.time}</strong> <span className="range">{cells.predicted.range}</span>
            </span>
            <span className={`gap${cells.late ? " late" : ""}`}>{cells.predicted.note}</span>
          </span>
        </>
      ) : (
        <span className="not-predicted">
          <strong>Not predicted</strong>
          {NO_ETA_TYPES.includes(s.v.ship_type ?? "") && (
            <span className="small">Pilot boats, tugs, port tenders and rescue vessels get no ETA.</span>
          )}
        </span>
      )}
      <span className={`wait${wait?.answer === "May have to wait." ? " maybe" : ""}`}>
        {wait && (
          <>
            <strong>{wait.answer}</strong> {wait.why}
          </>
        )}
      </span>
    </>
  );
}
