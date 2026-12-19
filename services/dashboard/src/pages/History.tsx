import { useMemo, useState } from "react";
import type { Visit } from "../api.ts";
import { useOpenVessel } from "../App.tsx";
import { BarChart } from "../components/BarChart.tsx";
import { Empty, Failed, Loading } from "../components/State.tsx";
import { byGroupOrder, GROUP_NOTE, groupColor, groupLabel, kindText } from "../groups.ts";
import {
  arrivalsPerDay, BLOCKS, cards, heatmap, inCell, inGroup, inPeriod, inPortOnDay, monthShort,
  periods, stayBins, visitsByGroup, type Period,
} from "../logic/history.ts";
import { clock, dateKey, dayClock, duration, plural, weekdayDay, WEEKDAYS, WEEKDAYS_SHORT } from "../time.ts";
import { useApi } from "../useApi.ts";

// What the details column shows: the visits behind whatever was selected.
type Selection =
  | { kind: "arrivals" }
  | { kind: "vessels" }
  | { kind: "stays" }
  | { kind: "day"; date: string }
  | { kind: "cell"; wd: number; block: number }
  | { kind: "stayBin"; index: number }
  | { kind: "group"; group: string };

export default function History() {
  const visits = useApi<Visit[]>("/visits");
  const [periodId, setPeriodId] = useState("all");
  const [group, setGroup] = useState("merchant");
  const [selection, setSelection] = useState<Selection | null>(null);

  const all = visits.data ?? [];
  const presets = useMemo(() => periods(all), [all]);
  const period = presets.find((p) => p.id === periodId) ?? presets[0];
  const inPeriodAll = useMemo(() => (period ? inPeriod(all, period) : []), [all, period]);
  const rows = useMemo(() => inGroup(inPeriodAll, group), [inPeriodAll, group]);
  const c = useMemo(() => cards(rows), [rows]);
  // As on the board: with nothing selected (on opening, after a period or group change) the
  // details column shows the busiest day
  const shown: Selection | null = selection ?? (c.busiestDay ? { kind: "day", date: c.busiestDay.date } : null);
  const lastArrival = all.length ? all[all.length - 1].arrival : null;
  const unknown = rows.filter((v) => !v.known_arrival).length;
  const groups = useMemo(() => [...new Set(all.map((v) => v.group))].sort(byGroupOrder), [all]);
  const label = group === "all" ? "all vessels" : groupLabel(group).toLowerCase();

  if (visits.loading) return <Loading what="the visits" />;
  if (visits.error && !visits.data) return <Failed title="The visits could not be loaded" error={visits.error} retry={visits.retry} />;
  if (!all.length || !period) return <Empty title="No visits yet">The visits job has not written any visit.</Empty>;

  const pick = (s: Selection) => {
    setSelection(s);
    // Below 1100 px the details column is under the charts: bring it into view
    if (window.innerWidth < 1100) {
      requestAnimationFrame(() => document.querySelector(".details")?.scrollIntoView({ behavior: "smooth", block: "start" }));
    }
  };
  return (
    <>
      <div className="page-head">
        <div>
          <h1>Arrivals</h1>
          <p className="lede">
            Visits to Esbjerg harbour, found in the DMA position archive. DMA publishes each day's positions a few days late, so the data ends before today.
          </p>
        </div>
      </div>

      <div className="toolbar">
        <label className="field">
          Period
          <select value={period.id} onChange={(e) => { setPeriodId(e.target.value); setSelection(null); }}>
            {presets.map((p) => (
              <option key={p.id} value={p.id}>
                {p.label} ({monthShort(p.from)} to {monthShort(p.to)})
              </option>
            ))}
          </select>
        </label>
        <div className="chips" role="group" aria-label="Group">
          <button type="button" className="chip" aria-pressed={group === "all"} onClick={() => { setGroup("all"); setSelection(null); }}>
            All vessels
          </button>
          {groups.map((g) => (
            <button key={g} type="button" className="chip" aria-pressed={group === g} title={GROUP_NOTE[g]} onClick={() => { setGroup(g); setSelection(null); }}>
              <span className="dot" style={{ background: groupColor(g) }} aria-hidden="true" />
              {groupLabel(g)}
            </button>
          ))}
        </div>
      </div>
      <p className="small">
        Showing {label}, {monthShort(period.from)} to {monthShort(period.to)}. Data up to {dayClock(lastArrival as string)}.
      </p>

      <div className="cards" role="group" aria-label="Figures for the period">
        <button type="button" className="card" aria-pressed={shown?.kind === "arrivals"} onClick={() => pick({ kind: "arrivals" })}>
          <div className="label">Arrivals</div>
          <div className="big">{c.arrivals.toLocaleString("en-GB")}</div>
          <div className="small">{unknown ? `${unknown} more already inside when their data starts` : "every arrival known"}</div>
        </button>
        <button type="button" className="card" aria-pressed={shown?.kind === "vessels"} onClick={() => pick({ kind: "vessels" })}>
          <div className="label">Vessels</div>
          <div className="big">{c.vessels.toLocaleString("en-GB")}</div>
          <div className="small">with at least one visit</div>
        </button>
        <button type="button" className="card" aria-pressed={shown?.kind === "stays"} onClick={() => pick({ kind: "stays" })}>
          <div className="label">Usual stay</div>
          <div className="big">{c.usualStayMin === null ? "none" : duration(c.usualStayMin)}</div>
          <div className="small">median of {c.completeStays} complete stays</div>
        </button>
        <button
          type="button"
          className="card"
          aria-pressed={shown?.kind === "day" && shown.date === c.busiestDay?.date}
          disabled={!c.busiestDay}
          onClick={() => c.busiestDay && pick({ kind: "day", date: c.busiestDay.date })}
        >
          <div className="label">Busiest day</div>
          <div className="big">{c.busiestDay ? weekdayDay(c.busiestDay.date + "T12:00:00Z") : "none"}</div>
          <div className="small">{c.busiestDay ? `${c.busiestDay.n} arrivals` : ""}</div>
        </button>
      </div>

      <div className="history-grid">
        <div>
          <PerDay rows={rows} period={period} selected={shown} onPick={pick} label={label} />
          <Heat rows={rows} selected={shown} onPick={pick} label={label} />
          <div className="two-col">
            <Stays rows={rows} selected={shown} onPick={pick} />
            <ByGroup rows={inPeriodAll} active={group} onPick={(g) => { setGroup(g); pick({ kind: "group", group: g }); }} />
          </div>
        </div>
        <Details selection={shown} rows={rows} groupRows={all} group={group} />
      </div>
    </>
  );
}

function PerDay({ rows, period, selected, onPick, label }: {
  rows: Visit[]; period: Period; selected: Selection | null; onPick: (s: Selection) => void; label: string;
}) {
  const days = arrivalsPerDay(rows, period);
  const every = days.length > 60 ? 14 : days.length > 20 ? 7 : 1;
  const total = days.reduce((a, d) => a + d.n, 0);
  return (
    <section className="section" aria-labelledby="perday-h">
      <div className="section-head">
        <h2 id="perday-h">Arrivals per day</h2>
        <span className="small">Known arrivals of {label}. Select a day to see who was in port.</span>
      </div>
      <BarChart
        bars={days.map((d, i) => ({
          label: weekdayDay(d.date + "T12:00:00Z"),
          value: d.n,
          tick: i % every === 0 ? monthShort(d.date) : "",
          selected: selected?.kind === "day" ? selected.date === d.date : undefined,
        }))}
        summary={`Known arrivals of ${label} per day, ${days.length} days, ${total} arrivals.`}
        valueLabel="arrivals"
        onPick={(i) => onPick({ kind: "day", date: days[i].date })}
      />
    </section>
  );
}

function Heat({ rows, selected, onPick, label }: {
  rows: Visit[]; selected: Selection | null; onPick: (s: Selection) => void; label: string;
}) {
  const cells = heatmap(rows);
  const max = Math.max(1, ...cells.flat());
  return (
    <section className="section" aria-labelledby="heat-h">
      <div className="section-head">
        <h2 id="heat-h">Arrivals by weekday and time of day</h2>
        <span className="small">Known arrivals of {label}, Danish time, count in each cell.</span>
      </div>
      <div className="heat" role="grid" aria-labelledby="heat-h">
        <div role="row" style={{ display: "contents" }}>
          <span />
          {BLOCKS.map((b) => (
            <span key={b} className="head" role="columnheader">
              {b}
            </span>
          ))}
        </div>
        {cells.map((row, wd) => (
          <div key={wd} role="row" style={{ display: "contents" }}>
            <span className="head" role="rowheader" style={{ textAlign: "left", alignSelf: "center" }}>
              {WEEKDAYS_SHORT[wd]}
            </span>
            {row.map((n, b) => {
              const t = n / max;
              const on = selected?.kind === "cell" && selected.wd === wd && selected.block === b;
              return (
                <button
                  key={b}
                  type="button"
                  role="gridcell"
                  aria-label={`${WEEKDAYS[wd]} ${BLOCKS[b]}: ${n} arrivals`}
                  aria-selected={on}
                  onClick={() => onPick({ kind: "cell", wd, block: b })}
                  style={{
                    background: n ? heatColor(t) : "#F1F4F6",
                    color: n ? heatText(t) : "#1C2A35",
                    outline: on ? "3px solid #1C2A35" : undefined,
                  }}
                >
                  {n}
                </button>
              );
            })}
          </div>
        ))}
      </div>
    </section>
  );
}

// Solid colours from pale blue to depth blue, so contrast can be measured; the text is ink or
// white, whichever contrasts more with the cell.
const PALE = [234, 241, 246];
const DEEP = [30, 78, 110];
function mix(t: number): number[] {
  return PALE.map((p, i) => Math.round(p + (DEEP[i] - p) * (0.1 + 0.9 * t)));
}
function heatColor(t: number): string {
  return `rgb(${mix(t).join(", ")})`;
}
function luminance(rgb: number[]): number {
  const [r, g, b] = rgb.map((c) => {
    const s = c / 255;
    return s <= 0.03928 ? s / 12.92 : ((s + 0.055) / 1.055) ** 2.4;
  });
  return 0.2126 * r + 0.7152 * g + 0.0722 * b;
}
function heatText(t: number): string {
  const l = luminance(mix(t));
  const onWhite = 1.05 / (l + 0.05);
  const onInk = (l + 0.05) / (luminance([28, 42, 53]) + 0.05);
  return onWhite > onInk ? "#FFFFFF" : "#1C2A35";
}

function Stays({ rows, selected, onPick }: { rows: Visit[]; selected: Selection | null; onPick: (s: Selection) => void }) {
  const bins = stayBins(rows);
  const n = bins.reduce((a, b) => a + b.visits.length, 0);
  return (
    <section className="section" aria-labelledby="stays-h">
      <div className="section-head">
        <h2 id="stays-h">Stay lengths</h2>
        <span className="small">{plural(n, "complete visit")}</span>
      </div>
      <BarChart
        bars={bins.map((b, i) => ({
          label: b.label,
          value: b.visits.length,
          tick: ["<2 h", "2–6 h", "6–12 h", "12–24 h", "1–2 d", "2–4 d", "4 d+"][i],
          selected: selected?.kind === "stayBin" ? selected.index === i : undefined,
        }))}
        summary={`Complete stays by length: ${bins.map((b) => `${b.label} ${b.visits.length}`).join(", ")}.`}
        valueLabel="visits"
        height={150}
        onPick={(i) => onPick({ kind: "stayBin", index: i })}
      />
    </section>
  );
}

function ByGroup({ rows, active, onPick }: { rows: Visit[]; active: string; onPick: (g: string) => void }) {
  const by = visitsByGroup(rows);
  const keys = Object.keys(by).sort(byGroupOrder);
  const max = Math.max(1, ...keys.map((k) => by[k].length));
  return (
    <section className="section" aria-labelledby="bygroup-h">
      <div className="section-head">
        <h2 id="bygroup-h">Visits by group</h2>
        <span className="small">every group, this period</span>
      </div>
      <div className="group-bars" role="group" aria-labelledby="bygroup-h">
        {keys.map((g) => (
          <button key={g} type="button" aria-pressed={active === g} onClick={() => onPick(g)} title={GROUP_NOTE[g]}>
            <span style={{ display: "inline-flex", alignItems: "center", gap: 6 }}>
              <span className="dot" style={{ background: groupColor(g) }} aria-hidden="true" />
              {groupLabel(g)}
            </span>
            <span className="track" aria-hidden="true">
              <span style={{ width: `${(by[g].length / max) * 100}%`, background: groupColor(g) }} />
            </span>
            <span className="num">{by[g].length}</span>
          </button>
        ))}
      </div>
    </section>
  );
}

function Details({ selection, rows, groupRows, group }: { selection: Selection | null; rows: Visit[]; groupRows: Visit[]; group: string }) {
  const open = useOpenVessel();
  if (!selection) {
    return (
      <aside className="details" aria-label="Details">
        <h2>Details</h2>
        <p className="note" style={{ marginTop: 6 }}>
          Select a figure, a bar, a cell or a group to list the visits behind it here.
        </p>
      </aside>
    );
  }
  if (selection.kind === "day") {
    return <DayView date={selection.date} visits={inGroup(groupRows, group)} />;
  }
  let title = "";
  let list: Visit[] = [];
  if (selection.kind === "arrivals") {
    title = "Arrivals";
    list = rows.filter((v) => v.known_arrival);
  } else if (selection.kind === "stays") {
    title = "Complete stays, longest first";
    list = rows.filter((v) => v.quality === "complete" && v.stay_min !== null).sort((a, b) => (b.stay_min ?? 0) - (a.stay_min ?? 0));
  } else if (selection.kind === "cell") {
    title = `${WEEKDAYS[selection.wd]}, ${BLOCKS[selection.block]}`;
    list = inCell(rows, selection.wd, selection.block);
  } else if (selection.kind === "stayBin") {
    const b = stayBins(rows)[selection.index];
    title = `Stays ${b.label.toLowerCase()}`;
    list = b.visits;
  } else if (selection.kind === "group") {
    title = groupLabel(selection.group);
    list = rows;
  } else if (selection.kind === "vessels") {
    const counts = new Map<number, { v: Visit; n: number }>();
    for (const v of rows) {
      const e = counts.get(v.mmsi);
      if (e) e.n += 1;
      else counts.set(v.mmsi, { v, n: 1 });
    }
    const vessels = [...counts.values()].sort((a, b) => b.n - a.n);
    return (
      <aside className="details" aria-label="Details">
        <h2>Vessels</h2>
        <p className="small">{plural(vessels.length, "vessel")}, most visits first</p>
        <ul>
          {vessels.map(({ v, n }) => (
            <li key={v.mmsi}>
              <button type="button" onClick={() => open(v.mmsi)}>
                <span className="cond" style={{ fontWeight: 600 }}>{v.name ?? `MMSI ${v.mmsi}`}</span>
                <span className="num">{n} {n === 1 ? "visit" : "visits"}</span>
                <span className="small">{kindText(v.group, v.ship_type)}</span>
              </button>
            </li>
          ))}
        </ul>
      </aside>
    );
  }
  return (
    <aside className="details" aria-label="Details">
      <h2>{title}</h2>
      <p className="small">{plural(list.length, "visit")}. Select one to open the vessel.</p>
      <VisitList visits={list} onOpen={open} />
    </aside>
  );
}

function VisitList({ visits, onOpen }: { visits: Visit[]; onOpen: (mmsi: number) => void }) {
  const [shown, setShown] = useState(100);
  return (
    <>
      <ul>
        {visits.slice(0, shown).map((v) => (
          <li key={v.visit_id}>
            <button type="button" onClick={() => onOpen(v.mmsi)}>
              <span className="cond" style={{ fontWeight: 600 }}>{v.name ?? `MMSI ${v.mmsi}`}</span>
              <span className="num">{duration(v.stay_min)}</span>
              <span className="small">
                {dayClock(v.arrival)}, {v.quality}
              </span>
            </button>
          </li>
        ))}
      </ul>
      {visits.length > shown && (
        <button type="button" className="btn" style={{ marginTop: 8 }} onClick={() => setShown(shown + 100)}>
          Show 100 more
        </button>
      )}
    </>
  );
}

function DayView({ date, visits }: { date: string; visits: Visit[] }) {
  const open = useOpenVessel();
  const bars = inPortOnDay(visits, date);
  const at = date + "T12:00:00Z";
  return (
    <aside className="details" aria-label="Details">
      <h2>{weekdayDay(at)}</h2>
      <p className="small">
        {plural(bars.length, "vessel")} in port during the day, {bars.filter((b) => dateKey(b.visit.arrival) === date && b.visit.known_arrival).length} arrived that day. Bars run from 00 to 24, Danish time.
      </p>
      <ul className="timeline">
        {bars.map((b) => (
          <li key={b.visit.visit_id}>
            <button
              type="button"
              className="tl-row"
              onClick={() => open(b.visit.mmsi)}
              aria-label={`${b.visit.name ?? b.visit.mmsi}: ${b.before ? "already in port" : `arrived ${clock(b.visit.arrival)}`}, ${b.open ? "no departure seen" : b.after ? "still in port at midnight" : `left ${clock(b.visit.departure as string)}`}`}
            >
              <span style={{ overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>{b.visit.name ?? `MMSI ${b.visit.mmsi}`}</span>
              <span className="tl-bar" aria-hidden="true">
                <span
                  style={{
                    left: `${(b.start / 1440) * 100}%`,
                    width: `${((b.end - b.start) / 1440) * 100}%`,
                    background: groupColor(b.visit.group),
                    opacity: b.open ? 0.5 : 1,
                  }}
                />
              </span>
            </button>
          </li>
        ))}
      </ul>
      {bars.length === 0 && <p className="note">Nobody of this group was in port that day.</p>}
    </aside>
  );
}
