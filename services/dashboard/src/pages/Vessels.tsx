import { useMemo, useState } from "react";
import type { StripItem, VesselSummary } from "../api.ts";
import { useOpenVessel } from "../App.tsx";
import { Empty, Failed, Loading } from "../components/State.tsx";
import { byGroupOrder, GROUP_NOTE, groupColor, groupLabel, kindText } from "../groups.ts";
import { search, sortVessels, splitByGroup, type SortKey } from "../logic/vessels.ts";
import { day, duration, plural } from "../time.ts";
import { useApi } from "../useApi.ts";

const PAGE = 50;
const QUALITY_COLOR: Record<string, string> = { complete: "#2B6A93", incomplete: "#E07B1F", ambiguous: "#7E6F8E" };

const COLUMNS: Array<{ key: SortKey; label: string; num?: boolean; firstDesc?: boolean }> = [
  { key: "name", label: "Name" },
  { key: "flag", label: "Flag" },
  { key: "length", label: "Length", num: true, firstDesc: true },
  { key: "visits", label: "Visits", num: true, firstDesc: true },
  { key: "usual_stay_min", label: "Usual stay", num: true, firstDesc: true },
  { key: "time_in_port_min", label: "Time in port", num: true, firstDesc: true },
  { key: "last_arrival", label: "Last arrival", num: true, firstDesc: true },
];

export default function Vessels() {
  const vessels = useApi<VesselSummary[]>("/vessels");
  const [view, setView] = useState<"list" | "group">("list");
  const [group, setGroup] = useState<string>("all");
  const [q, setQ] = useState("");
  const all = vessels.data ?? [];
  const span = useMemo(() => {
    const times = all.flatMap((v) => v.strip.map((s) => Date.parse(s.arrival)));
    return times.length ? { start: Math.min(...times), end: Math.max(...times) } : null;
  }, [all]);

  if (vessels.loading) return <Loading what="the vessels" />;
  if (vessels.error && !vessels.data) return <Failed title="The vessels could not be loaded" error={vessels.error} retry={vessels.retry} />;
  if (!all.length) return <Empty title="No vessels yet">No visit has been found yet, so no vessel is listed.</Empty>;

  const split = splitByGroup(all).sort((a, b) => byGroupOrder(a.group, b.group));
  const inGroup = group === "all" ? all : all.filter((v) => v.group === group);
  const totalVisits = all.reduce((a, v) => a + v.visits, 0);

  return (
    <>
      <div className="page-head">
        <div>
          <h1>Vessels</h1>
          <p className="lede">
            Every vessel with a visit to Esbjerg harbour: {plural(all.length, "vessel")}, {plural(totalVisits, "visit")}.
          </p>
        </div>
        <span className="seg" role="group" aria-label="View">
          <button type="button" aria-pressed={view === "list"} onClick={() => setView("list")}>
            List
          </button>
          <button type="button" aria-pressed={view === "group"} onClick={() => setView("group")}>
            By group
          </button>
        </span>
      </div>

      <div className="split" role="group" aria-label="Vessels and visits by group; select one to show only it">
        <button type="button" aria-pressed={group === "all"} onClick={() => setGroup("all")}>
          <strong>All groups</strong>
          <div className="small">
            {plural(all.length, "vessel")}, {plural(totalVisits, "visit")}
          </div>
        </button>
        {split.map((g) => (
          <button key={g.group} type="button" aria-pressed={group === g.group} onClick={() => setGroup(group === g.group ? "all" : g.group)} title={GROUP_NOTE[g.group]}>
            <strong style={{ display: "inline-flex", alignItems: "center", gap: 6 }}>
              <span className="dot" style={{ background: groupColor(g.group) }} aria-hidden="true" />
              {groupLabel(g.group)}
            </strong>
            <div className="small">
              {plural(g.vessels, "vessel")}, {plural(g.visits, "visit")}
            </div>
          </button>
        ))}
      </div>

      {view === "list" ? (
        <List rows={inGroup} q={q} setQ={setQ} span={span} />
      ) : (
        <ByGroup rows={inGroup} />
      )}
    </>
  );
}

function List({ rows, q, setQ, span }: {
  rows: VesselSummary[]; q: string; setQ: (q: string) => void; span: { start: number; end: number } | null;
}) {
  const open = useOpenVessel();
  const [sort, setSort] = useState<{ key: SortKey; asc: boolean }>({ key: "visits", asc: false });
  const [shown, setShown] = useState(PAGE);
  const found = useMemo(() => sortVessels(search(rows, q), sort.key, sort.asc), [rows, q, sort]);
  const by = (key: SortKey, firstDesc?: boolean) =>
    setSort(sort.key === key ? { key, asc: !sort.asc } : { key, asc: !firstDesc });
  return (
    <section aria-labelledby="list-h">
      <h2 id="list-h" className="visually-hidden">
        Vessel list
      </h2>
      <div className="toolbar">
        <label className="field" style={{ minWidth: 280 }}>
          Find a vessel
          <input type="search" placeholder="Name, MMSI or IMO" value={q} onChange={(e) => { setQ(e.target.value); setShown(PAGE); }} />
        </label>
        <p className="small" aria-live="polite" style={{ alignSelf: "flex-end" }}>
          {found.length} {found.length === 1 ? "vessel" : "vessels"}, showing {Math.min(shown, found.length)}
        </p>
      </div>
      {found.length === 0 ? (
        <p className="note">No vessel matches. Check the spelling, or search by MMSI or IMO.</p>
      ) : (
        <table className="vessels-table cards-on-phone">
          <thead>
            <tr>
              {COLUMNS.map((c) => (
                <th
                  key={c.key}
                  className={c.num ? "num" : undefined}
                  aria-sort={sort.key === c.key ? (sort.asc ? "ascending" : "descending") : "none"}
                >
                  <button type="button" onClick={() => by(c.key, c.firstDesc)}>
                    {c.label}
                    <span aria-hidden="true">{sort.key === c.key ? (sort.asc ? "▲" : "▼") : ""}</span>
                  </button>
                </th>
              ))}
              <th>Visits since the data starts</th>
            </tr>
          </thead>
          <tbody>
            {found.slice(0, shown).map((v) => (
              <tr key={v.mmsi} className="clickable" onClick={() => open(v.mmsi)}>
                <td className="first">
                  <button type="button" className="btn link" onClick={(e) => { e.stopPropagation(); open(v.mmsi); }}>
                    <span className="vname">{v.name ?? `MMSI ${v.mmsi}`}</span>
                  </button>
                  <div className="small">
                    <span className="dot" style={{ background: groupColor(v.group), marginRight: 5 }} aria-hidden="true" />
                    {kindText(v.group, v.ship_type)}
                  </div>
                </td>
                <td data-label="Flag">{v.flag ?? "unknown"}</td>
                <td className="num" data-label="Length">{v.length === null ? "" : `${v.length} m`}</td>
                <td className="num" data-label="Visits">{v.visits}</td>
                <td className="num" data-label="Usual stay">{v.usual_stay_min === null ? (
                    <span className="small" title="No complete stay yet: every visit is still open or started before the data">none</span>
                  ) : (
                    duration(v.usual_stay_min)
                  )}</td>
                <td className="num" data-label="Time in port">{v.time_in_port_min === null ? "" : duration(v.time_in_port_min)}</td>
                <td className="num" data-label="Last arrival">{v.last_arrival ? day(v.last_arrival) : ""}</td>
                <td data-label="Visit strip">{span && <Strip items={v.strip} span={span} />}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {found.length > shown && (
        <button type="button" className="btn" style={{ marginTop: 12 }} onClick={() => setShown(shown + PAGE)}>
          Show {Math.min(PAGE, found.length - shown)} more
        </button>
      )}
    </section>
  );
}

function Strip({ items, span }: { items: StripItem[]; span: { start: number; end: number } }) {
  const total = Math.max(1, span.end - span.start);
  return (
    <div className="strip" aria-hidden="true">
      {items.map((s) => {
        const a = Date.parse(s.arrival);
        const e = s.departure ? Date.parse(s.departure) : a;
        return (
          <span
            key={s.visit_id}
            style={{
              left: `${((a - span.start) / total) * 100}%`,
              width: `${Math.max(1.2, ((e - a) / total) * 100)}%`,
              background: QUALITY_COLOR[s.quality],
            }}
          />
        );
      })}
    </div>
  );
}

// Tiles sized by visits; vessels with a single visit are folded away until opened.
function ByGroup({ rows }: { rows: VesselSummary[] }) {
  const open = useOpenVessel();
  const groups = [...new Set(rows.map((v) => v.group))].sort(byGroupOrder);
  const max = Math.max(1, ...rows.map((v) => v.visits));
  return (
    <>
      {groups.map((g) => {
        const mine = rows.filter((v) => v.group === g).sort((a, b) => b.visits - a.visits);
        const regular = mine.filter((v) => v.visits > 1);
        const once = mine.filter((v) => v.visits === 1);
        const tile = (v: VesselSummary) => (
          <button
            key={v.mmsi}
            type="button"
            className="tile"
            onClick={() => open(v.mmsi)}
            style={{ background: groupColor(g), width: `${Math.max(9, 8 + 24 * Math.sqrt(v.visits / max))}%` }}
            aria-label={`${v.name ?? `MMSI ${v.mmsi}`}, ${v.visits} visits`}
          >
            <strong>{v.name ?? `MMSI ${v.mmsi}`}</strong>
            {v.visits} {v.visits === 1 ? "visit" : "visits"}
          </button>
        );
        return (
          <section key={g} className="section" aria-labelledby={`g-${g}`}>
            <div className="section-head">
              <h2 id={`g-${g}`}>{groupLabel(g)}</h2>
              <span className="small">
                {mine.length} vessels, {mine.reduce((a, v) => a + v.visits, 0)} visits. {GROUP_NOTE[g]}.
              </span>
            </div>
            <div className="tiles">{regular.map(tile)}</div>
            {once.length > 0 && (
              <details style={{ marginTop: 8 }}>
                <summary className="small" style={{ cursor: "pointer" }}>
                  {once.length} {once.length === 1 ? "vessel" : "vessels"} with one visit
                </summary>
                <div className="tiles" style={{ marginTop: 6 }}>{once.map(tile)}</div>
              </details>
            )}
          </section>
        );
      })}
    </>
  );
}
