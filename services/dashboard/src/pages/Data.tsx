import { useMemo, useState, type ReactNode } from "react";
import type {
  Cell, CrewEta, CrewFigures, EtaLive, EtaTest, Pipeline, QualityStats, StatDocument, Visit,
} from "../api.ts";
import { useOpenVessel } from "../App.tsx";
import { BarChart } from "../components/BarChart.tsx";
import { Empty, Failed, Loading } from "../components/State.tsx";
import { byGroupOrder, groupLabel } from "../groups.ts";
import { clock, day, dayClock, duration } from "../time.ts";
import { useApi, type ApiState } from "../useApi.ts";

// The evidence page: where the numbers come from and how far to trust them. Every figure is a
// field of /stats/{name} (spark/jobs/build_dashboard_stats.py, once a day), of /visits, or of
// /openapi.json.

function bytes(n: number | null | undefined): string {
  if (n === null || n === undefined) return "not measured";
  const units = ["B", "KB", "MB", "GB", "TB"];
  let v = n;
  let i = 0;
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i += 1;
  }
  return `${v >= 100 || i === 0 ? Math.round(v) : v.toFixed(1)} ${units[i]}`;
}

const pct = (a: number, b: number) => (b ? `${Math.round((100 * a) / b)} %` : "none");

function StatBlock<T>({ state, name, children }: { state: ApiState<StatDocument<T>>; name: string; children: (d: T, at: string) => ReactNode }) {
  if (state.loading) return <Loading what={`the ${name} figures`} />;
  if (state.error && !state.data) {
    if (state.error.includes("no data")) {
      return (
        <Empty title="Not computed yet">
          The daily stats job (dashboard-stats, 01:20 UTC) has not written these figures yet.
        </Empty>
      );
    }
    return <Failed error={state.error} retry={state.retry} />;
  }
  return state.data ? <>{children(state.data.data, state.data.updated_at)}</> : null;
}

export default function Data() {
  const pipeline = useApi<StatDocument<Pipeline>>("/stats/pipeline");
  const test = useApi<StatDocument<EtaTest>>("/stats/eta_test");
  const live = useApi<StatDocument<EtaLive>>("/stats/eta_live");
  const crew = useApi<StatDocument<CrewEta>>("/stats/crew_eta");
  const quality = useApi<StatDocument<QualityStats>>("/stats/quality");
  const visits = useApi<Visit[]>("/visits");
  const openapi = useApi<{ paths: Record<string, unknown> }>("/openapi.json", { maxAgeMs: 3_600_000 });

  return (
    <>
      <div className="page-head">
        <div>
          <h1>Data and accuracy</h1>
          <p className="lede">
            Where the numbers on the other pages come from, and how far to trust them. The figures below are computed once a day from the same data.
          </p>
        </div>
      </div>

      <section className="section" aria-labelledby="pipe-h">
        <div className="section-head">
          <h2 id="pipe-h">Pipeline</h2>
          <span className="small">Select a step for what it does</span>
        </div>
        <StatBlock state={pipeline} name="pipeline">
          {(p, at) => <PipelineSteps p={p} at={at} visits={visits.data} endpoints={openapi.data ? Object.keys(openapi.data.paths).length : null} />}
        </StatBlock>
      </section>

      <section className="section" aria-labelledby="test-h">
        <div className="section-head">
          <h2 id="test-h">ETA accuracy by lead, on the test set</h2>
        </div>
        <StatBlock state={test} name="test accuracy">
          {(t) => <TestAccuracy t={t} />}
        </StatBlock>
      </section>

      <section className="section" aria-labelledby="live-h">
        <div className="section-head">
          <h2 id="live-h">Live check of our ETAs</h2>
        </div>
        <StatBlock state={live} name="live check">
          {(l, at) => <LiveCheck l={l} at={at} />}
        </StatBlock>
      </section>

      <section className="section" aria-labelledby="crew-h">
        <div className="section-head">
          <h2 id="crew-h">Crew ETA vs actual arrival</h2>
        </div>
        <StatBlock state={crew} name="crew ETA">
          {(c) => <Crew c={c} />}
        </StatBlock>
      </section>

      <section className="section" aria-labelledby="quality-h">
        <div className="section-head">
          <h2 id="quality-h">Data quality</h2>
        </div>
        <div className="two-col">
          <div>
            <h3>Visits</h3>
            {visits.loading && <Loading what="the visits" />}
            {visits.error && <Failed error={visits.error} retry={visits.retry} />}
            {visits.data && <VisitQuality visits={visits.data} />}
          </div>
          <div>
            <h3>Vessel profiles</h3>
            <StatBlock state={quality} name="profile">
              {(q) => <ProfileQuality q={q} />}
            </StatBlock>
          </div>
        </div>
      </section>
    </>
  );
}

function PipelineSteps({ p, at, visits, endpoints }: { p: Pipeline; at: string; visits: Visit[] | null; endpoints: number | null }) {
  const [open, setOpen] = useState<number | null>(null);
  const kafka = typeof p.kafka_last_24h === "string" ? null : p.kafka_last_24h;
  const ds = p.lake.datasets;
  const steps = [
    {
      what: "Live AIS feed",
      figure: kafka?.["ais.position"] != null ? kafka["ais.position"].toLocaleString("en-GB") : "not measured",
      unit: "positions in Kafka, last 24 h",
      detail: `aisstream.io sends the AIS messages of vessels in the box around Esbjerg (55.20 to 55.70 N, 8.00 to 8.60 E). The producer writes them to the Kafka topics ais.position and ais.static${kafka?.["ais.static"] != null ? ` (${kafka["ais.static"].toLocaleString("en-GB")} static messages in the last 24 h)` : ""}.${typeof p.kafka_last_24h === "string" ? ` Kafka could not be asked this time: ${p.kafka_last_24h}.` : ""}`,
    },
    {
      what: "Raw lake",
      figure: bytes(ds["raw/ais_position"]?.bytes),
      unit: "of live positions on HDFS",
      detail: `Spark streaming recorders copy every Kafka record to the raw zone of the HDFS lake, one file a minute: ais_position ${bytes(ds["raw/ais_position"]?.bytes)} in ${ds["raw/ais_position"]?.files?.toLocaleString("en-GB") ?? "an unknown number of"} files, ais_static ${bytes(ds["raw/ais_static"]?.bytes)}.`,
    },
    {
      what: "DMA archive",
      figure: bytes(ds["landing/dma"]?.bytes),
      unit: "of DMA day files",
      detail: `The Danish Maritime Authority publishes every day's AIS positions a few days late. The day files land in HDFS (${bytes(ds["landing/dma"]?.bytes)}), Spark cleans them to the box around the port (${bytes(ds["standardized/ais_positions/source=dma"]?.bytes)}) and to a wide box for the ETA training (${bytes(ds["standardized/ais_positions/source=dma_history"]?.bytes)}).`,
    },
    {
      what: "Spark batch jobs",
      figure: visits ? visits.length.toLocaleString("en-GB") : "loading",
      unit: "visits found",
      detail: `refresh-visits finds every stay in the harbour zone from the DMA rows, every 6 hours. vessel-profiles folds each vessel's static data into a profile (${p.cassandra.vessel_profiles.toLocaleString("en-GB")} profiles). dashboard-stats computes this page once a day. The ETA model was trained on the wide-box history.`,
    },
    {
      what: "Live ETA runs",
      figure: p.cassandra.eta_runs.toLocaleString("en-GB"),
      unit: "runs stored in Cassandra",
      detail: `score-eta runs every 15 minutes: it reads the live positions, scores every vessel near the port and stores the run in Cassandra.${p.cassandra.first_run ? ` First run ${dayClock(p.cassandra.first_run)}.` : ""} ${p.cassandra.eta_predictions.toLocaleString("en-GB")} ETAs given, ${p.cassandra.live_positions.toLocaleString("en-GB")} vessel positions kept for the map.`,
    },
    {
      what: "API and this page",
      figure: endpoints === null ? "loading" : String(endpoints),
      unit: "API endpoints",
      detail: "A FastAPI service reads Cassandra and serves the JSON this dashboard shows. Every number on these pages is a field of one of its answers.",
    },
  ];
  return (
    <>
      <div className="pipeline">
        {steps.map((s, i) => (
          <button key={s.what} type="button" className="step" aria-expanded={open === i} aria-controls="step-detail" onClick={() => setOpen(open === i ? null : i)}>
            <div className="what">{s.what}</div>
            <div className="figure">{s.figure}</div>
            <div className="small">{s.unit}</div>
          </button>
        ))}
      </div>
      {open !== null && (
        <div id="step-detail" className="step-detail" role="region" aria-label={steps[open].what}>
          {steps[open].detail}
        </div>
      )}
      <p className="small" style={{ marginTop: 8 }}>
        Measured {dayClock(at)}. Sizes are of the files on HDFS.
      </p>
    </>
  );
}

const METHODS: Array<{ key: "distance_speed" | "model" | "crew_eta"; label: string }> = [
  { key: "distance_speed", label: "Distance and speed" },
  { key: "model", label: "Model" },
  { key: "crew_eta", label: "Crew ETA" },
];

function cellText(c: Cell | undefined): string {
  if (!c || !c.n) return "no data";
  return `${duration(c.median)} (${duration(c.median_lo)} to ${duration(c.median_hi)})`;
}

function TestAccuracy({ t }: { t: EtaTest }) {
  const bands = t.bands.filter((b) => b.band !== "all");
  return (
    <>
      <p className="note" style={{ marginBottom: 10, maxWidth: "80ch" }}>
        How far off each way of predicting was, on {t.test.arrivals} arrivals of {t.test.ships} vessels from {day(t.test.first_arrival)} to {day(t.test.last_arrival)} that the model never saw. Median error in minutes, with its 95 % range in brackets. The live ETA uses distance and speed under {Math.round(t.cutoff_min / 60)} hours, and the model beyond.
      </p>
      <table className="cards-on-phone">
        <thead>
          <tr>
            <th>Time before arrival</th>
            {METHODS.map((m) => (
              <th key={m.key} className="num">
                {m.label}
              </th>
            ))}
            <th className="num">Arrivals</th>
          </tr>
        </thead>
        <tbody>
          {bands.map((b) => {
            const best = Math.min(...METHODS.map((m) => (b[m.key]?.n ? b[m.key].median : Infinity)));
            return (
              <tr key={b.band}>
                <td className="first">{b.band.replace("-", " to ").replace("h+", "h or more")}</td>
                {METHODS.map((m) => (
                  <td key={m.key} className="num" data-label={m.label} style={{ fontWeight: b[m.key]?.n && b[m.key].median === best ? 700 : 400 }}>
                    {cellText(b[m.key])}
                  </td>
                ))}
                <td className="num" data-label="Arrivals">{b.distance_speed?.arrivals ?? ""}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
      <p className="small" style={{ marginTop: 6 }}>
        Bold: the smallest median error in that row. Crew ETA counts only crew ETAs not already passed and at most 72 hours ahead, so it has fewer arrivals. Model {t.model}.
      </p>
    </>
  );
}

function LiveCheck({ l, at }: { l: EtaLive; at: string }) {
  const open = useOpenVessel();
  const s = l.summary;
  const [bin, setBin] = useState<number | null>(null);
  const bars = s.histogram.map((b, i) => {
    const label = b.lo === null ? `under ${b.hi} min` : b.hi === null ? `${b.lo} min or more` : `${b.lo} to ${b.hi} min`;
    return {
      label: `Arrived ${label} after the ETA`,
      value: b.n - b.interrupted,
      extra: b.interrupted,
      tick: b.lo === null ? `<${b.hi}` : b.hi === null ? `${b.lo}+` : (b.lo % 15 === 0 ? String(b.lo) : ""),
      selected: bin === null ? undefined : bin === i,
    };
  });
  const rows = bin === null ? [] : s.histogram[bin].rows.map((i) => l.rows[i]);
  const ranged = s.all.with_range;
  return (
    <>
      <p className="note" style={{ maxWidth: "80ch", marginBottom: 10 }}>
        Every ETA we gave live since {s.first_run ? dayClock(s.first_run) : "the first run"}, against when the vessel reached the harbour zone. {s.predictions} ETAs for {s.all.vessels} vessels; {s.methods.model ? `${s.methods.model} from the model` : "all from distance and speed (the model has not answered live yet)"}. Arrival is the first position inside the zone, which comes up to 15 minutes late.
      </p>
      <div className="kpis" style={{ marginBottom: 12 }}>
        <div>
          <div className="label">Inside ±{s.range.minutes} min</div>
          <div className="big">{pct(s.all.inside_range, ranged)}</div>
          <div className="small">{s.all.inside_range} of {ranged} ETAs with a range</div>
        </div>
        <div>
          <div className="label">Median error</div>
          <div className="big">{s.all.median_error_min === null ? "none" : `${s.all.median_error_min > 0 ? "+" : ""}${Math.round(s.all.median_error_min)} min`}</div>
          <div className="small">positive: arrived after the ETA</div>
        </div>
        <div>
          <div className="label">Interrupted approaches</div>
          <div className="big">{s.interrupted}</div>
          <div className="small">waited or left before coming in</div>
        </div>
        <div>
          <div className="label">Without them, inside ±{s.range.minutes}</div>
          <div className="big">{pct(s.clean.inside_range, s.clean.with_range)}</div>
          <div className="small">{s.clean.inside_range} of {s.clean.with_range}</div>
        </div>
      </div>
      <BarChart
        bars={bars}
        summary={`Live ETA errors in 5-minute bins, ${s.all.n} ETAs with an arrival, ${s.interrupted} of them interrupted approaches.`}
        valueLabel="ETAs"
        extraLabel="interrupted approaches"
        extraColor="#E39B00"
        height={150}
        onPick={(i) => setBin(bin === i ? null : i)}
        format={(v) => String(Math.round(v))}
      />
      <p className="small">
        Minutes the vessel arrived after our ETA (negative: before). Blue: clean approaches. Amber: interrupted approaches, counted as misses. Select a bar for its ETAs. Checked {dayClock(at)}.
      </p>
      {bin !== null && (
        <table className="cards-on-phone" style={{ marginTop: 10 }}>
          <caption className="visually-hidden">ETAs in the selected bin</caption>
          <thead>
            <tr>
              <th>Vessel</th>
              <th>Run</th>
              <th className="num">Lead</th>
              <th>Our ETA</th>
              <th>Arrived</th>
              <th className="num">Off by</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr key={`${r.scored_at}-${r.mmsi}`} className="clickable" onClick={() => open(r.mmsi)}>
                <td className="first">
                  <button type="button" className="btn link" onClick={(e) => { e.stopPropagation(); open(r.mmsi); }}>
                    {r.name ?? `MMSI ${r.mmsi}`}
                  </button>
                  {r.interrupted ? <span className="pill warn" style={{ marginLeft: 6 }}>interrupted</span> : null}
                </td>
                <td data-label="Run">{dayClock(r.scored_at)}</td>
                <td className="num" data-label="Lead">{Math.round(r.minutes_to_arrival)} min</td>
                <td data-label="Our ETA">{clock(r.eta)}</td>
                <td data-label="Arrived">{r.arrival ? clock(r.arrival) : ""}</td>
                <td className="num" data-label="Off by">{r.error_min === null ? "" : `${r.error_min > 0 ? "+" : ""}${Math.round(r.error_min)} min`}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      <table style={{ marginTop: 16 }} className="cards-on-phone">
        <thead>
          <tr>
            <th>Lead when predicted</th>
            <th className="num">ETAs</th>
            <th className="num">Median error</th>
            <th className="num">70 % within</th>
            <th className="num">Inside ±{s.range.minutes} min</th>
          </tr>
        </thead>
        <tbody>
          {(["under_30", "30_120", "over_120"] as const).map((k) => {
            const f = s.by_lead[k];
            const name = k === "under_30" ? "Under 30 min" : k === "30_120" ? "30 min to 2 h" : "More than 2 h (no range shown)";
            return (
              <tr key={k}>
                <td className="first">{name}</td>
                <td className="num" data-label="ETAs">{f.n}</td>
                <td className="num" data-label="Median error">{f.median_error_min === null ? "" : `${f.median_error_min > 0 ? "+" : ""}${Math.round(f.median_error_min)} min`}</td>
                <td className="num" data-label="70 % within">{f.p70_abs_error_min === null ? "" : `${Math.round(f.p70_abs_error_min)} min`}</td>
                <td className="num" data-label="Inside range">{f.with_range ? `${f.inside_range} of ${f.with_range}` : "no range"}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
      <p className="small" style={{ marginTop: 6 }}>
        A small check: {s.all.vessels} vessels so far. The range of ±{s.range.minutes} min was chosen from the first live ETAs, and this check runs again every day.
      </p>
    </>
  );
}

function CrewBar({ f, label }: { f: CrewFigures; label: string }) {
  const n = f.arrivals || 1;
  const parts = [
    { v: f.before_over_1h, c: "#7B8790", t: "more than 1 h before" },
    { v: f.within_1h, c: "#2B6A93", t: "within 1 h" },
    { v: f.after_over_1h, c: "#E39B00", t: "more than 1 h after" },
  ];
  const median = f.median_min === null ? "" : f.median_min < 0 ? `${duration(-f.median_min)} before` : `${duration(f.median_min)} after`;
  return (
    <div className="compare-row crew-row">
      <span>
        {label} <span className="small">({f.arrivals})</span>
      </span>
      <span className="track" style={{ height: 14, display: "flex" }} aria-hidden="true">
        {parts.map((p) => (
          <span key={p.t} style={{ position: "static", width: `${(100 * p.v) / n}%`, background: p.c }} title={`${p.t}: ${p.v}`} />
        ))}
      </span>
      <span className="small">
        <span className="visually-hidden">
          {parts.map((p) => `${p.t} ${p.v}`).join(", ")}.{" "}
        </span>
        {pct(f.within_1h, f.arrivals)} within 1 h, median {median}
      </span>
    </div>
  );
}

function Crew({ c }: { c: CrewEta }) {
  const groups = [...c.by_group].sort((a, b) => byGroupOrder(a.key ?? "", b.key ?? ""));
  const types = c.by_type.filter((t) => t.arrivals >= 18);
  const m = c.all.median_min;
  return (
    <>
      <p className="note" style={{ maxWidth: "80ch", marginBottom: 10 }}>
        {c.all.arrivals.toLocaleString("en-GB")} arrivals from {c.first_arrival ? day(c.first_arrival) : ""} to {c.last_arrival ? day(c.last_arrival) : ""}, each against the last ETA its crew sent before it reached the harbour zone. Half of the vessels reached the zone {m === null ? "" : m < 0 ? `${duration(-m)} or more before the crew ETA` : `${duration(m)} or more after the crew ETA`}. Crews often type the berth or pilot time, which can explain part of the gap.
      </p>
      <div className="legend" style={{ marginBottom: 6 }}>
        <span><span className="dot" style={{ background: "#7B8790" }} aria-hidden="true" />More than 1 h before the crew ETA</span>
        <span><span className="dot" style={{ background: "#2B6A93" }} aria-hidden="true" />Within 1 h</span>
        <span><span className="dot" style={{ background: "#E39B00" }} aria-hidden="true" />More than 1 h after</span>
      </div>
      <div className="two-col">
        <div>
          <h3>By group</h3>
          <CrewBar f={c.all} label="All vessels" />
          {groups.map((g) => (
            <CrewBar key={g.key} f={g} label={groupLabel(g.key ?? "")} />
          ))}
        </div>
        <div>
          <h3>By AIS type (18 arrivals or more)</h3>
          {types.map((t) => (
            <CrewBar key={t.key} f={t} label={t.key ?? ""} />
          ))}
        </div>
      </div>
    </>
  );
}

function VisitQuality({ visits }: { visits: Visit[] }) {
  const counts = useMemo(() => {
    const q = { complete: 0, incomplete: 0, ambiguous: 0 };
    const reasons: Record<string, number> = {};
    for (const v of visits) {
      q[v.quality] += 1;
      for (const r of (v.quality_reason ?? "").split("; ").filter(Boolean)) reasons[r] = (reasons[r] ?? 0) + 1;
    }
    return { q, reasons, unknown: visits.filter((v) => !v.known_arrival).length };
  }, [visits]);
  const n = visits.length;
  return (
    <>
      <table>
        <tbody>
          {(["complete", "incomplete", "ambiguous"] as const).map((k) => (
            <tr key={k}>
              <td>{k[0].toUpperCase() + k.slice(1)}</td>
              <td className="num">{counts.q[k].toLocaleString("en-GB")}</td>
              <td className="num">{pct(counts.q[k], n)}</td>
            </tr>
          ))}
        </tbody>
      </table>
      <p className="small" style={{ marginTop: 8 }}>Why a visit is not complete (a visit can have two reasons):</p>
      <ul className="small" style={{ margin: "4px 0 0", paddingLeft: 18 }}>
        {Object.entries(counts.reasons)
          .sort((a, b) => b[1] - a[1])
          .map(([r, k]) => (
            <li key={r}>
              {r}: {k}
            </li>
          ))}
      </ul>
      <p className="small" style={{ marginTop: 8 }}>
        {counts.unknown} visits started with the vessel already inside, so their arrival time is unknown; the arrival charts leave them out.
      </p>
    </>
  );
}

const FIELD_LABEL: Record<string, string> = {
  name: "Name",
  imo: "IMO number",
  ship_type: "AIS type",
  length: "Length",
  width: "Width",
  draught_max: "Draught",
  destinations: "Destination",
  flag: "Flag",
};

function ProfileQuality({ q }: { q: QualityStats }) {
  const open = useOpenVessel();
  const hand = q.classified_by_hand ?? [];
  return (
    <>
      <table>
        <tbody>
          {Object.entries(q.fill_pct).map(([k, v]) => (
            <tr key={k}>
              <td>{FIELD_LABEL[k] ?? k}</td>
              <td className="num">{v} %</td>
            </tr>
          ))}
        </tbody>
      </table>
      <p className="small" style={{ marginTop: 8 }}>
        Share of the {q.profiles} vessel profiles with each field sent. Small craft often send no IMO number or draught. {q.sar_aircraft ? `${q.sar_aircraft} profiles are search and rescue aircraft (MMSI 111...), counted in rescue and standby.` : ""}
      </p>
      <h3 style={{ marginTop: 16 }}>Reclassified by hand</h3>
      <p className="small" style={{ marginTop: 4 }}>
        {hand.length === 0
          ? "No vessel is reclassified by hand."
          : `${hand.length} ${hand.length === 1 ? "vessel was" : "vessels were"} reclassified by hand: their AIS type and length say merchant, but they are not trading ships. Every other vessel's group comes from the rule.`}
      </p>
      {hand.length > 0 && (
        <table style={{ marginTop: 6 }} className="cards-on-phone">
          <thead>
            <tr>
              <th>Vessel</th>
              <th>Group</th>
              <th>Why</th>
            </tr>
          </thead>
          <tbody>
            {hand.map((h) => (
              <tr key={h.mmsi}>
                <td className="first">
                  <button type="button" className="btn link" onClick={() => open(h.mmsi)}>
                    {h.name}
                  </button>
                </td>
                <td data-label="Group">{groupLabel(h.group)}</td>
                <td data-label="Why">{h.reason}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </>
  );
}
