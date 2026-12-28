import assert from "node:assert/strict";
import { test } from "node:test";
import type { LiveVessel, RunInfo, Visit } from "../api.ts";
import { RUN_BUTTONS, RUNS_LOADED, STALE_MIN } from "../settings.ts";
import {
  addressOf, arrivalsByHour, comingIn, freshness, freshnessText, headText, lastPosition, missedRuns,
  portLimits, replayRuns, runInAddress, waitText, withRun,
} from "./now.ts";

const live = (o: Partial<LiveVessel>): LiveVessel => ({
  port: "dkebj", scored_at: "2026-12-15T16:00:00Z", mmsi: 1, name: "A", ship_type: "Cargo",
  lat: 55.47, lon: 8.42, sog: 0, cog: null, position_ts: "2026-12-15T15:58:00Z",
  status: "in_port", group: "merchant", merchant: true, profiled: true, length: 120,
  width: 20, flag: "Denmark", imo: null, ...o,
});
const run = (scored_at: string, heading_in = 0): RunInfo => ({
  port: "dkebj", scored_at, data_until: scored_at, ships: heading_in, heading_in,
  waiting_off_port: 0, leaving: 0, model_version: "v=1",
});
const T = (iso: string) => Date.parse(iso);

// Minutes after the run of 15 Dec 17:00 Danish time
const after = (min: number) => new Date(T("2026-12-15T16:00:00Z") + min * 60_000).toISOString();
const state = (o: { ships?: LiveVessel[] | null; shipsError?: string; newest?: RunInfo[] | null; error?: string | null; last?: string | null; now: number }) =>
  freshness(
    { data: o.ships === undefined ? [live({ position_ts: after(-2) })] : o.ships, error: o.shipsError ?? null },
    { data: o.newest === undefined ? [run(after(0))] : o.newest, error: o.error ?? null },
    o.last ?? null,
    T(after(o.now)),
  );

test("current while the newest run and its newest position are at most STALE_MIN old", () => {
  assert.deepEqual(state({ now: 0 }), { kind: "current" });
  assert.deepEqual(state({ now: STALE_MIN, ships: [live({ position_ts: after(0) })] }), { kind: "current" });
});

test("the ETA job stopped when the newest run is older, also when its positions are old too", () => {
  assert.deepEqual(state({ now: STALE_MIN + 1 }), { kind: "run_stopped", since: after(0) });
  assert.deepEqual(state({ now: STALE_MIN + 1, ships: [live({ position_ts: after(5) })] }), { kind: "run_stopped", since: after(0) });
});

test("a fresh run with old positions: since its newest position", () => {
  const ships = [live({ mmsi: 1, position_ts: after(-9) }), live({ mmsi: 2, position_ts: after(-3) }), live({ mmsi: 3, position_ts: after(-7) })];
  assert.deepEqual(state({ now: STALE_MIN - 3, ships }), { kind: "current" });
  assert.deepEqual(state({ now: STALE_MIN - 2, ships }), { kind: "old_positions", since: after(-3) });
});

test("ships of an earlier run say nothing about the feed", () => {
  // the ships of 17:00 are still on the page, and the newest run is the one of 17:30
  const newest = [run(after(30))];
  assert.deepEqual(state({ now: STALE_MIN + 1, newest, ships: [live({ position_ts: after(5) })] }), { kind: "current" }, "the new ones come within a minute");
  assert.deepEqual(state({ now: STALE_MIN + 1, newest }), { kind: "loading" }, "old positions, but newer ones are on their way");
  assert.deepEqual(state({ now: STALE_MIN - 1 }), { kind: "old_positions", since: after(-2) }, "these are the newest ships");
});

test("the newest ships could not be loaded: which run the page shows instead", () => {
  const newest = [run(after(15))];
  const old = live({}).scored_at;
  assert.deepEqual(state({ now: 16, newest, shipsError: "down" }), { kind: "ships_unknown", run: old });
  assert.deepEqual(state({ now: STALE_MIN + 20, newest: [run(after(STALE_MIN + 15))], shipsError: "down" }), { kind: "ships_unknown", run: old }, "not the feed's fault");
  assert.deepEqual(state({ now: 5, shipsError: "down" }), { kind: "current" }, "the page has the ships of the newest run");
  assert.deepEqual(state({ now: 16, newest, ships: [], shipsError: "down" }), { kind: "ships_unknown", run: null }, "the newest run saw ships");
  const silent = [{ ...run(after(15)), data_until: null }];
  assert.deepEqual(state({ now: 16, newest: silent, ships: [], shipsError: "down", last: after(-90) }), { kind: "silent", since: after(-90) });
});

test("a silent feed: no ships and an old last position, while the ETA job still runs", () => {
  const last = after(-60 * 24 * 5);
  assert.deepEqual(state({ now: 5, ships: [], last }), { kind: "silent", since: last });
  assert.deepEqual(state({ now: STALE_MIN, ships: [], last }), { kind: "silent", since: last });
  assert.deepEqual(state({ now: STALE_MIN + 1, ships: [], last }), { kind: "run_stopped", since: after(0) }, "without a newer run nobody knows about the feed");
  assert.deepEqual(state({ now: STALE_MIN + 90, ships: [], last }), { kind: "run_stopped", since: after(0) });
  assert.deepEqual(state({ now: 5, ships: [], newest: null, error: "down", last }), { kind: "run_unknown" });
  assert.deepEqual(state({ now: 5, ships: [] }), { kind: "silent", since: null }, "no stored run has a position");
  assert.deepEqual(state({ now: 5, ships: [], last: after(-1) }), { kind: "current" }, "the feed runs, only no ship is near");
});

test("the newest run could not be loaded: its age is unknown, unless the last answer is still fresh", () => {
  assert.deepEqual(state({ now: 5, newest: null, error: "down" }), { kind: "run_unknown" });
  assert.deepEqual(state({ now: 5, ships: null, newest: null, error: "down" }), { kind: "run_unknown" });
  assert.deepEqual(state({ now: 5, error: "down" }), { kind: "current" });
  assert.deepEqual(state({ now: STALE_MIN + 1, error: "down" }), { kind: "run_unknown" });
});

test("no run stored, and nothing said before the answers are in", () => {
  assert.deepEqual(state({ now: 5, ships: [], newest: [] }), { kind: "no_runs" });
  assert.deepEqual(state({ now: 5, ships: null }), { kind: "loading" });
  assert.deepEqual(state({ now: 5, newest: null }), { kind: "loading" });
  assert.deepEqual(state({ now: 5, ships: [], newest: null }), { kind: "loading" });
});

test("what each state says, with its time", () => {
  const now = T("2026-12-24T17:20:00Z");
  assert.equal(freshnessText({ kind: "current" }, now), null);
  assert.equal(freshnessText({ kind: "loading" }, now), null);
  assert.deepEqual(freshnessText({ kind: "silent", since: "2026-12-19T14:14:20Z" }, now), [
    "No new positions since Sat 19 Dec 15:14 (5 d 3 h ago).",
    "The live feed is silent, so the list and the map are empty.",
  ]);
  assert.deepEqual(freshnessText({ kind: "silent", since: null }, now), ["The live feed is silent, so the list and the map are empty."]);
  assert.equal(freshnessText({ kind: "silent", since: null }, now, true)?.[1], "Pick an earlier run above to see one with ships.");
  assert.equal(freshnessText({ kind: "silent", since: null }, now, false)?.[1], `None of the newest ${RUNS_LOADED} runs has a ship coming in.`);
  assert.equal(freshnessText({ kind: "run_stopped", since: "2026-12-24T16:15:00Z" }, now, true)?.length, 2, "only a silent feed points to the buttons");
  assert.deepEqual(freshnessText({ kind: "run_stopped", since: "2026-12-24T16:15:00Z" }, now), [
    "The last ETA run was at Thu 24 Dec 17:15 (1 h 5 min ago).",
    "The ETAs are paused until a new run comes in.",
  ]);
  assert.deepEqual(freshnessText({ kind: "old_positions", since: "2026-12-24T16:49:00Z" }, now), [
    "No new positions since Thu 24 Dec 17:49 (31 min ago).",
    "The ETAs are paused until new positions come in.",
  ]);
  assert.deepEqual(freshnessText({ kind: "no_runs" }, now), ["No ETA run is stored yet."]);
  assert.deepEqual(freshnessText({ kind: "run_unknown" }, now), [
    "The time of the last ETA run could not be loaded, so the page cannot tell how fresh the positions and ETAs are.",
  ]);
  assert.deepEqual(freshnessText({ kind: "ships_unknown", run: "2026-12-24T17:00:00Z" }, now), [
    "The newest ships could not be loaded.",
    "The list and the map show the 18:00 run.",
  ]);
  assert.deepEqual(freshnessText({ kind: "ships_unknown", run: null }, now), ["The newest ships could not be loaded.", "The list and the map are empty."]);
});

test("the last position is the newest data_until, also when the newest runs have none", () => {
  const runs = [run(after(30)), run(after(15)), run(after(0)), run(after(-15))];
  runs[0].data_until = null;
  runs[1].data_until = null;
  assert.equal(lastPosition(runs), after(0));
  assert.equal(lastPosition([runs[0], runs[1]]), null);
  assert.equal(lastPosition([]), null);
});

test("a new run joins the list once, in its place", () => {
  const list = [run(after(0)), run(after(-15))];
  const joined = withRun(list, run(after(15)));
  assert.deepEqual(joined.map((r) => r.scored_at), [after(15), after(0), after(-15)]);
  assert.equal(withRun(joined, run(after(15))), joined, "the same list when it is already there");
  assert.deepEqual(withRun([], run(after(0))).length, 1);
});

test("runs the page slept through leave a hole after its list", () => {
  const list = [run(after(0)), run(after(-15)), run(after(-90))];
  const joined = (...at: number[]) => at.map((m) => run(after(m))).reduce(withRun, list);
  assert.equal(missedRuns(list, list), false, "an old hole in the list itself is none: the job had stopped");
  assert.equal(missedRuns(joined(15, 30), list), false);
  assert.equal(missedRuns(joined(30), list), true);
  assert.equal(missedRuns(joined(15, 60, 75), list), true);
  assert.equal(missedRuns(joined(15, 60, 75), joined(15, 60)), false, "loaded again since");
  assert.equal(missedRuns([run(after(0))], null), false, "the list is still loading");
  assert.equal(missedRuns([run(after(0))], []), false);
});

test("the line at the top counts the ships of the run, and leaves the count out without ships", () => {
  const rows = [live({ mmsi: 1, scored_at: "2026-12-15T17:15:00Z" }), live({ mmsi: 2, scored_at: "2026-12-15T17:15:00Z" })];
  assert.equal(headText(rows), "2 ships near the port at the 18:15 run. Positions come with each run, every 15 minutes.");
  assert.equal(headText(rows.slice(1)), "1 ship near the port at the 18:15 run. Positions come with each run, every 15 minutes.");
  assert.equal(headText([]), "Positions come with each run, every 15 minutes.");
});

test("the run in the address", () => {
  assert.deepEqual(runInAddress("#/now?run=2026-12-15T17:15:00Z"), { kind: "replay", run: "2026-12-15T17:15:00Z" });
  // as a browser or a mail program may write it
  assert.deepEqual(runInAddress("#/now?run=2026-12-15T17%3A15%3A00Z"), { kind: "replay", run: "2026-12-15T17:15:00Z" });
  assert.deepEqual(runInAddress("#now?run=2026-12-15T17:15:00Z"), { kind: "replay", run: "2026-12-15T17:15:00Z" });
});

test("an address without a run is the live page", () => {
  for (const address of ["", "#", "#/", "#/now", "#/now?", "#/now?other=1", "#/history", "#/history?run=2026-12-15T17:15:00Z"]) {
    assert.deepEqual(runInAddress(address), { kind: "live" }, address);
  }
});

test("a run that is not a time in UTC is no run", () => {
  for (const run of ["", "yesterday", "2026-12-15", "17:15", "2026-13-45T17:15:00Z", "2026-02-30T10:00:00Z", "2026-12-15T17:15:00", "1", "2026-12-15T17:15:00Z&", "%"]) {
    assert.deepEqual(runInAddress(`#/now?run=${encodeURIComponent(run)}`), { kind: "nonsense" }, run);
  }
});

test("an address made for a run leads back to it", () => {
  assert.equal(addressOf("2026-12-15T17:15:00Z"), "#/now?run=2026-12-15T17:15:00Z");
  assert.equal(addressOf(null), "#/now");
});

const visit = (arrival: string, known = true): Visit => ({
  port: "dkebj", visit_id: arrival, mmsi: 1, name: "A", ship_type: "Cargo", length: 100,
  large: true, arrival, departure: null, stay_min: null, quality: "complete",
  quality_reason: null, messages: 1, max_gap_min: 0, block: 0, month: "2026-12",
  group: "merchant", merchant: true, profiled: true, known_arrival: known,
});

test("arrivals by hour average over every such weekday, known arrivals only", () => {
  // Wed 2 Dec and Wed 9 Dec in a history from Tue 1 Dec to Thu 10 Dec: 2 Wednesdays
  const v = [
    visit("2026-12-01T08:00:00Z"),
    visit("2026-12-02T14:10:00Z"), // 15:10 Danish
    visit("2026-12-09T14:50:00Z"),
    visit("2026-12-09T15:00:00Z", false),
    visit("2026-12-10T09:00:00Z"),
  ];
  const a = arrivalsByHour(v, 2);
  assert.equal(a.days, 2);
  assert.equal(a.perHour[15], 1);
  assert.equal(a.perDay, 1);
  assert.equal(arrivalsByHour([v[1], v[2]], 2).days, 2, "the first and the last day count too");
});

// Runs every 15 minutes, newest first, with these many ships coming in
const runsWith = (...coming: number[]) => coming.map((n, i) => run(after(-15 * i), n));
const times = (runs: RunInfo[]) => runs.map((r) => (T(r.scored_at) - T(after(0))) / 60_000);

test("the run buttons are the earlier runs with a ship coming in, oldest first", () => {
  assert.deepEqual(times(replayRuns(runsWith(0, 2, 0, 1, 3))), [-60, -45, -15]);
  assert.deepEqual(replayRuns(runsWith(0, 0, 0)), []);
  assert.deepEqual(replayRuns([]), []);
});

test("the newest run has no button of its own: Latest shows it", () => {
  assert.deepEqual(times(replayRuns(runsWith(4, 0, 1))), [-30]);
  assert.deepEqual(replayRuns(runsWith(4)), []);
});

test("no more buttons than the settings file says, and then the newest ones", () => {
  const runs = replayRuns(runsWith(...new Array(RUN_BUTTONS + 10).fill(1)));
  assert.equal(runs.length, RUN_BUTTONS);
  assert.deepEqual([times(runs)[0], times(runs).at(-1)], [-15 * RUN_BUTTONS, -15]);
});

test("the count on Latest, and none when the newest run saw no ships", () => {
  assert.equal(comingIn(run(after(0), 3)), 3);
  assert.equal(comingIn(run(after(0), 0)), 0);
  assert.equal(comingIn({ ...run(after(0)), data_until: after(-30) }), 0, "a position of 30 minutes before still counts");
  assert.equal(comingIn({ ...run(after(0)), data_until: after(-31) }), null);
  assert.equal(comingIn({ ...run(after(0)), data_until: null }), null);
  assert.equal(comingIn(null), null, "not loaded");
});

// A visit from one hour to another on 1 Dec, merchant unless said otherwise; no end means still open
const stay = (from: number, to: number | null, merchant = true): Visit => ({
  ...visit(new Date(Date.UTC(2026, 11, 1, from)).toISOString()), merchant,
  departure: to === null ? null : new Date(Date.UTC(2026, 11, 1, to)).toISOString(),
});

test("the port limit is the most ships in port at one moment, merchant ships apart", () => {
  // 8 to 12, 9 to 11 and 10 to 14 overlap from 10 to 11: three ships, two of them merchant
  assert.deepEqual(portLimits([stay(10, 14, false), stay(8, 12), stay(9, 11), stay(13, 15)]), { merchant: 2, all: 3 });
});

test("a ship that leaves when another arrives is not in port with it", () => {
  assert.deepEqual(portLimits([stay(8, 10), stay(10, 12)]), { merchant: 1, all: 1 });
  assert.deepEqual(portLimits([stay(10, 12), stay(8, 10)]), { merchant: 1, all: 1 });
});

test("only visits with a departure count for the port limit", () => {
  assert.deepEqual(portLimits([stay(8, 12), stay(9, null), stay(9, null, false)]), { merchant: 1, all: 1 });
  assert.deepEqual(portLimits([stay(9, null)]), { merchant: null, all: null });
  assert.deepEqual(portLimits([stay(8, 12, false)]), { merchant: null, all: 1 }, "no merchant ship ever left");
});

const parked = (n: number, merchant: boolean) =>
  Array.from({ length: n }, (_, i) => live({ mmsi: 100 + i + (merchant ? 0 : 500), merchant }));
const limits = { merchant: 4, all: 9 };

test("a merchant ship is compared with the merchant ships in port", () => {
  const text = (n: number) => waitText(true, [...parked(n, true), ...parked(2, false)], limits);
  assert.deepEqual(text(3), { answer: "No wait expected.", why: "3 merchant ships in port, the most seen before is at least 4." });
  assert.deepEqual(text(4), { answer: "May have to wait.", why: "4 merchant ships in port, the most seen before is at least 4." });
  assert.equal(text(5).answer, "May have to wait.");
  assert.equal(text(1).why, "1 merchant ship in port, the most seen before is at least 4.");
});

test("every other ship is compared with all ships in port", () => {
  const text = (n: number) => waitText(false, [...parked(2, true), ...parked(n - 2, false)], limits);
  assert.deepEqual(text(8), { answer: "No wait expected.", why: "8 ships in port, the most seen before is at least 9." });
  assert.deepEqual(text(9), { answer: "May have to wait.", why: "9 ships in port, the most seen before is at least 9." });
  assert.equal(text(10).answer, "May have to wait.");
});

test("only ships in port fill the port", () => {
  const rows = [...parked(3, true), live({ mmsi: 1, status: "heading_in" }), live({ mmsi: 2, status: "waiting_off_port" })];
  assert.equal(waitText(true, rows, limits).answer, "No wait expected.");
});

test("without a limit the wait is unknown", () => {
  assert.deepEqual(waitText(true, parked(3, true), null), { answer: "Wait unknown", why: "" });
  assert.deepEqual(waitText(true, parked(3, true), { merchant: null, all: 9 }), { answer: "Wait unknown", why: "" });
  assert.equal(waitText(false, parked(3, true), { merchant: null, all: 9 }).answer, "No wait expected.");
});
