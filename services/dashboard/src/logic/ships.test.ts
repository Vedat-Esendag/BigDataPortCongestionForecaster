import assert from "node:assert/strict";
import { test } from "node:test";
import type { ForecastVessel, LiveVessel, RunInfo } from "../api.ts";
import {
  cardFacts, coming, counts, emptyText, etaCells, etaState, matches, nameOf, noShipsText, others, rowsOfRun, shipsOf, shown, typeCounts,
  type EtaState, type LiveFilter, type Ship, type Stays,
} from "./ships.ts";

const RUN = "2026-12-15T17:15:00Z"; // 18:15 Danish time

const live = (o: Partial<LiveVessel>): LiveVessel => ({
  port: "dkebj", scored_at: RUN, mmsi: 1, name: "A", ship_type: "Cargo", lat: 55.47, lon: 8.42, sog: 0,
  cog: null, position_ts: "2026-12-15T17:14:00Z", status: "heading_in", group: "merchant", merchant: true,
  profiled: true, length: 120, width: 20, flag: "Denmark", imo: null, ...o,
});
const row = (o: Partial<ForecastVessel>): ForecastVessel => ({
  ...(live({}) as unknown as ForecastVessel), data_until: null, model_version: "v", destination: null,
  distance_nm: 4.34, closing_speed_kn: 8, status: "heading_in", eta: "2026-12-15T17:31:40Z",
  minutes_to_arrival: 30, method: "distance_speed", crew_eta: null, range_min: 13, ...o,
});
const run = (ships: number, scored_at = RUN): RunInfo => ({
  port: "dkebj", scored_at, data_until: scored_at, ships, heading_in: ships, waiting_off_port: 0,
  leaving: 0, model_version: "v",
});

// The run of 15 Dec 18:15 in small: three ships coming in, one pilot boat with them, and others
const LIVE = [
  live({ mmsi: 11, name: "MASTER", ship_type: "HSC", merchant: false, group: "wind_crew" }),
  live({ mmsi: 12, name: "WINDSUPPLIER", ship_type: "Passenger", merchant: false, group: "passenger" }),
  live({ mmsi: 13, name: "FIRMUS", ship_type: "HSC", merchant: false, group: "wind_crew" }),
  live({ mmsi: 14, name: "DANPILOT LIMA", ship_type: "Pilot", merchant: false, group: "tugs_pilots" }),
  live({ mmsi: 21, name: "BALDER R", ship_type: "Dredging", status: "waiting_off_port", group: "dredging", merchant: false }),
  live({ mmsi: 31, name: "WIND PEAK", status: "in_port" }),
  live({ mmsi: 32, name: null, status: "in_port", ship_type: null, merchant: false, group: "offshore_service" }),
  live({ mmsi: 33, name: "ARCTIC OCEAN", status: "in_port" }),
];
const ROWS = [
  row({ mmsi: 11, eta: "2026-12-15T17:17:10Z", crew_eta: "2026-12-14T17:30:00Z" }),
  row({ mmsi: 12, eta: "2026-12-15T17:20:30Z", crew_eta: null }),
  row({ mmsi: 13, eta: "2026-12-15T17:31:40Z", crew_eta: "2026-12-15T12:00:00Z" }),
  row({ mmsi: 21, status: "waiting_off_port", eta: null, range_min: null }),
];
const all: LiveFilter = { q: "", show: "all", type: null, merchantOnly: false };
const names = (ships: Ship[]) => ships.map((s) => nameOf(s.v));
const SHIPS = shipsOf(LIVE, ROWS, "current");

test("the ETAs only count when they are of the run the ships are from", () => {
  assert.equal(rowsOfRun(LIVE, ROWS, [run(4)]), ROWS);
  assert.equal(rowsOfRun(LIVE, [row({ scored_at: "2026-12-15T17:00:00Z" })], [run(4)]), null, "an older run");
  assert.equal(rowsOfRun(LIVE, [row({ scored_at: "2026-12-15T17:30:00Z" })], [run(4)]), null, "a newer run");
  assert.equal(rowsOfRun(LIVE, null, [run(4)]), null, "not loaded");
});

test("an empty answer has no run in it: it counts when the run had no ETAs to give", () => {
  assert.deepEqual(rowsOfRun(LIVE, [], [run(4, "2026-12-15T17:00:00Z"), run(0)]), []);
  assert.equal(rowsOfRun(LIVE, [], [run(4)]), null, "the run had four, so this answer is of another run");
  assert.equal(rowsOfRun(LIVE, [], [run(0, "2026-12-15T17:00:00Z")]), null, "this run is not in the list yet");
  assert.deepEqual(rowsOfRun(LIVE, [], []), [], "the runs could not be loaded: nobody else to ask");
});

test("what the page knows of the ETAs", () => {
  const state = (o: { ships?: LiveVessel[] | null; rows?: ForecastVessel[] | null; failed?: boolean; fresh?: Parameters<typeof etaState>[3] }) =>
    etaState(o.ships === undefined ? LIVE : o.ships, o.rows === undefined ? ROWS : o.rows, o.failed ?? false, o.fresh ?? "current");
  assert.equal(state({}), "current");
  assert.equal(state({ ships: null }), "loading");
  assert.equal(state({ rows: null }), "loading");
  assert.equal(state({ fresh: "loading" }), "loading", "not before the page knows how old the run is");
  assert.equal(state({ rows: null, failed: true }), "failed");
  assert.equal(state({ failed: true }), "current", "the last answer still fits the run");
  assert.equal(state({ ships: [], rows: [], fresh: "silent" }), "no_ships");
  for (const fresh of ["run_stopped", "old_positions", "run_unknown"] as const) {
    assert.equal(state({ fresh }), "paused");
    assert.equal(state({ fresh, rows: null, failed: true }), "failed");
  }
});

test("the search takes a part of the name or the MMSI, also for a ship without a name", () => {
  const found = (q: string) => names(SHIPS.filter((s) => matches(s, { ...all, q })));
  assert.deepEqual(found(" wind "), ["WINDSUPPLIER", "WIND PEAK"]);
  assert.deepEqual(found("32"), ["MMSI 32"]);
  assert.deepEqual(found("mmsi 3"), ["MMSI 32"]);
  assert.deepEqual(found("13"), ["FIRMUS"], "the MMSI of a ship with a name");
  assert.deepEqual(found("2"), ["WINDSUPPLIER", "BALDER R", "MMSI 32"], "12, 21 and 32: any part of it");
});

test("a name with two spaces in it is sorted and found as it reads", () => {
  const boats = shipsOf(["DANPILOT  SPAR ES", "DANPILOT LIMA", " "].map((name, i) => live({ mmsi: 41 + i, name, status: "in_port" })), [], "current");
  assert.deepEqual(names(others(boats)[0].ships), ["DANPILOT LIMA", "DANPILOT SPAR ES", "MMSI 43"]);
  assert.deepEqual(names(boats.filter((s) => matches(s, { ...all, q: "danpilot spar" }))), ["DANPILOT SPAR ES"]);
});

test("the ships by type, the largest group first, with a name for a type that was not received", () => {
  assert.deepEqual(typeCounts(SHIPS), [
    ["Cargo", 2], ["Fast craft", 2], ["Dredging", 1], ["Passenger", 1], ["Pilot", 1], ["Type not received", 1],
  ]);
  assert.deepEqual(typeCounts([]), []);
  assert.deepEqual(names(SHIPS.filter((s) => matches(s, { ...all, type: "Type not received" }))), ["MMSI 32"]);
});

test("only ships coming in are judged, also when others have a row of ETAs", () => {
  assert.deepEqual(names(SHIPS.filter((s) => s.judged)), ["MASTER", "WINDSUPPLIER", "FIRMUS", "DANPILOT LIMA"]);
});

test("each filter has its count, after the search, the merchant button and the type", () => {
  assert.deepEqual(counts(SHIPS, all, true), { all: "8", heading_in: "4", late: "1", waiting_off_port: "1", leaving: "0", in_port: "3" });
  assert.deepEqual(counts(SHIPS, { ...all, show: "leaving" }, true).all, "8", "the picked filter itself does not change the counts");
  assert.deepEqual(counts(SHIPS, { ...all, q: "wind" }, true), { all: "2", heading_in: "1", late: "0", waiting_off_port: "0", leaving: "0", in_port: "1" });
  assert.deepEqual(counts(SHIPS, { ...all, merchantOnly: true }, true), { all: "2", heading_in: "0", late: "0", waiting_off_port: "0", leaving: "0", in_port: "2" });
  assert.deepEqual(new Set(Object.values(counts(SHIPS, { ...all, q: "no such ship" }, true))), new Set(["0"]));
  assert.deepEqual(counts(SHIPS, { ...all, type: "Fast craft" }, true), { all: "2", heading_in: "2", late: "1", waiting_off_port: "0", leaving: "0", in_port: "0" });
});

test("Late never shows 0 while the late ships are unknown", () => {
  assert.equal(counts(SHIPS, all, false).late, "1", "a ship known to be late");
  assert.equal(counts(SHIPS, { ...all, q: "master" }, false).late, "–");
  assert.equal(counts(shipsOf(LIVE, ROWS, "paused"), all, false).late, "–", "paused ETAs are not judged");
  assert.equal(counts(shipsOf(LIVE, null, "failed"), all, false).late, "–");
});

test("without ships every count is a dash", () => {
  assert.deepEqual(new Set(Object.values(counts([], all, false))), new Set(["–"]));
});

test("ships coming in: late first, then by our ETA, the ones without an ETA last", () => {
  assert.deepEqual(names(coming(SHIPS)), ["FIRMUS", "MASTER", "WINDSUPPLIER", "DANPILOT LIMA"]);
  assert.deepEqual(names(coming(shipsOf(LIVE, ROWS, "paused"))), ["MASTER", "WINDSUPPLIER", "FIRMUS", "DANPILOT LIMA"], "nothing is late while paused");
  assert.deepEqual(names(coming(shipsOf(LIVE, null, "loading"))), ["DANPILOT LIMA", "FIRMUS", "MASTER", "WINDSUPPLIER"], "by name without ETAs");
});

test("the other ships by state and by name, without the empty groups", () => {
  assert.deepEqual(others(SHIPS).map((g) => [g.status, names(g.ships)]), [
    ["waiting_off_port", ["BALDER R"]],
    ["in_port", ["ARCTIC OCEAN", "MMSI 32", "WIND PEAK"]],
  ]);
  const leaving = shipsOf([...LIVE, live({ mmsi: 22, name: "GOING OUT", status: "leaving" })], ROWS, "current");
  assert.deepEqual(others(leaving).map((g) => g.status), ["waiting_off_port", "leaving", "in_port"]);
});

test("the ships a filter shows, for the list and the map", () => {
  assert.equal(shown(SHIPS, all).length, 8);
  assert.deepEqual(names(shown(SHIPS, { ...all, show: "late" })), ["FIRMUS"]);
  assert.deepEqual(names(shown(SHIPS, { ...all, show: "in_port", merchantOnly: true })), ["WIND PEAK", "ARCTIC OCEAN"]);
});

const cells = (o: Partial<ForecastVessel>, state: EtaState = "current") => etaCells(shipsOf([live({})], [row(o)], state)[0], state);

test("the two ETAs of a late ship", () => {
  assert.deepEqual(cells({ crew_eta: "2026-12-15T12:00:00Z" }), {
    provided: { time: "13:00", note: "from the ship" },
    predicted: { time: "18:31", range: "±13 min", note: "5 h 31 late" },
    late: true,
  });
});

test("a ship that is not late, one that sent no ETA, and one of which the API sends no range", () => {
  const verdict = (crew_eta: string) => {
    const { predicted, late } = cells({ crew_eta })!;
    return [predicted.note, late];
  };
  assert.deepEqual(verdict("2026-12-15T17:30:00Z"), ["on time", false]);
  assert.deepEqual(verdict("2026-12-15T17:10:00Z"), ["21 min later", false]);
  assert.deepEqual(verdict("2026-12-15T18:00:00Z"), ["29 min early", false]);
  assert.deepEqual(cells({ crew_eta: null }), {
    provided: { time: "None", note: "not sent" },
    predicted: { time: "18:31", range: "±13 min", note: "" },
    late: false,
  });
  assert.equal(cells({ range_min: null })?.predicted.range, "");
});

test("an ETA that is out of date says so, with its day when that is another day", () => {
  assert.deepEqual(cells({ crew_eta: "2026-12-14T17:30:00Z" })?.provided, { time: "18:30", note: "out of date, 14 Dec" });
  assert.deepEqual(cells({ crew_eta: "2026-12-15T08:00:00Z" })?.provided, { time: "09:00", note: "out of date" });
  assert.deepEqual(cells({ crew_eta: "2026-12-15T23:40:00Z" })?.provided, { time: "00:40", note: "out of date, 16 Dec" }, "a later day, by Danish time");
  assert.equal(cells({ crew_eta: "2026-12-14T17:30:00Z" })?.predicted.note, "", "no gap to an ETA that is out of date");
});

test("paused ETAs stay, without late or early", () => {
  assert.deepEqual(cells({ crew_eta: "2026-12-15T12:00:00Z" }, "paused"), {
    provided: { time: "13:00", note: "from the ship" },
    predicted: { time: "18:31", range: "±13 min", note: "paused" },
    late: false,
  });
  assert.equal(cells({ crew_eta: "2026-12-14T17:30:00Z" }, "paused")?.provided.note, "out of date, 14 Dec");
});

test("a ship without a row is not predicted, but only when both answers are in", () => {
  const pilot = (rows: ForecastVessel[] | null, state: EtaState) => etaCells(shipsOf([LIVE[3]], rows, state)[0], state);
  assert.equal(pilot(ROWS, "current"), null);
  assert.equal(pilot([], "paused"), null);
  const dash = { provided: { time: "–", note: "" }, predicted: { time: "–", range: "", note: "" }, late: false };
  assert.deepEqual(pilot(null, "loading"), dash);
  assert.deepEqual(pilot(null, "failed"), dash);
});

test("what the list says when a filter leaves nothing", () => {
  const text = (o: Partial<LiveFilter>, ships = SHIPS, lateKnown = true) => emptyText(ships, { ...all, ...o }, lateKnown);
  const parked = shipsOf(LIVE.filter((v) => v.status === "in_port"), [], "current");
  assert.equal(text({}), null, "there are ships coming in");
  assert.equal(text({}, parked), "No ships were coming in at this run.");
  assert.equal(text({}, parked, false), "No ships were coming in at this run.", "also with a grey gauge");
  assert.equal(text({ q: "wind" }, parked), "No ships were coming in at this run.", "WIND PEAK is in the list below it");
  assert.equal(text({ q: "no such ship" }, parked), "No ship matches the filters.");
  assert.equal(text({ show: "heading_in" }, parked), "No ships were coming in at this run.");
  assert.equal(text({ show: "late" }, parked), "No late ships.");
  assert.equal(text({ show: "late" }, parked, false), "Late ships unknown");
  assert.equal(text({ show: "late" }, SHIPS, false), null, "a ship known to be late is listed");
  assert.equal(text({ q: "balder" }), "No incoming ship matches the filters.");
  assert.equal(text({ show: "late", q: "master" }), "No incoming ship matches the filters.");
  assert.equal(text({ show: "late", q: "master" }, SHIPS, false), "Late ships unknown");
  assert.equal(text({ show: "leaving" }), "No ships were leaving at this run.");
  assert.equal(text({ show: "waiting_off_port" }, parked), "No ships were waiting off port at this run.");
  assert.equal(text({ show: "in_port", q: "firmus" }), "No ship matches the filters.");
});

test("what stands in place of the list when the run has no ships", () => {
  assert.equal(noShipsText("silent"), "No positions: the live feed is silent.");
  assert.equal(noShipsText("no_runs"), "No positions: no ETA run is stored yet.");
  assert.equal(noShipsText("ships_unknown"), "No positions: the newest ships could not be loaded.");
  assert.equal(noShipsText("current"), "No ships in this run.");
});

// The facts on the card of a ship, one text each: "label: value (note)"
const facts = (v: Partial<LiveVessel>, f: Partial<ForecastVessel> | null, state: EtaState = "current", stays: Stays = "loading", period: string | null = "1 Aug to 8 Dec") => {
  const ship = shipsOf([live(v)], f && [row(f)], state)[0];
  return cardFacts(ship, state, stays, period).map((x) => `${x.label}: ${x.value}${x.note ? ` (${x.note})` : ""}`);
};

test("the card of a ship coming in: its two ETAs, the distance and the speed", () => {
  assert.deepEqual(facts({ sog: 8.36 }, { crew_eta: "2026-12-15T12:00:00Z" }), [
    "Provided ETA: 13:00 (from the ship)", "Predicted ETA: 18:31 ±13 min (5 h 31 late)", "Distance: 4.3 nm", "Speed: 8.4 kn",
  ]);
  const late = cardFacts(shipsOf([live({})], [row({ crew_eta: "2026-12-15T12:00:00Z" })], "current")[0], "current", "loading", null);
  assert.deepEqual(late.map((x) => x.tone), [undefined, "late", undefined, undefined]);
  assert.deepEqual(facts({}, { crew_eta: null, range_min: null }).slice(0, 2), ["Provided ETA: None (not sent)", "Predicted ETA: 18:31"]);
  assert.equal(facts({}, { crew_eta: "2026-12-14T17:30:00Z" })[0], "Provided ETA: 18:30 (out of date, 14 Dec)");
});

test("the card of a ship coming in while its ETAs are paused, not loaded or not predicted", () => {
  assert.deepEqual(facts({}, { crew_eta: "2026-12-15T12:00:00Z" }, "paused").slice(0, 2), ["Provided ETA: 13:00 (from the ship)", "Predicted ETA: 18:31 ±13 min (paused)"]);
  assert.equal(cardFacts(shipsOf([live({})], [row({})], "paused")[0], "paused", "loading", null)[1].tone, "paused");
  for (const state of ["loading", "failed"] as const) {
    assert.deepEqual(facts({ sog: 3 }, null, state), ["Provided ETA: –", "Predicted ETA: –", "Speed: 3.0 kn"], state);
  }
  const pilot = cardFacts(shipsOf([live({ ship_type: "Pilot", sog: 9 })], [], "current")[0], "current", "loading", null);
  assert.deepEqual(pilot.map((x) => `${x.label}: ${x.value}`), ["ETA: Not predicted", "Speed: 9.0 kn"]);
});

test("the card of a ship in port: what it is and how often it was here", () => {
  const port = (stays: Stays, v: Partial<LiveVessel> = {}, period: string | null = "1 Aug to 8 Dec") => facts({ status: "in_port", ...v }, null, "current", stays, period);
  assert.deepEqual(port({ visits: 38, usual_stay_min: 340 }), ["Length: 120 m", "Kind: Merchant", "Visits 1 Aug to 8 Dec: 38", "Usual stay: 5 h 40 min"]);
  assert.deepEqual(port({ visits: 1, usual_stay_min: null }, { length: null, merchant: false }), ["Length: Unknown", "Kind: Other", "Visits 1 Aug to 8 Dec: 1", "Usual stay: Unknown"]);
  assert.deepEqual(port({ visits: 0, usual_stay_min: null }).slice(2), ["Visits 1 Aug to 8 Dec: None seen", "Usual stay: Unknown"]);
  assert.deepEqual(port("loading").slice(2), ["Visits 1 Aug to 8 Dec: Loading", "Usual stay: Loading"]);
  assert.deepEqual(port("failed").slice(2), ["Visits 1 Aug to 8 Dec: Not loaded", "Usual stay: Not loaded"]);
  assert.equal(port("loading", {}, null)[2], "Visits: Loading", "the days come with the visits");
});

test("the card of a ship that waits or leaves: the distance and the speed", () => {
  assert.deepEqual(facts({ status: "waiting_off_port", sog: 0.2 }, { status: "waiting_off_port", eta: null }), ["Distance: 4.3 nm", "Speed: 0.2 kn"]);
  assert.deepEqual(facts({ status: "leaving", sog: null }, null), ["Speed: Unknown"], "without a row there is no distance");
  assert.deepEqual(facts({ status: "waiting_off_port", sog: 0 }, null), ["Speed: 0.0 kn"], "lying still is a speed too");
});
