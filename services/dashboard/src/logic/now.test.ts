import assert from "node:assert/strict";
import { test } from "node:test";
import type { ForecastVessel, LiveVessel, RunInfo, Visit } from "../api.ts";
import {
  aheadPoint, arrivalsByHour, etaView, fitPadding, freshness, leadText, listOrder, matchesFilter, replayRuns,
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

test("fresh when the newest position and the last run are under 30 minutes old", () => {
  const f = freshness([live({})], [run("2026-12-15T16:00:00Z")], T("2026-12-15T16:20:00Z"));
  assert.equal(f.stale, false);
  assert.equal(f.newestPosition, "2026-12-15T15:58:00Z");
});

test("stale when positions or runs are older than 30 minutes, or there are none", () => {
  const late = freshness([live({})], [run("2026-12-15T16:00:00Z")], T("2026-12-15T16:45:00Z"));
  assert.deepEqual([late.stale, late.positionsStale, late.runStale, late.staleSinceMin], [true, true, true, 47]);
  const feedOnly = freshness([live({ position_ts: "2026-12-15T15:10:00Z" })], [run("2026-12-15T16:00:00Z")], T("2026-12-15T16:05:00Z"));
  assert.deepEqual([feedOnly.positionsStale, feedOnly.runStale], [true, false]);
  assert.equal(freshness([], [], T("2026-12-15T16:05:00Z")).stale, true);
});

const fc = (o: Partial<ForecastVessel>): ForecastVessel => ({
  ...(live({}) as unknown as ForecastVessel), data_until: null, model_version: "v", destination: null,
  distance_nm: 4, closing_speed_kn: 8, status: "heading_in", eta: "2026-12-15T16:30:00Z",
  minutes_to_arrival: 30, method: "distance_speed", crew_eta: null, range_min: 13, ...o,
});

test("our ETA shows the range only for distance and speed within 2 hours", () => {
  const v = etaView(fc({}), { inside: 50, n: 66, maxLeadMin: 120 });
  assert.equal(v.range, "±13 min");
  assert.match(v.note, /held 76 % of the time live \(50 of 66 ETAs up to 2 hours out\)/);
  assert.equal(etaView(fc({ method: "model", range_min: null }), null).range, null);
  assert.match(etaView(fc({ method: "model", range_min: null }), null).note, /No live accuracy yet/);
  assert.match(etaView(fc({ range_min: null, minutes_to_arrival: 150 }), null).note, /No range/);
});

test("a crew ETA not after the run time counts as already passed", () => {
  assert.equal(etaView(fc({ crew_eta: "2026-12-15T16:00:00Z" }), null).crewPassed, true);
  assert.equal(etaView(fc({ crew_eta: "2026-12-15T16:40:00Z" }), null).crewPassed, false);
  assert.equal(etaView(fc({}), null).crewPassed, null);
});

test("the list filter and order", () => {
  const rows = [
    live({ mmsi: 3, name: "TUG", group: "tugs_pilots", merchant: false }),
    live({ mmsi: 2, name: "ARK DANIA", status: "heading_in" }),
    live({ mmsi: 1, name: "BALDER R", group: "dredging", merchant: false, status: "heading_in" }),
  ];
  assert.deepEqual([...rows].sort(listOrder).map((r) => r.mmsi), [2, 1, 3]);
  const all = { q: "", status: "all" as const, group: "all", merchantOnly: false };
  assert.equal(rows.filter((r) => matchesFilter(r, { ...all, merchantOnly: true })).length, 1);
  assert.equal(rows.filter((r) => matchesFilter(r, { ...all, q: "balder" })).length, 1);
  assert.equal(rows.filter((r) => matchesFilter(r, { ...all, q: "3" })).length, 1);
  assert.equal(rows.filter((r) => matchesFilter(r, { ...all, status: "heading_in", group: "dredging" })).length, 1);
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
});

test("the heading line and the runs to replay", () => {
  const [lon, lat] = aheadPoint(55.45, 8.3, 6, 90, 10) as [number, number];
  assert.ok(Math.abs(lat - 55.45) < 1e-9 && lon > 8.3);
  assert.equal(aheadPoint(55.45, 8.3, 0.2, 90), null);
  assert.equal(aheadPoint(55.45, 8.3, 6, null), null);
  const runs = [run("2026-12-15T16:00:00Z", 2), run("2026-12-15T16:15:00Z"), run("2026-12-15T15:45:00Z", 1)];
  assert.deepEqual(replayRuns(runs).map((r) => r.scored_at.slice(11, 16)), ["16:00", "15:45"]);
});

test("the lead in words", () => {
  assert.equal(leadText(120), "2 hours");
  assert.equal(leadText(60), "1 hour");
  assert.equal(leadText(90), "90 minutes");
});

test("the map fit keeps clear of the open layers panel on a wide map", () => {
  assert.deepEqual(fitPadding(250, 1000), { top: 40, bottom: 40, left: 40, right: 274 });
});

test("the map fit uses even padding when the panel is closed, hidden or the map is narrow", () => {
  assert.equal(fitPadding(0, 1000).right, 40);
  assert.equal(fitPadding(250, 600).right, 40);
});
