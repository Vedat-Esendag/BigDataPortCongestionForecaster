import assert from "node:assert/strict";
import { test } from "node:test";
import type { Visit } from "../api.ts";
import {
  arrivalsPerDay, cards, dayStartMs, heatmap, inCell, inPeriod, inPortOnDay, periods, stayBins,
  visitsByGroup,
} from "./history.ts";

let id = 0;
const visit = (o: Partial<Visit>): Visit => ({
  port: "dkebj", visit_id: String(id++), mmsi: 1, name: "A", ship_type: "Cargo", length: 100,
  large: true, arrival: "2026-08-13T08:00:00Z", departure: "2026-08-13T20:00:00Z", stay_min: 720,
  quality: "complete", quality_reason: null, messages: 1, max_gap_min: 0, block: 0,
  month: "2026-08", group: "merchant", merchant: true, profiled: true, known_arrival: true, ...o,
});

const V = [
  visit({ arrival: "2026-08-01T00:00:00Z", known_arrival: false, quality: "incomplete", stay_min: null, departure: null, mmsi: 9 }),
  visit({ arrival: "2026-08-13T08:00:00Z" }),
  visit({ arrival: "2026-08-13T09:00:00Z", mmsi: 2, stay_min: 60, departure: "2026-08-13T10:00:00Z" }),
  visit({ arrival: "2026-08-14T10:00:00Z", mmsi: 3, group: "dredging", merchant: false, quality: "ambiguous", stay_min: 5 }),
  visit({ arrival: "2026-09-02T23:30:00Z", mmsi: 2, stay_min: 3000, departure: "2026-09-05T01:30:00Z" }),
];

test("presets end on the last arrival day and include each month", () => {
  const p = periods(V);
  assert.deepEqual(p.map((x) => x.id), ["all", "30d", "14d", "2026-08", "2026-09"]);
  assert.deepEqual([p[0].from, p[0].to], ["2026-08-01", "2026-09-03"]); // 23:30 UTC is 3 Sep in Denmark
  assert.deepEqual([p[2].from, p[2].to], ["2026-08-21", "2026-09-03"]);
  assert.equal(p[4].to, "2026-09-03");
  assert.equal(inPeriod(V, p[3]).length, 4);
});

test("cards: known arrivals, every vessel, the median complete stay, the busiest day", () => {
  const c = cards(V);
  assert.deepEqual([c.arrivals, c.vessels, c.usualStayMin, c.completeStays], [4, 4, 720, 3]);
  assert.deepEqual(c.busiestDay, { date: "2026-08-13", n: 2 });
});

test("arrivals per day fill empty days with 0 and leave out unknown arrivals", () => {
  const days = arrivalsPerDay(V, { id: "x", label: "", from: "2026-08-01", to: "2026-08-14" });
  assert.equal(days.length, 14);
  assert.equal(days[0].n, 0);
  assert.equal(days[12].n, 2);
});

test("the heatmap counts known arrivals by Danish weekday and 4-hour block", () => {
  const h = heatmap(V);
  assert.equal(h[3][2], 2); // Thu 13 Aug, 10:00 and 11:00 Danish
  assert.equal(h[3][0], 1); // Thu 3 Sep 01:30 Danish (2 Sep 23:30 UTC)
  assert.equal(h.flat().reduce((a, b) => a + b), 4);
  assert.equal(inCell(V, 3, 2).length, 2);
});

test("stay bins use complete stays only", () => {
  const bins = stayBins(V);
  assert.equal(bins[0].visits.length, 1); // 60 min
  assert.equal(bins[3].visits.length, 1); // 720 min
  assert.equal(bins[5].visits.length, 1); // 3000 min
  assert.equal(bins.reduce((a, b) => a + b.visits.length, 0), 3);
  assert.deepEqual(Object.keys(visitsByGroup(V)).sort(), ["dredging", "merchant"]);
});

test("who was in port on a day: overlapping visits, clipped to the Danish day", () => {
  assert.equal(new Date(dayStartMs("2026-12-15")).toISOString(), "2026-12-14T23:00:00.000Z");
  assert.equal(new Date(dayStartMs("2026-08-13")).toISOString(), "2026-08-12T22:00:00.000Z");
  const bars = inPortOnDay(V, "2026-09-04");
  assert.equal(bars.length, 1);
  assert.deepEqual([bars[0].start, bars[0].end, bars[0].before, bars[0].after], [0, 1440, true, true]);
  const d13 = inPortOnDay(V, "2026-08-13");
  assert.equal(d13.length, 2);
  assert.equal(d13[0].start, 600); // 10:00 Danish
});
