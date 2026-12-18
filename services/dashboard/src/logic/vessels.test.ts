import assert from "node:assert/strict";
import { test } from "node:test";
import type { VesselSummary } from "../api.ts";
import { search, sortVessels, splitByGroup } from "./vessels.ts";

const v = (o: Partial<VesselSummary>): VesselSummary => ({
  mmsi: 1, name: "A", ship_type: "Cargo", group: "merchant", merchant: true, profiled: true,
  length: 100, flag: "Denmark", imo: null, visits: 1, complete_visits: 1, usual_stay_min: 60,
  longest_stay_min: 60, time_in_port_min: 60, first_arrival: null, last_arrival: null, strip: [],
  ...o,
});
const L = [
  v({ mmsi: 219596000, name: "ARK DANIA", imo: "9609964", visits: 56, length: 196 }),
  v({ mmsi: 219019936, name: "WIND TRANSPORTER", group: "offshore_service", merchant: false, visits: 57, length: null }),
  v({ mmsi: 245204000, name: null, visits: 13, length: 149 }),
];

test("search by name, MMSI or IMO", () => {
  assert.equal(search(L, "dania")[0].mmsi, 219596000);
  assert.equal(search(L, "2452")[0].mmsi, 245204000);
  assert.equal(search(L, "9609964").length, 1);
  assert.equal(search(L, " ").length, 3);
});

test("sorting keeps missing values last in both directions", () => {
  assert.deepEqual(sortVessels(L, "length", true).map((x) => x.length), [149, 196, null]);
  assert.deepEqual(sortVessels(L, "length", false).map((x) => x.length), [196, 149, null]);
  assert.deepEqual(sortVessels(L, "name", true).map((x) => x.name), ["ARK DANIA", "WIND TRANSPORTER", null]);
  assert.deepEqual(sortVessels(L, "visits", false).map((x) => x.visits), [57, 56, 13]);
});

test("split by group counts vessels and visits", () => {
  const s = Object.fromEntries(splitByGroup(L).map((g) => [g.group, g]));
  assert.deepEqual([s.merchant.vessels, s.merchant.visits], [2, 69]);
  assert.deepEqual([s.offshore_service.vessels, s.offshore_service.visits], [1, 57]);
});
