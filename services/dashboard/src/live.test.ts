import assert from "node:assert/strict";
import { test } from "node:test";
import { currentPositions, MAX_AGE_MIN, shipCollection, type LivePosition } from "./live.ts";

const ship: LivePosition = {
  mmsi: 246058000, name: "SIF R", ship_type: "Dredging", lat: 55.43, lon: 8.36,
  sog: 5.1, cog: 80.0, position_ts: "2026-12-12T07:53:15Z", status: "heading_in",
  scored_at: "2026-12-12T08:00:00Z",
};
const at = Date.parse(ship.position_ts);

test("positions older than the limit are not drawn", () => {
  assert.equal(MAX_AGE_MIN, 30);
  assert.deepEqual(currentPositions([ship], at + 30 * 60_000), [ship]);
  assert.deepEqual(currentPositions([ship], at + 30 * 60_000 + 1), []);
  assert.deepEqual(currentPositions([ship], at + 5 * 60_000, 4), []);
});

test("a position without a valid time or place is not drawn", () => {
  const rows = [
    { ...ship, position_ts: "not a time" },
    { ...ship, lat: Number.NaN },
    { ...ship, lon: Number.POSITIVE_INFINITY },
  ];
  assert.deepEqual(currentPositions(rows, at), []);
});

test("no positions, nothing to draw", () => {
  assert.deepEqual(currentPositions([], at), []);
  assert.deepEqual(shipCollection([]), { type: "FeatureCollection", features: [] });
});

test("one point per ship, longitude first, with its status", () => {
  const harbour = { ...ship, mmsi: 2190045, name: null, ship_type: null, status: "in_port" as const };
  const { features } = shipCollection([ship, harbour]);

  assert.equal(features.length, 2);
  assert.deepEqual(features[0].geometry, { type: "Point", coordinates: [8.36, 55.43] });
  assert.equal(features[0].properties.status, "heading_in");
  assert.deepEqual([features[1].properties.name, features[1].properties.ship_type], ["", ""]);
});
