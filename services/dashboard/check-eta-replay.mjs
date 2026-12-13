// Local integration check for the two vessels in spark/tests/eta_replay.py.
import assert from "node:assert/strict";
import { arrivals, isStale, typicalRange, utc } from "./src/forecast.ts";

const response = await fetch("http://127.0.0.1:8000/forecast?port=dkebj", {
  signal: AbortSignal.timeout(15000),
});
assert.equal(response.status, 200);
const rows = await response.json();
assert.equal(rows.length, 2);
const ships = arrivals(rows, true);
assert.deepEqual(ships.map(s => s.mmsi), [219000001, 219000002]);
assert.deepEqual(ships.map(s => s.method), ["distance_speed", "model"]);
assert.deepEqual(ships.map(s => s.typical_error_min), [5, 45]);
assert.deepEqual(ships.map(s => utc(Date.parse(s.eta))), ["12-09 10:22", "12-09 14:46"]);
for (const ship of ships) {
  assert.equal(ship.model_version, "v=replay");
  assert.equal(ship.scored_at, "2026-12-09T10:00:00Z");
  assert.equal(ship.data_until, "2026-12-09T09:55:00Z");
  assert.equal(isStale(ship, Date.parse("2026-12-09T11:00:00Z")), true);
  console.log(ship.mmsi, ship.method, typicalRange(ship.eta, ship.typical_error_min), "UTC");
}
