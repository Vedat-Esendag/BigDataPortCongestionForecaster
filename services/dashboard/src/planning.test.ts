import assert from "node:assert/strict";
import { test } from "node:test";
import { pressure, usable, type Plan, type Snapshot } from "./planning.ts";

const time = "2026-12-12T08:00:00Z";
const live: Plan = { source: "cassandra", state: "live", checked: time, scored: time, ais: time };
const snapshot: Snapshot = {
  in_port: 6, observed: 10, sample: 50, stationary: 4, outside_berth: 1,
  horizons: [
    { hours: 1, expected: 7, no_departures: 8, arrivals: 2 },
    { hours: 3, expected: 9, no_departures: 10, arrivals: 4 },
  ],
};

test("live alerts expire and replay requires an explicit demo source", () => {
  const now = Date.parse(time);
  assert.ok(usable(live, now));
  assert.ok(!usable(live, now + 31 * 60000));
  assert.ok(!usable({ ...live, ais: undefined }, now));
  assert.ok(!usable({ ...live, state: "replay" }, now));
  assert.ok(usable({ ...live, source: "fixture", state: "replay" }, now + 86400000));
});

test("first forecast crossing, current overload and invalid settings", () => {
  assert.deepEqual(pressure(snapshot, 10, 90), { current: false, free: 4, hours: 3 });
  assert.equal(pressure(snapshot, 5, 90)?.free, -1);
  assert.ok(pressure(snapshot, 5, 90)?.current);
  assert.equal(pressure(snapshot, 0, 80), null);
  assert.equal(pressure(snapshot, 10, 101), null);
});
