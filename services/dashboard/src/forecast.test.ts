import assert from "node:assert/strict";
import { test } from "node:test";
import { arrivals, isStale, typicalRange, type Forecast } from "./forecast.ts";

const ship: Forecast = {
  mmsi: 123456789, name: null, large: true, status: "heading_in",
  eta: "2026-12-31T23:55:00Z", typical_error_min: 10,
  scored_at: "2026-12-31T22:00:00Z", data_until: "2026-12-31T21:59:00Z", model_version: "v=1",
};

test("a successful refresh can still have old or missing AIS data", () => {
  const now = Date.parse(ship.scored_at);
  assert.equal(isStale(ship, now), false);
  assert.equal(isStale(ship, now + 31 * 60_000), true);
  assert.equal(isStale({ ...ship, data_until: null }, now), true);
  assert.equal(isStale({ ...ship, data_until: "2026-12-31T21:29:00Z" }, now), true);
});

test("only inbound ships with ETAs, earliest first, merchant flag must be true", () => {
  const early = { ...ship, mmsi: 2, large: null, eta: "2026-12-31T23:05:00Z" };
  const rows: Forecast[] = [ship, early, { ...ship, status: "leaving" },
    { ...ship, status: "waiting_off_port" }, { ...ship, eta: null }];
  assert.deepEqual(arrivals(rows, false), [early, ship]);
  assert.deepEqual(arrivals(rows, true), [ship]);
  assert.deepEqual(arrivals([{ ...ship, large: false }], true), []);
  assert.deepEqual(arrivals([], false), []);
});

test("UTC range crosses midnight and respects offsets", () => {
  assert.equal(typicalRange(ship.eta!, 10), "12-31 23:45 – 01-01 00:05");
  assert.equal(typicalRange("2026-11-02T15:15:00+01:00", 5), "11-02 14:10 – 14:20");
});

test("zero error differs from a missing estimate", () => {
  assert.equal(typicalRange(ship.eta!, 0), "12-31 23:55 – 23:55");
  assert.equal(typicalRange(ship.eta!, null), "Unavailable");
});
