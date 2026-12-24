import assert from "node:assert/strict";
import { test } from "node:test";
import { ago, clock, dateKey, day, dayClock, duration, hour, plural, shortDuration, weekday } from "./time.ts";

test("times are Danish: UTC+1 in winter, UTC+2 in summer", () => {
  assert.equal(clock("2026-12-15T23:13:06Z"), "00:13");
  assert.equal(dateKey("2026-12-15T23:13:06Z"), "2026-12-16");
  assert.equal(weekday("2026-12-15T23:13:06Z"), 2); // Wednesday
  assert.equal(hour("2026-08-13T13:30:00Z"), 15);
  assert.equal(day("2026-08-13T13:30:00Z"), "13 Aug");
  assert.equal(day("2026-09-12T13:30:00Z"), "12 Sep");
  assert.equal(dayClock("2026-12-16T00:00:00Z"), "Wed 16 Dec 01:00");
});

test("durations round to whole minutes, then split", () => {
  assert.equal(duration(510), "8 h 30 min");
  assert.equal(duration(12), "12 min");
  assert.equal(duration(6779.97), "4 d 17 h");
  assert.equal(duration(1440), "1 d");
  assert.equal(duration(null), "unknown");
  assert.equal(ago("2026-12-16T00:00:00Z", Date.parse("2026-12-16T00:47:00Z")), "47 min ago");
});

test("counts say 1 vessel, not 1 vessels", () => {
  assert.equal(plural(1, "vessel"), "1 vessel");
  assert.equal(plural(0, "visit"), "0 visits");
  assert.equal(plural(12, "vessel"), "12 vessels");
  assert.equal(plural(1500, "visit"), "1,500 visits");
});

test("a gap in hours and minutes, short", () => {
  assert.deepEqual([9, 60, 61, 127, 331].map(shortDuration), ["9 min", "1 h", "1 h 01", "2 h 07", "5 h 31"]);
});
