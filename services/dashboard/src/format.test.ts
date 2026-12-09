import assert from "node:assert/strict";
import { test } from "node:test";
import { blocks, duration, expected, largest, percent, spans } from "./format.ts";

test("hours and minutes", () => {
  assert.equal(duration(510), "8 h 30 min");
  assert.equal(duration(6780), "113 h 0 min");
});

test("a total just under a whole hour rounds up to it, never to 60 min", () => {
  assert.equal(duration(6779.97), "113 h 0 min");
  assert.equal(duration(59.6), "1 h 0 min");
});

test("under an hour shows only minutes", () => {
  assert.equal(duration(12), "12 min");
  assert.equal(duration(0.4), "0 min");
});

test("no departure means no duration", () => {
  assert.equal(duration(null), "unknown");
});

test("percent rounds a chance to whole percent", () => {
  assert.equal(percent(0.873), "87 %");
  assert.equal(percent(0), "0 %");
  assert.equal(percent(null), "–");
});

test("expected shows one decimal below 10", () => {
  assert.equal(expected(4.62), "4.6");
  assert.equal(expected(14.9), "15");
  assert.equal(expected(null), "–");
});

test("flagged hours become stretches that end an hour after the last one", () => {
  const h = (hour: number, over: boolean | null) => ({
    hour: `2026-12-09T${String(hour).padStart(2, "0")}:00:00.000Z`,
    over,
  });
  const hours = [h(10, false), h(11, true), h(12, true), h(13, null), h(14, true)];
  assert.deepEqual(
    spans(hours, (x) => x.over),
    [
      { start: "2026-12-09T11:00:00.000Z", end: "2026-12-09T13:00:00.000Z" },
      { start: "2026-12-09T14:00:00.000Z", end: "2026-12-09T15:00:00.000Z" },
    ],
  );
  assert.deepEqual(spans([h(10, false)], (x) => x.over), []);
});

test("blocks of hours and the largest known value", () => {
  assert.deepEqual(blocks([1, 2, 3, 4, 5], 2), [[1, 2], [3, 4], [5]]);
  assert.equal(largest([1.2, null, 3.4]), 3.4);
  assert.equal(largest([null]), null);
});
