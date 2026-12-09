import assert from "node:assert/strict";
import { test } from "node:test";
import { duration, expected, percent } from "./format.ts";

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
