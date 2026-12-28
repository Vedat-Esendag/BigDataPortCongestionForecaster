import assert from "node:assert/strict";
import { test } from "node:test";
import type { ForecastVessel, LiveVessel } from "../api.ts";
import type { EtaState } from "./late.ts";
import { fitsAgain, freePlace, isHidden, isMoving, mapLabel, NAMES_FROM_ZOOM, pinText, placeTexts } from "./map.ts";
import { shipsOf } from "./ships.ts";

const live = (o: Partial<LiveVessel>): LiveVessel => ({
  port: "dkebj", scored_at: "2026-12-15T17:15:00Z", mmsi: 1, name: "A", ship_type: "Cargo", lat: 55.47, lon: 8.42,
  sog: 0, cog: null, position_ts: "2026-12-15T17:14:00Z", status: "in_port", group: "merchant", merchant: true,
  profiled: true, length: 120, width: 20, flag: "Denmark", imo: null, ...o,
});

test("a ship over half a knot is an arrow in its course, any other a dot", () => {
  assert.equal(isMoving({ sog: 0.6, cog: 0 }), true, "north is a course too");
  assert.equal(isMoving({ sog: 0.5, cog: 90 }), false);
  assert.equal(isMoving({ sog: null, cog: 90 }), false);
  assert.equal(isMoving({ sog: 8, cog: null }), false, "no arrow without a direction");
});

// What stands beside a ship on the map. Zoomed out and neither selected nor hovered, unless said otherwise.
const text = (o: Partial<LiveVessel>, { eta = null as string | null, marked = false, zoom = NAMES_FROM_ZOOM - 2, etas = "current" as EtaState } = {}) => {
  const v = live({ mmsi: 219213000, name: "FIRMUS", ...o });
  const row = { ...v, eta, crew_eta: null, range_min: 13 } as unknown as ForecastVessel;
  return pinText(shipsOf([v], eta ? [row] : [], etas)[0], marked, zoom, etas);
};

test("every ship that is not in port has its name on the map, with our ETA when it is coming in", () => {
  assert.equal(text({ status: "heading_in" }, { eta: "2026-12-15T17:31:40Z" }), "FIRMUS, 18:31");
  assert.equal(text({ status: "heading_in" }), "FIRMUS", "not predicted");
  assert.equal(text({ status: "waiting_off_port" }), "FIRMUS");
  assert.equal(text({ status: "leaving", merchant: false }), "FIRMUS");
  assert.equal(text({ status: "leaving", name: null }), "MMSI 219213000");
});

test("no time on the map while the ETAs are paused", () => {
  assert.equal(text({ status: "heading_in" }, { eta: "2026-12-15T17:31:40Z", etas: "paused" }), "FIRMUS");
  assert.equal(text({ status: "heading_in" }, { eta: "2026-12-15T17:31:40Z", etas: "paused", marked: true }), "FIRMUS");
});

test("a ship in port has its name when it is selected or hovered, a merchant ship also from close by", () => {
  assert.equal(text({}), null);
  assert.equal(text({}, { marked: true }), "FIRMUS");
  assert.equal(text({ merchant: false }, { marked: true }), "FIRMUS");
  assert.equal(text({}, { zoom: NAMES_FROM_ZOOM - 0.1 }), null);
  assert.equal(text({}, { zoom: NAMES_FROM_ZOOM }), "FIRMUS");
  assert.equal(text({ merchant: false }, { zoom: NAMES_FROM_ZOOM + 3 }), null);
});

test("the map fits the ships on the first load, on another run and back on live", () => {
  const ships = [live({})];
  const RUN = "2026-12-15T17:15:00Z";
  assert.equal(fitsAgain(null, null, null), false, "still loading");
  assert.equal(fitsAgain(null, null, ships), true);
  assert.equal(fitsAgain({ run: null, ships: true }, RUN, null), false, "the picked run is loading");
  assert.equal(fitsAgain({ run: null, ships: true }, RUN, ships), true);
  assert.equal(fitsAgain({ run: RUN, ships: true }, null, ships), true);
  assert.equal(fitsAgain({ run: RUN, ships: true }, null, []), true, "back on a silent feed");
  assert.equal(fitsAgain({ run: RUN, ships: null }, RUN, ships), true, "picked before, its ships only came now");
  assert.equal(fitsAgain({ run: RUN, ships: null }, RUN, []), true, "a run without ships: the harbour");
  assert.equal(fitsAgain({ run: RUN, ships: null }, RUN, null), false);
});

test("new positions of the same run leave the map where it is", () => {
  assert.equal(fitsAgain({ run: null, ships: true }, null, [live({}), live({ mmsi: 2 })]), false);
  assert.equal(fitsAgain({ run: null, ships: true }, null, []), false, "the feed fell silent");
  assert.equal(fitsAgain({ run: null, ships: false }, null, []), false);
  assert.equal(fitsAgain({ run: null, ships: false }, null, [live({})]), true, "the first ships after a silent feed");
});

test("a ship is hidden outside the map and behind what floats over it", () => {
  const map = { width: 800, height: 600 };
  const card = { left: 500, top: 12, right: 788, bottom: 260 };
  assert.equal(isHidden({ x: 400, y: 300 }, map, [card]), false);
  assert.equal(isHidden({ x: 600, y: 100 }, map, [card]), true, "behind the card");
  assert.equal(isHidden({ x: 600, y: 100 }, map, []), false);
  for (const p of [{ x: -1, y: 300 }, { x: 801, y: 300 }, { x: 400, y: -1 }, { x: 400, y: 601 }]) assert.equal(isHidden(p, map, []), true);
  assert.equal(isHidden({ x: 795, y: 300 }, map, []), true, "half of its pin is cut off");
});

test("a hidden ship comes to the middle of the map, or to the nearest place below or left of it that is free", () => {
  const map = { width: 800, height: 600 };
  assert.deepEqual(freePlace(map, []), { x: 400, y: 300 });
  // on a phone the card covers the middle, so the ship comes right below it
  const phone = { width: 345, height: 496 };
  const card = { left: 43, top: 12, right: 333, bottom: 250 };
  const below = freePlace(phone, [card]);
  assert.equal(below.x, 172.5);
  assert.ok(below.y > 250 && below.y < 280, `right below the card: ${below.y}`);
  assert.equal(isHidden(below, phone, [card]), false);
  // a card down to the lower edge leaves only the left side
  const beside = freePlace(map, [{ left: 380, top: 12, right: 788, bottom: 600 }]);
  assert.deepEqual([beside.x < 380, beside.y], [true, 300]);
  assert.deepEqual(freePlace(map, [{ left: 0, top: 0, right: 800, bottom: 600 }]), { x: 400, y: 300 }, "nothing is free: the middle");
});

test("the map says how many ships it draws", () => {
  assert.equal(mapLabel(57), "Map of Esbjerg harbour with 57 ships. Every ship is also in the list.");
  assert.equal(mapLabel(1), "Map of Esbjerg harbour with 1 ship. Every ship is also in the list.");
  assert.equal(mapLabel(0), "Map of Esbjerg harbour without ships.");
});

// Where texts of 100 by 22 px land on a map of 800 by 600 px: the top left corner of each.
// `at`: the ships they belong to, `others`: ships without a text, `over`: what floats over the map.
const landed = (at: [number, number][], others: [number, number][] = [], over: Parameters<typeof placeTexts>[3] = []) =>
  placeTexts(
    at.map(([x, y]) => ({ x, y, width: 100, height: 22 })),
    [...at, ...others].map(([x, y]) => ({ x, y })),
    { width: 800, height: 600 },
    over,
  ).map((p, i) => [at[i][0] + p.x, at[i][1] + p.y]);

test("a text stands to the right of its ship", () => {
  assert.deepEqual(landed([[400, 300]]), [[416, 289]]);
});

test("a text does not cover the text of another ship", () => {
  assert.deepEqual(landed([[400, 300], [390, 310]]), [[416, 289], [274, 299]], "the second one stands on the left");
});

test("a text is not cut off at the edge of the map", () => {
  assert.deepEqual(landed([[750, 300]]), [[634, 289]], "on the left");
  assert.deepEqual(landed([[795, 5]]), [[684, 10]], "in the corner: left and down");
  assert.deepEqual(landed([[400, 595]]), [[350, 558]], "at the lower edge: above");
});

test("a text does not go under something that floats over the map", () => {
  const card = { left: 480, top: 12, right: 788, bottom: 400 };
  assert.deepEqual(landed([[400, 300]], [], [card]), [[284, 289]], "on the left");
});

test("a text covers no other ship if it can, and a ship rather than a text", () => {
  assert.deepEqual(landed([[400, 300]], [[450, 300]]), [[284, 289]], "on the left");
  const around: [number, number][] = [[450, 300], [350, 300], [400, 326], [400, 274]];
  assert.deepEqual(landed([[400, 300]], around), [[416, 289]], "one ship in every place: the right again");
  assert.deepEqual(landed([[400, 300], [390, 310]], [[340, 310]])[1], [340, 325], "below: neither the text nor the ship on the left");
  const crowd: [number, number][] = [[324, 310], [324, 310], [324, 310], [420, 331], [420, 331], [420, 331]];
  assert.deepEqual(landed([[400, 300], [390, 310]], crowd)[1], [274, 299], "three ships in every place without a text: on the left");
});

test("in a crowd a text makes way for one that found no place", () => {
  // the ships outside the port on 15 Dec 17:15, in a window of 1280 by 800: x, y and the width of the text
  const ships = [[162.3, 297.8, 104], [72, 356.8, 74], [337.5, 163.4, 106], [118.9, 324.6, 123], [108.4, 335.1, 100]];
  const texts = ships.map(([x, y, width]) => ({ x, y, width, height: 22 }));
  const boxes = placeTexts(texts, texts, { width: 776, height: 536 }, []).map((p, i) => ({ x: texts[i].x + p.x, y: texts[i].y + p.y, width: texts[i].width }));
  const clash = boxes.flatMap((a, i) => boxes.slice(i + 1).filter((b) => a.x < b.x + b.width && b.x < a.x + a.width && Math.abs(a.y - b.y) < 22));
  assert.deepEqual(clash, []);
});

test("the text of a ship under the mouse moves no other text", () => {
  const text = (x: number, y: number) => ({ x, y, width: 100, height: 22 });
  const others = [text(400, 300)];
  // a ship on its right, so its text would like to stand on the left, over the text of the other ship
  const mouse = { ...text(540, 300), extra: true };
  const map = { width: 800, height: 600 };
  const ships = [mouse, ...others, { x: 600, y: 300 }];
  assert.deepEqual(placeTexts([mouse, ...others], ships, map, []).slice(1), placeTexts(others, ships, map, []));
});
