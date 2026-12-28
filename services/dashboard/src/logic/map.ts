// What the map on the Now page shows of each ship, and when it moves by itself, as pure functions
// (map.test.ts). HarbourMap.tsx draws it.

import type { LiveVessel } from "../api.ts";
import { clock, plural } from "../time.ts";
import type { EtaState } from "./late.ts";
import { nameOf, type Ship } from "./ships.ts";

// Under this speed, in knots, a course says nothing: a moored ship drifts in every direction
const MOVING_KN = 0.5;

// An arrow in the ship's course, else a dot.
export const isMoving = (v: Pick<LiveVessel, "sog" | "cog">) => v.sog !== null && v.sog > MOVING_KN && v.cog !== null;

// From this zoom on the berths are far enough apart for the names of the merchant ships in port
export const NAMES_FROM_ZOOM = 13;

// The text beside a ship, null for none. `marked`: selected, or under the mouse here or in the list.
export function pinText(s: Ship, marked: boolean, zoom: number, etas: EtaState): string | null {
  const inPort = s.v.status === "in_port";
  if (inPort && !marked && !(s.v.merchant && zoom >= NAMES_FROM_ZOOM)) return null;
  return s.f?.eta && etas === "current" ? `${nameOf(s.v)}, ${clock(s.f.eta)}` : nameOf(s.v);
}

export function mapLabel(ships: number): string {
  return ships
    ? `Map of Esbjerg harbour with ${plural(ships, "ship")}. Every ship is also in the list.`
    : "Map of Esbjerg harbour without ships.";
}

// The run the map was last fitted to (null: live), and whether it had ships then: null while they
// load, because then it still has to fit them.
export interface Fitted {
  run: string | null;
  ships: boolean | null;
}

// Does the map have to fit the ships again? New positions of the same run leave it where the user
// put it. `ships` is null while the run loads.
export function fitsAgain(fitted: Fitted | null, run: string | null, ships: LiveVessel[] | null): boolean {
  if (!ships) return false;
  if (!fitted || fitted.run !== run || fitted.ships === null) return true;
  return !fitted.ships && ships.length > 0;
}

interface Point {
  x: number;
  y: number;
}

interface Size {
  width: number;
  height: number;
}

interface Box {
  left: number;
  top: number;
  right: number;
  bottom: number;
}

const overlap = (a: Box, b: Box) => a.left < b.right && b.left < a.right && a.top < b.bottom && b.top < a.bottom;

// Half of a ship's pin on the map, in pixels: what you can click on, and the dot or arrow in it
const PIN = 14;
const MARK = 9;

const around = (p: Point, r: number): Box => ({ left: p.x - r, top: p.y - r, right: p.x + r, bottom: p.y + r });

// Is a ship at `p` outside the map, or behind something that floats over it? All in pixels from the
// map's top left corner.
export function isHidden(p: Point, map: Size, over: Box[]): boolean {
  const outside = p.x < PIN || p.y < PIN || p.x > map.width - PIN || p.y > map.height - PIN;
  return outside || over.some((b) => overlap(around(p, PIN), b));
}

// Where a ship that was hidden comes to: the middle of the map or, when something floats there, the
// nearest free place below it or to its left. The card of the ship is at the top right.
export function freePlace(map: Size, over: Box[]): Point {
  const middle = { x: map.width / 2, y: map.height / 2 };
  for (let d = 0; d < Math.max(middle.x, middle.y); d += 5) {
    const place = [{ x: middle.x, y: middle.y + d }, { x: middle.x - d, y: middle.y }].find((p) => !isHidden(p, map, over));
    if (place) return place;
  }
  return middle;
}

// The places around a ship for its text, the best one first: 1 is right or below, -1 left or above
const PLACES = [[1, 0], [-1, 0], [0, 1], [0, -1], [1, 1], [1, -1], [-1, 1], [-1, -1]];

// Where the text of each ship stands: its top left corner, seen from the ship, in pixels. If there is
// a place for that, it covers no other text, is not cut off and does not go under what floats over
// the map; there it covers as few ships as it can. An `extra` text is only there while its ship is
// selected or under the mouse: it moves no other.
export function placeTexts(texts: (Point & Size & { extra?: boolean })[], ships: Point[], map: Size, over: Box[]): Point[] {
  const chosen: { x: number; y: number; box: Box }[] = [];
  const choose = (t: (typeof texts)[number], i: number) => {
    const others = chosen.filter((_, j) => j !== i && (t.extra || !texts[j].extra)).map((c) => c.box);
    const places = PLACES.map(([dx, dy]) => {
      // 16 px beside the ship, 15 px under it, closer at a corner
      const x = dx > 0 ? (dy ? 11 : 16) : dx < 0 ? -t.width - (dy ? 11 : 16) : -t.width / 2;
      const y = dy > 0 ? (dx ? 5 : 15) : dy < 0 ? -t.height - (dx ? 5 : 15) : -t.height / 2;
      const box = { left: t.x + x, top: t.y + y, right: t.x + x + t.width, bottom: t.y + y + t.height };
      const cutOff = box.left < 0 || box.top < 0 || box.right > map.width || box.bottom > map.height;
      const unreadable = [...others, ...over].filter((b) => overlap(b, box)).length + (cutOff ? 1 : 0);
      return { x, y, box, harm: 100 * unreadable + ships.filter((s) => overlap(around(s, MARK), box)).length };
    });
    chosen[i] = places.reduce((a, b) => (b.harm < a.harm ? b : a));
  };
  texts.forEach(choose);
  // Once more: a text may now make way for one that found no place
  texts.forEach(choose);
  return chosen.map(({ x, y }) => ({ x, y }));
}
