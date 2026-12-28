// Browser check of the dashboard: every page at 1440, 768 and 375 px, the Now page at those widths in
// its four states (ships coming in, nobody coming in, a replay, a silent feed) and with each thing
// that can be missing, and a keyboard walk, with screenshots. Uses an installed Chrome
// (playwright-core).
//
// Run against the dev server with the API in fixture mode (docs/dashboard.md):
//   BASE=http://localhost:5173 SCREENS=/tmp/screens npm run test:browser
// The fixture data was recorded 14 to 16 Dec 2026, so `?now=` sets the page's clock (dev only).
import assert from "node:assert/strict";
import { mkdirSync } from "node:fs";
import { after, before, describe, test } from "node:test";
import { chromium } from "playwright-core";
import { fineText, gauge, gaugeText } from "./src/logic/late.ts";
import { GAUGE } from "./src/settings.ts";

const BASE = process.env.BASE ?? "http://localhost:5173";
const OUT = process.env.SCREENS ?? "screens";
const FRESH = "2026-12-16T00:20:00Z"; // 5 minutes after the newest fixture run
const STALE = "2026-12-16T01:20:00Z"; // an hour after it
const WIDTHS = [1440, 768, 375];
const PAGES = ["now", "history", "vessels", "data"];

let browser;
before(async () => {
  mkdirSync(OUT, { recursive: true });
  browser = await chromium.launch({ channel: "chrome" });
});
after(async () => browser?.close());

async function open(path, { width = 1440, height = width < 768 ? 800 : 1000, now = FRESH, routes } = {}) {
  const page = await browser.newPage({ viewport: { width, height } });
  page.setDefaultTimeout(8_000);
  const errors = [];
  page.on("pageerror", (e) => errors.push(e.message));
  const pending = new Set();
  loading.set(page, pending);
  // Chrome never reports the map's worker file as finished, so waiting for it would never end
  page.on("request", (r) => r.url().includes("maplibre-gl-worker") || pending.add(r));
  page.on("requestfinished", (r) => pending.delete(r));
  page.on("requestfailed", (r) => pending.delete(r));
  if (routes) await routes(page);
  await page.goto(`${BASE}/?now=${now}#/${path}`);
  await loaded(page);
  return { page, errors };
}

// Wait until no part of the page says that it is loading, so that a check never reads half a page
async function loaded(page) {
  await page.locator("main").filter({ hasText: /\S/ }).waitFor();
  await page.getByText(/Loading/).first().waitFor({ state: "detached" });
}

// The requests each page is still waiting for
const loading = new WeakMap();

// Wait until nothing has loaded for half a second (at most 15 s), then a moment for the map to draw
async function settle(page) {
  const until = Date.now() + 15_000;
  for (let quiet = 0; quiet < 5 && Date.now() < until; ) {
    await page.waitForTimeout(100);
    quiet = loading.get(page).size ? 0 : quiet + 1;
  }
  await page.waitForTimeout(700);
}

// ---- the saved runs, served as another moment

const api = async (path) => (await fetch(`${BASE}/api${path}`)).json();
const answer = (json) => (route) => route.fulfill({ json });
const runList = (runs) => (route) => route.fulfill({ json: runs.slice(0, Number(new URL(route.request().url()).searchParams.get("limit"))) });

// The run at `run` as the newest one: no later run is in the list
const newestRun = (run) => async (page) => {
  const runs = (await api("/forecast/runs?limit=2000")).filter((r) => r.scored_at <= run);
  assert.equal(runs[0].scored_at, run);
  await page.route(/\/api\/(live|forecast)$/, (r) => r.continue({ url: `${r.request().url()}?run=${run}` }));
  await page.route(/\/api\/forecast\/runs\?/, runList(runs));
};

// The live page while time goes on: `moment.run` is the newest run, `moment.down` the paths that fail
const down = (r) => r.fulfill({ status: 503, json: { detail: "down", store: "cassandra" } });
const movingRun = (moment) => async (page) => {
  const stored = await api("/forecast/runs?limit=2000");
  for (const path of ["/live", "/forecast"]) {
    await page.route(new RegExp(`/api${path}$`), (r) => (moment.down?.includes(path) ? down(r) : r.continue({ url: `${r.request().url()}?run=${moment.run}` })));
  }
  await page.route(/\/api\/forecast\/runs\?/, (r) => runList(stored.filter((s) => s.scored_at <= moment.run))(r));
};

// The exam days: the feed has been silent since the last saved run, and the ETA job finds no
// position any more, so its newest run has no `data_until`
const EXAM = "2027-01-13T09:05:00Z";
const silentFeed = async (page) => {
  const stored = await api("/forecast/runs?limit=2000");
  const newest = { ...stored[0], scored_at: "2027-01-13T09:00:00Z", data_until: null, ships: 0, heading_in: 0, waiting_off_port: 0, leaving: 0 };
  await page.route(/\/api\/(live|forecast)$/, answer([]));
  await page.route(/\/api\/forecast\/runs\?/, runList([newest, ...stored]));
};

// The run to show at the exam: 15 Dec 18:15 Danish time, 57 ships, 3 of them coming in
const REPLAY = "2026-12-15T17:15:00Z";

const runButton = (page, name) => page.getByRole("button", { name, exact: true });

// ---- the ship panel, as one line of text for each part

const oneLine = (text) => text.replace(/\s+/g, " ").trim();
const panel = (page) => page.getByRole("region", { name: "Ships", exact: true });
const rows = (page) => panel(page).locator(".ship-row");
const row = (page, name) => rows(page).filter({ hasText: name });
const rowText = async (page, name) => oneLine(await row(page, name).innerText());
const filterButton = (page, label) => page.getByRole("group", { name: "Filter ships" }).getByRole("button", { name: label });
const filterCounts = async (page) =>
  (await page.getByRole("group", { name: "Filter ships" }).getByRole("button").allInnerTexts()).map(oneLine).join(", ");
const gaugeBox = (page) => page.getByRole("region", { name: "Late ships" });
const gaugeWords = async (page) => oneLine(await gaugeBox(page).innerText());
// What the gauge says about these merchant ships, by the limits in settings.ts
const expectedGauge = (...verdicts) => {
  const { title, action, note } = gaugeText("current", gauge(verdicts.map((verdict) => ({ merchant: true, verdict }))), "");
  return oneLine(`${title} ${action} ${note}`);
};

// ---- the map: its label says how many ships it draws

const map = (page) => page.getByRole("region", { name: "Harbour map" });
const pins = (page) => map(page).locator(".pin");
const pin = (page, name) => pins(page).filter({ hasText: name });
const pinTexts = async (page) => (await pins(page).allInnerTexts()).map(oneLine).filter(Boolean).sort();
const mapSays = async (page) => {
  const label = await map(page).locator("canvas").getAttribute("aria-label");
  return label.includes("without ships") ? 0 : Number(label.match(/with (\d+) ships?\./)[1]);
};
// No text on the map covers another one or is cut off at the edge
const textsReadable = async (page, what) => {
  const box = await map(page).boundingBox();
  const texts = await map(page).locator(".pin-text").evaluateAll((els) => els.map((el) => {
    const { x, y, width, height } = el.getBoundingClientRect();
    return { text: el.textContent, x, y, width, height };
  }));
  const faults = texts.flatMap((a, i) => [
    ...(lies(a, box) ? [] : [`${a.text} is cut off`]),
    ...texts.slice(i + 1).filter((b) => a.x < b.x + b.width && b.x < a.x + a.width && a.y < b.y + b.height && b.y < a.y + a.height).map((b) => `${a.text} and ${b.text} overlap`),
  ]);
  assert.deepEqual(faults, [], what);
};
const weatherNote = (page) => page.getByRole("complementary", { name: "Weather" });
const card = (page) => page.getByRole("region", { name: "Selected ship" });
const cardText = async (page) => oneLine(await card(page).innerText());
// Under the map: the bars of the types, as "name count", and the hour of the amber bar
const types = (page) => page.getByRole("group", { name: "Ships by type" });
const typeTexts = async (page) => (await types(page).getByRole("button").allInnerTexts()).map(oneLine);
const amberHour = (page) => page.locator('.chart g:has(rect[fill="#E39B00"]) rect[aria-label]').getAttribute("aria-label");
const focused = (locator) => locator.evaluate((el) => el === document.activeElement);
const apart = (a, b) => a.x + a.width <= b.x || b.x + b.width <= a.x || a.y + a.height <= b.y || b.y + b.height <= a.y;
const middle = (b) => ({ x: b.x + b.width / 2, y: b.y + b.height / 2 });
const lies = (inner, outer) => inner.x >= outer.x - 1 && inner.y >= outer.y - 1 && inner.x + inner.width <= outer.x + outer.width + 1 && inner.y + inner.height <= outer.y + outer.height + 1;

// Ships of another run in the answers: `change` gets the rows of /live and /forecast
const changed = (run, change) => async (page) => {
  const [ships, etas] = [await api(`/live?run=${run}`), await api(`/forecast?run=${run}`)];
  change(ships, etas);
  await newestRun(run)(page);
  await page.route(/\/api\/live$/, answer(ships));
  await page.route(/\/api\/forecast$/, answer(etas));
};

for (const width of WIDTHS) {
  test(`every page at ${width} px, with no page errors and no horizontal scroll`, async () => {
    await Promise.all(PAGES.map(async (path) => {
      const { page, errors } = await open(path, { width });
      await settle(page);
      await page.screenshot({ path: `${OUT}/${path}-${width}.png`, fullPage: true });
      const overflow = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);
      assert.ok(overflow <= 1, `${path} at ${width}: ${overflow} px wider than the window`);
      assert.deepEqual(errors, [], `${path} at ${width}`);
      await page.close();
    }));
  });
}

// ---- the four states of the Now page: what must be on it, at every width

// Texts that stick out sideways of what holds them, or are cut off by it. Not on the map and not in
// the line of run buttons, which move sideways by themselves.
const cutOff = (page) => page.locator("main").evaluate((main) => {
  const faults = [];
  const texts = document.createTreeWalker(main, NodeFilter.SHOW_TEXT);
  while (texts.nextNode()) {
    const node = texts.currentNode;
    const holder = node.parentElement;
    if (!node.textContent.trim() || holder.closest("svg, .map, .run-line, .visually-hidden")) continue;
    const range = document.createRange();
    range.selectNodeContents(node);
    const text = range.getBoundingClientRect();
    for (let el = holder; text.width && el !== main.parentElement; el = el.parentElement) {
      const box = el.getBoundingClientRect();
      const holds = el === holder || getComputedStyle(el).overflowX !== "visible";
      if (holds && (text.left < box.left - 1 || text.right > box.right + 1)) faults.push(`${node.textContent.trim().slice(0, 40)} in ${el.tagName}.${el.className}`);
    }
  }
  return faults;
});

const RUN_BUTTON = /^\d+ \d\d:\d\d \d+ Dec$/;
const runTexts = async (page) => (await page.getByRole("group", { name: /^ETA runs/ }).getByRole("button").allInnerTexts()).map(oneLine);

// The 57 ships of 15 Dec 18:15, live or replayed
const the1815Run = async (page) => {
  for (const last of ["5 h 31 late", "No wait expected."]) await row(page, "FIRMUS").getByText(last).waitFor();
  assert.equal(await page.locator(".lede").innerText(), "57 ships near the port at the 18:15 run. Positions come with each run, every 15 minutes.");
  assert.equal(await filterCounts(page), "57 All, 3 Coming in, 1 Late, 1 Waiting, 0 Leaving, 53 In port");
  assert.equal(await gaugeWords(page), `0 merchant ships late ${gaugeText("current", gauge([]), "").action} + 1 smaller ship late. ${fineText(GAUGE)}`);
  const wait = "No wait expected. 53 ships in port, the most seen before is at least 69.";
  assert.deepEqual((await rows(page).allInnerTexts()).slice(0, 4).map(oneLine), [
    `FIRMUS Fast craft, 4.3 nm out Provided ETA 13:00 from the ship Predicted ETA 18:31 ±13 min 5 h 31 late ${wait}`,
    `MASTER Fast craft, 4.8 nm out Provided ETA 18:30 out of date, 14 Dec Predicted ETA 18:17 ±13 min ${wait}`,
    `WINDSUPPLIER Passenger, 3.2 nm out Provided ETA None not sent Predicted ETA 18:20 ±13 min ${wait}`,
    "BALDER R Dredging",
  ]);
  await panel(page).getByText("The ship's own ETA is often its berth time. Ours is when it enters the harbour, typically 40 to 55 min earlier.").waitFor();
  await page.getByRole("heading", { name: "Tuesday arrivals by hour" }).waitFor();
};

const nobodyComingIn = async (page) => {
  await gaugeBox(page).getByText("0 merchant ships late").waitFor();
  assert.equal(await filterCounts(page), "52 All, 0 Coming in, 0 Late, 0 Waiting, 0 Leaving, 52 In port");
  assert.equal(await gaugeWords(page), expectedGauge());
  await panel(page).getByText("No ships were coming in at this run.").waitFor();
  assert.equal(await page.getByRole("alert").count(), 0);
  const runs = await runTexts(page);
  assert.deepEqual([runs.length, runs.slice(0, 15).every((t) => RUN_BUTTON.test(t)), runs[14], runs[15]], [16, true, "1 00:00 16 Dec", "0 Latest"]);
};

const STATES = {
  "ships coming in": {
    ships: 57,
    now: "2026-12-15T17:20:00Z",
    routes: newestRun(REPLAY),
    see: async (page) => {
      await the1815Run(page);
      assert.equal(await page.getByRole("alert").count(), 0);
      const runs = await runTexts(page);
      assert.deepEqual([runs.length, runs[14], runs[15]], [16, "1 18:00 15 Dec", "3 Latest"]);
    },
  },
  "nobody coming in": { ships: 52, now: FRESH, see: nobodyComingIn },
  replay: {
    ships: 57,
    now: FRESH,
    see: async (page) => {
      await nobodyComingIn(page);
      await runButton(page, "Tue 15 Dec 18:15, 3 coming in with an ETA").click();
      await page.getByText("Replay of Tue 15 Dec 18:15, not live.").waitFor();
      assert.match(page.url(), /#\/now\?run=2026-12-15T17:15:00Z$/);
      await the1815Run(page);
    },
    then: async (page) => {
      await page.getByRole("button", { name: "Back to live" }).click();
      await page.getByText("at the 01:15 run").waitFor();
      assert.match(page.url(), /#\/now$/);
      await nobodyComingIn(page);
    },
  },
  "silent feed": {
    ships: 0,
    now: EXAM,
    routes: silentFeed,
    see: async (page) => {
      const message = "No new positions since Wed 16 Dec 01:14 (28 d 8 h ago). The live feed is silent, so the list and the map are empty. Pick an earlier run above to see one with ships.";
      assert.deepEqual((await page.getByRole("alert").allInnerTexts()).map(oneLine), [message]);
      assert.equal(await page.locator(".lede").innerText(), "Positions come with each run, every 15 minutes.");
      assert.equal(await filterCounts(page), "– All, – Coming in, – Late, – Waiting, – Leaving, – In port");
      assert.equal(await gaugeWords(page), "Late ships unknown No positions: the live feed is silent.");
      assert.equal((await runTexts(page)).at(-1), "– Latest");
      assert.doesNotMatch(await page.locator("main").innerText(), /\b0 (merchant ships )?late|last known/i);
    },
    then: async (page) => {
      await page.goto(`${BASE}/?now=${EXAM}#/now?run=${REPLAY}`);
      await the1815Run(page);
      assert.equal(await page.getByRole("alert").count(), 0, "the link of a run opens it on a silent day too");
    },
  },
};

for (const width of WIDTHS) {
  describe(`Now in four states at ${width} px`, { concurrency: 4 }, () => {
    for (const [state, { ships, now, routes, see, then }] of Object.entries(STATES)) {
      test(`Now in four states at ${width} px: ${state}`, async () => {
        const { page, errors } = await open("now", { width, now, routes });
        await see(page);
        assert.deepEqual([await rows(page).count(), await pins(page).count(), await mapSays(page)], [ships, ships, ships], "the list and the map have the same ships");
        const [list, drawn] = [await panel(page).boundingBox(), await map(page).boundingBox()];
        if (width > 1100) assert.ok(list.x + list.width <= drawn.x && Math.abs(list.y - drawn.y) <= 2, "the panel is beside the map");
        else assert.ok(list.y + list.height <= drawn.y && Math.abs(list.width - drawn.width) <= 4, "the panel is above the map, as wide as it");
        assert.ok((await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth)) <= 1, "the page does not scroll sideways");
        assert.deepEqual(await cutOff(page), [], "no text is cut off");
        await settle(page);
        await page.screenshot({ path: `${OUT}/now-${state.replaceAll(" ", "-")}-${width}.png`, fullPage: true });
        await then?.(page);
        assert.deepEqual(errors, []);
        await page.close();
      });
    }
  });
}

// Every check has its own page, so four can run at a time
describe("Now", { concurrency: 4 }, () => {
  test("Now: the filters and the search change the list, never the gauge", async () => {
    const { page } = await open("now", { now: "2026-12-15T17:20:00Z", routes: newestRun(REPLAY) });
    const words = await gaugeWords(page);
    const left = async (label) => {
      await filterButton(page, label).click();
      assert.equal(await filterButton(page, label).getAttribute("aria-pressed"), "true");
      assert.equal(await gaugeWords(page), words, label);
      return rows(page).count();
    };
    assert.equal(await left("1 Late"), 1);
    assert.equal(await left("3 Coming in"), 3);
    assert.match(await rowText(page, "FIRMUS"), /53 ships in port/, "the wait counts every ship in port, whatever the filter");
    assert.equal(await left("1 Waiting"), 1);
    assert.equal(await left("0 Leaving"), 0);
    await panel(page).getByText("No ships were leaving at this run.").waitFor();
    assert.equal(await left("53 In port"), 53);
    assert.equal(await left("57 All"), 57);
    await page.getByLabel("Find a ship").fill("firm");
    assert.equal(await filterCounts(page), "1 All, 1 Coming in, 1 Late, 0 Waiting, 0 Leaving, 0 In port");
    assert.equal(await gaugeWords(page), words);
    await page.getByLabel("Find a ship").fill("");
    await page.getByRole("button", { name: "Merchant only" }).click();
    assert.equal(await filterCounts(page), "3 All, 0 Coming in, 0 Late, 0 Waiting, 0 Leaving, 3 In port");
    assert.equal(await gaugeWords(page), words);
    await panel(page).getByText("No incoming ship matches the filters.").waitFor();
    await filterButton(page, "0 Late").click();
    await panel(page).getByText("No incoming ship matches the filters.").waitFor();
    await page.close();
  });

  test("Now: a late merchant ship, one whose own ETA is out of date, and one without an ETA", async () => {
    const at = async (run, now) => (await open("now", { now, routes: newestRun(run) })).page;
    const [late, old, pilot] = await Promise.all([
      at("2026-12-15T13:15:00Z", "2026-12-15T13:20:00Z"),
      at("2026-12-15T12:45:00Z", "2026-12-15T12:50:00Z"),
      at("2026-12-15T16:45:00Z", "2026-12-15T16:50:00Z"),
    ]);
    await row(late, "ROTRA VENTE").getByText("1 h 18 late").waitFor();
    await row(late, "ROTRA VENTE").getByText("No wait expected. 3 merchant ships in port, the most seen before is at least 14.").waitFor();
    assert.equal(await gaugeWords(late), expectedGauge("late"));

    await row(old, "ROTRA VENTE").getByText("out of date, 9 Dec").waitFor();
    assert.equal(await gaugeWords(old), expectedGauge("out_of_date"));
    assert.match(await gaugeWords(old), /1 incoming merchant ship can't be judged: its ETA is out of date\./);

    await row(pilot, "EMBLA R").getByText("2 h 07 early").waitFor();
    assert.match(await rowText(pilot, "DANPILOT LIMA"), /^DANPILOT LIMA Pilot Not predicted Pilot boats, tugs, port tenders and rescue vessels get no ETA\. No wait expected\./);
    await Promise.all([late, old, pilot].map((p) => p.close()));
  });

  test("Now: the gauge in yellow, in red, and grey when unjudged ships could change it", async () => {
    // Six merchant ships in port become ships coming in; `crew` gives the ETA each of them sent
    const incoming = (n, crew) => changed(REPLAY, (ships, etas) => {
      for (const v of ships.filter((s) => s.status === "in_port").slice(0, n)) {
        Object.assign(v, { status: "heading_in", merchant: true });
        etas.push({ ...etas[0], mmsi: v.mmsi, name: v.name, merchant: true, status: "heading_in", eta: "2026-12-15T17:40:00Z", crew_eta: crew, range_min: 13 });
      }
    });
    const LATE_CREW = "2026-12-15T15:00:00Z";
    const look = async (routes) => {
      const { page } = await open("now", { now: "2026-12-15T17:20:00Z", routes });
      const stroke = await gaugeBox(page).locator("path.arc").evaluateAll((arcs) => arcs.map((a) => getComputedStyle(a).stroke));
      const found = { words: await gaugeWords(page), colours: new Set(stroke).size, needle: await gaugeBox(page).locator(".needle").count(), late: (await filterButton(page, /Late$/).innerText()).split(/\s/)[0] };
      await gaugeBox(page).screenshot({ path: `${OUT}/gauge-${found.words.split(" ").slice(0, 2).join("-")}.png` });
      await page.close();
      return found;
    };
    const [yellow, red, grey] = await Promise.all([
      look(incoming(GAUGE.yellow, LATE_CREW)),
      look(incoming(GAUGE.red, LATE_CREW)),
      look(incoming(GAUGE.red, null)),
    ]);
    assert.match(yellow.words, new RegExp(`^${GAUGE.yellow} merchant ships? late Get extra people ready`));
    assert.match(red.words, new RegExp(`^${GAUGE.red} merchant ships late Call in more people`));
    assert.deepEqual([yellow.colours, yellow.needle, red.colours, red.needle], [3, 1, 3, 1]);
    assert.match(grey.words, new RegExp(`^Late ships unknown ${GAUGE.red} incoming merchant ships can't be judged: ${GAUGE.red} sent no ETA\\.`));
    assert.deepEqual([grey.colours, grey.needle], [1, 0], "grey, and no needle");
    assert.equal(grey.late, "1", "FIRMUS is known to be late");
  });

  test("Now: when the port is as full as it ever was, a ship may have to wait", async () => {
    const { page } = await open("now", {
      now: "2026-12-15T17:20:00Z",
      routes: changed(REPLAY, (ships) => {
        const parked = ships.find((v) => v.status === "in_port");
        for (let i = 0; i < 16; i += 1) ships.push({ ...parked, mmsi: 900 + i, name: `EXTRA ${i}` });
      }),
    });
    await row(page, "FIRMUS").getByText("May have to wait. 69 ships in port, the most seen before is at least 69.").waitFor();
    await page.close();
  });

  test("Now: paused ETAs are never called late or early, whatever paused them", async () => {
    const states = {
      "the ETA job stopped": { now: "2026-12-15T18:20:00Z", routes: newestRun(REPLAY), ship: "FIRMUS" },
      "old positions": { now: "2026-12-15T13:42:00Z", routes: newestRun("2026-12-15T13:15:00Z"), ship: "ROTRA VENTE" },
      "the newest run is unknown": {
        now: "2026-12-15T17:20:00Z",
        routes: async (p) => {
          await newestRun(REPLAY)(p);
          await p.route(/\/api\/forecast\/runs\?limit=1$/, down);
        },
        ship: "FIRMUS",
      },
    };
    await Promise.all(Object.entries(states).map(async ([name, { now, routes, ship }]) => {
      const { page } = await open("now", { now, routes });
      await page.getByRole("alert").waitFor();
      await row(page, ship).getByText("paused").waitFor();
      const text = oneLine(await panel(page).innerText());
      assert.doesNotMatch(text, /\d (late|later|early)|on time|\blate ships? late/, name);
      assert.match(await rowText(page, ship), /Predicted ETA \d\d:\d\d ±13 min paused Wait unknown$/, name);
      assert.equal(await gaugeWords(page), "Late ships unknown The ETAs are paused.", name);
      assert.match(await filterCounts(page), /, – Late,/, name);
      await filterButton(page, "– Late").click();
      await panel(page).locator(".ship-list").getByText("Late ships unknown").waitFor();
      if (ship === "FIRMUS") await page.screenshot({ path: `${OUT}/now-paused-1440.png` });
      await page.close();
    }));
  });

  test("Now: the ETAs failed to load: the ships stay, and Try again brings the ETAs", async () => {
    let down = true;
    const { page } = await open("now", {
      now: "2026-12-15T17:20:00Z",
      routes: async (p) => {
        await newestRun(REPLAY)(p);
        await p.route(/\/api\/forecast$/, (r) => (down ? r.fulfill({ status: 503, json: { detail: "down", store: "cassandra" } }) : r.fallback()));
      },
    });
    const failed = panel(page).getByRole("alert").filter({ hasText: "The ETAs could not be loaded" });
    await failed.waitFor();
    assert.equal(await filterCounts(page), "57 All, 3 Coming in, – Late, 1 Waiting, 0 Leaving, 53 In port");
    assert.match(await rowText(page, "FIRMUS"), /^FIRMUS Fast craft Provided ETA – Predicted ETA – No wait expected\./);
    assert.equal(await gaugeWords(page), "Late ships unknown The ETAs could not be loaded.");
    down = false;
    await failed.getByRole("button", { name: "Try again" }).click();
    await row(page, "FIRMUS").getByText("5 h 31 late").waitFor();
    assert.equal(await failed.count(), 0);
    await page.close();
  });

  test("Now: the newest ships can't be loaded: the page says which run it shows, and does not blame the feed", async () => {
    await Promise.all([["/live"], ["/live", "/forecast"]].map(async (paths) => {
      const moment = { run: "2026-12-15T17:00:00Z" };
      const { page } = await open("now", {
        now: "2026-12-15T17:20:00Z",
        routes: async (p) => {
          await p.clock.install();
          await movingRun(moment)(p);
        },
      });
      await row(page, "FIRMUS").getByText("5 h 11 late").waitFor();
      Object.assign(moment, { run: REPLAY, down: paths });
      await page.clock.fastForward(61_000);
      const message = page.getByRole("alert").filter({ hasText: "The newest ships could not be loaded." });
      await message.waitFor();
      assert.equal(oneLine(await message.innerText()), "The newest ships could not be loaded. The list and the map show the 18:00 run. The API answered /live, but its database is unavailable. Try again");
      assert.equal(await page.getByRole("alert").count(), 1, `one message for ${paths}`);
      // /forecast already has the ETAs of the newer run, or it kept the ones of this run
      const kept = paths.includes("/forecast");
      await row(page, "FIRMUS").getByText(kept ? "paused" : "–", { exact: true }).first().waitFor();
      assert.match(await rowText(page, "FIRMUS"), kept ? /Predicted ETA 18:11 ±13 min paused Wait unknown$/ : /Provided ETA – Predicted ETA – Wait unknown$/);
      assert.equal(await gaugeWords(page), `Late ships unknown ${kept ? "The ETAs are paused." : "The ETAs could not be loaded."}`);
      assert.match(await filterCounts(page), /, – Late,/);
      moment.down = [];
      await message.getByRole("button", { name: "Try again" }).click();
      await row(page, "FIRMUS").getByText("5 h 31 late").waitFor();
      assert.equal(await page.getByRole("alert").count(), 0);
      await page.close();
    }));
  });

  test("Now: while the data is old nobody knows the wait, also when the ETAs can't be loaded", async () => {
    const { page } = await open("now", {
      now: "2026-12-15T18:20:00Z",
      routes: async (p) => {
        await newestRun(REPLAY)(p);
        await p.route(/\/api\/forecast$/, down);
      },
    });
    await page.getByRole("alert").filter({ hasText: "The last ETA run was at Tue 15 Dec 18:15" }).waitFor();
    assert.match(await rowText(page, "FIRMUS"), /Provided ETA – Predicted ETA – Wait unknown$/);
    await page.close();
  });

  test("Now: after the computer slept, the page loads the runs it missed", async () => {
    // a night: the last ships at 01:15, then a silent feed
    const moment = { run: REPLAY };
    const stored = await api("/forecast/runs?limit=2000");
    const asked = [];
    const { page } = await open("now", {
      now: "",
      routes: async (p) => {
        await p.clock.install({ time: "2026-12-15T17:20:00Z" });
        await movingRun(moment)(p);
        p.on("request", (r) => asked.push(new URL(r.url()).search));
      },
    });
    await runButton(page, "Latest, 3 coming in with an ETA").waitFor();
    await page.route(/\/api\/(live|forecast)$/, answer([]));
    await page.route(/\/api\/forecast\/runs\?/, runList([{ ...stored[0], scored_at: "2026-12-16T03:00:00Z", data_until: null, ships: 0, heading_in: 0, waiting_off_port: 0, leaving: 0 }, ...stored]));
    await page.clock.fastForward("09:45:00");
    await runButton(page, "Tue 15 Dec 23:45, 1 coming in with an ETA").waitFor();
    const message = page.getByRole("alert");
    await message.waitFor();
    assert.match(await message.innerText(), /^No new positions since Wed 16 Dec 01:14 \(2 h 50 min ago\)\./);
    assert.equal(asked.filter((q) => q === "?limit=2000").length, 2, "once at the start and once after the hole");
    await page.close();
  });

  test("Now: Back to live after a while: nothing old as if it were new, and the map fits the new ships", async () => {
    const moment = { run: "2026-12-15T17:00:00Z" };
    const { page } = await open("now", {
      now: "",
      routes: async (p) => {
        await p.clock.install({ time: "2026-12-15T17:05:00Z" });
        await movingRun(moment)(p);
      },
    });
    await row(page, "FIRMUS").waitFor();
    await runButton(page, "Tue 15 Dec 17:45, 1 coming in with an ETA").click();
    await page.getByText("Replay of Tue 15 Dec 17:45, not live.").waitFor();
    // an hour later there are other ships, one of them far out, and /live is slow
    moment.run = "2026-12-15T18:00:00Z";
    const ships = await api("/live?run=2026-12-15T18:00:00Z");
    ships.push({ ...ships[0], mmsi: 999, name: "FAR OUT", status: "heading_in", lat: 55.3, lon: 7.7 });
    let release;
    const slow = new Promise((done) => (release = done));
    await page.route(/\/api\/live$/, async (r) => {
      await slow;
      await r.fulfill({ json: ships });
    });
    await page.clock.fastForward("01:00:00");
    await runButton(page, "Latest, 0 coming in with an ETA").waitFor();
    await page.getByRole("button", { name: "Back to live" }).click();
    await page.getByText("not live").waitFor({ state: "detached" });
    await panel(page).getByText("Loading the ships").waitFor();
    assert.deepEqual([await rows(page).count(), await pins(page).count(), await page.getByRole("alert").count()], [0, 0, 0], "no ships and no alarm from before");
    release();
    await row(page, "FAR OUT").waitFor();
    await page.clock.runFor(1_500);
    const box = await map(page).boundingBox();
    assert.ok(lies(await pin(page, "FAR OUT").locator("svg, .still").boundingBox(), box), "the map fits the new ships");
    await page.close();
  });

  test("Now: old ETAs never stand beside the ships of a newer run", async () => {
    let run = "2026-12-15T17:00:00Z";
    let down = false;
    const { page } = await open("now", {
      now: "2026-12-15T17:20:00Z",
      routes: async (p) => {
        await p.clock.install();
        await newestRun(REPLAY)(p);
        await p.route(/\/api\/live$/, (r) => r.continue({ url: `${r.request().url()}?run=${run}` }));
        await p.route(/\/api\/forecast$/, (r) =>
          down ? r.fulfill({ status: 503, json: { detail: "down", store: "cassandra" } }) : r.continue({ url: `${r.request().url()}?run=2026-12-15T17:00:00Z` }));
      },
    });
    await row(page, "FIRMUS").getByText("5 h 11 late").waitFor();
    run = REPLAY;
    down = true;
    await page.clock.fastForward(61_000);
    await panel(page).getByRole("alert").filter({ hasText: "The ETAs could not be loaded" }).waitFor();
    assert.match(await rowText(page, "FIRMUS"), /^FIRMUS Fast craft Provided ETA – Predicted ETA –/);
    assert.equal(await gaugeWords(page), "Late ships unknown The ETAs could not be loaded.");
    await page.close();
  });

  test("Now: the map draws the ships the list shows, for every filter", async () => {
    const { page, errors } = await open("now", { now: "2026-12-15T17:20:00Z", routes: newestRun(REPLAY) });
    const same = async (what, n) => {
      assert.deepEqual([await rows(page).count(), await pins(page).count(), await mapSays(page)], [n, n, n], what);
    };
    await same("All", 57);
    for (const [label, n] of [["3 Coming in", 3], ["1 Late", 1], ["1 Waiting", 1], ["0 Leaving", 0], ["53 In port", 53], ["57 All", 57]]) {
      await filterButton(page, label).click();
      await same(label, n);
    }
    await page.getByRole("button", { name: "Merchant only" }).click();
    await same("Merchant only", 3);
    await page.getByRole("button", { name: "Merchant only" }).click();
    await page.getByLabel("Find a ship").fill("wind");
    await same("wind", await rows(page).count());
    assert.deepEqual(errors, []);
    await page.close();
  });

  test("Now: names, times, arrows and dots on the map", async () => {
    const { page } = await open("now", { now: "2026-12-15T17:20:00Z", routes: newestRun(REPLAY) });
    assert.deepEqual(await pinTexts(page), ["BALDER R", "FIRMUS, 18:31", "MASTER, 18:17", "WINDSUPPLIER, 18:20"]);
    // the dots of the filters are the legend of the map, so only its four states have one
    const dots = await page.getByRole("group", { name: "Filter ships" }).getByRole("button").evaluateAll((all) => all.map((b) => [b.lastElementChild.textContent, b.querySelector(".dot")?.style.background]));
    assert.deepEqual(dots, [
      ["All", undefined], ["Coming in", "rgb(227, 155, 0)"], ["Late", undefined],
      ["Waiting", "rgb(180, 80, 42)"], ["Leaving", "rgb(117, 98, 158)"], ["In port", "rgb(43, 106, 147)"],
    ]);
    const v = (await api(`/live?run=${REPLAY}`)).find((s) => s.name === "FIRMUS");
    assert.match(await pin(page, "FIRMUS").locator("svg").getAttribute("style"), new RegExp(`rotate\\(${v.cog}deg\\)`));
    assert.equal(await pins(page).locator("svg").count(), (await api(`/live?run=${REPLAY}`)).filter((s) => s.sog > 0.5).length);

    // the ship under the mouse has its name too, in the list and on the map
    await row(page, "WIND PEAK").hover();
    await pin(page, "WIND PEAK").waitFor();
    await page.mouse.move(5, 5);
    await pin(page, "WIND PEAK").waitFor({ state: "detached" });
    await pin(page, "FIRMUS").hover();
    await page.locator(".ship-row.hover").filter({ hasText: "FIRMUS" }).waitFor();

    // from close by the merchant ships in port have their name, until the map is reset
    await page.getByRole("button", { name: "Zoom in" }).click();
    await page.waitForTimeout(500);
    await page.getByRole("button", { name: "Zoom in" }).click();
    await pin(page, "ARK GERMANIA").waitFor();
    assert.deepEqual((await pinTexts(page)).filter((t) => !t.includes(",") && t !== "BALDER R"), ["ARK GERMANIA", "CGAS MONARCH", "ROTRA VENTE"]);
    // a ship at the very edge of the map, moved there by hand: its text turns inwards
    await page.getByRole("button", { name: "Reset the map" }).click();
    await page.waitForTimeout(600);
    const [ship, box] = [middle(await pin(page, "WINDSUPPLIER").locator("svg").boundingBox()), await map(page).boundingBox()];
    await page.mouse.move(box.x + 300, box.y + 60);
    await page.mouse.down();
    await page.mouse.move(box.x + 300 + (box.x + box.width - 40 - ship.x), box.y + 60, { steps: 5 });
    await page.waitForTimeout(250); // let go of the map at rest, or it glides on
    await page.mouse.up();
    await page.waitForTimeout(600);
    const text = await pin(page, "WINDSUPPLIER").locator(".pin-text").boundingBox();
    assert.ok(lies(text, box), `the text of WINDSUPPLIER lies on the map: ${JSON.stringify([text, box])}`);
    // and one just above the credits at the bottom left
    await page.getByRole("button", { name: "Reset the map" }).click();
    await page.waitForTimeout(600);
    const from = middle(await pin(page, "FIRMUS").locator("svg").boundingBox());
    await page.mouse.move(box.x + 500, box.y + 200);
    await page.mouse.down();
    await page.mouse.move(box.x + 500 + (box.x + 110 - from.x), box.y + 200 + (box.y + box.height - 18 - from.y), { steps: 5 });
    await page.waitForTimeout(250);
    await page.mouse.up();
    await page.waitForTimeout(600);
    const [name, credits] = [await pin(page, "FIRMUS").locator(".pin-text").boundingBox(), await page.locator(".maplibregl-ctrl-attrib").boundingBox()];
    assert.ok(name.y + name.height <= credits.y || name.x >= credits.x + credits.width, `the credits cover no text: ${JSON.stringify([name, credits])}`);
    await page.getByRole("button", { name: "Reset the map" }).click();
    await pin(page, "ARK GERMANIA").waitFor({ state: "detached" });
    await page.close();
  });

  test("Now: every text on the map can be read, at every size of the window", async () => {
    await Promise.all([[1440, 1000], [1280, 800], [1101, 800], [768, 1024], [375, 800]].map(async ([width, height]) => {
      const { page } = await open("now", { width, height, now: "2026-12-15T17:20:00Z", routes: newestRun(REPLAY) });
      assert.equal((await pinTexts(page)).length, 4);
      await textsReadable(page, `${width} by ${height}`);
      await page.close();
    }));
  });

  test("Now: the card covers neither its ship nor the name of it, on a phone and in a low window too", async () => {
    await Promise.all([[375, 800], [375, 667], [1101, 600], [1280, 800]].map(async ([width, height]) => {
      const { page } = await open("now", { width, height, now: "2026-12-15T17:20:00Z", routes: newestRun(REPLAY) });
      for (const name of ["BALDER R", "ARK GERMANIA", "FIRMUS"]) {
        await row(page, name).click();
        await card(page).getByRole("heading", { name }).waitFor();
        await loaded(page);
        await page.waitForTimeout(1_000); // the map moves when the ship lay behind the card
        const over = await card(page).boundingBox();
        for (const part of ["svg, .still", ".pin-text"]) {
          const box = await pin(page, name).locator(part).boundingBox();
          assert.ok(apart(box, over) && lies(box, await map(page).boundingBox()), `${name}, ${part} at ${width} by ${height}: ${JSON.stringify([box, over])}`);
        }
        const zoomIn = await page.getByRole("button", { name: "Zoom in" }).boundingBox();
        assert.ok(apart(zoomIn, over), `the card leaves the buttons free at ${width} by ${height}: ${JSON.stringify([zoomIn, over])}`);
      }
      if (width === 375 && height === 800) await page.screenshot({ path: `${OUT}/now-card-375.png`, fullPage: true });
      await page.close();
    }));
  });

  test("Now: the card of a ship says what matters in its state", async () => {
    const { page, errors } = await open("now", { now: "2026-12-15T17:20:00Z", routes: newestRun(REPLAY) });
    const [ships, etas] = await Promise.all(["/live", "/forecast"].map((path) => api(`${path}?run=${REPLAY}`)));
    const facts = async (name) => {
      await row(page, name).click();
      await card(page).getByRole("heading", { name }).waitFor();
      await loaded(page);
      const text = await cardText(page);
      const v = ships.find((s) => s.name === name);
      const f = etas.find((e) => e.mmsi === v.mmsi);
      assert.ok(text.startsWith(`${name} `) && text.includes(`, MMSI ${v.mmsi} `) && text.endsWith(" Open vessel"), text);
      return { text: text.replace(/^.*MMSI \d+ × | Open vessel$/g, ""), way: f ? `Distance ${f.distance_nm.toFixed(1)} nm Speed ${v.sog.toFixed(1)} kn` : null };
    };
    const firmus = await facts("FIRMUS");
    assert.equal(firmus.text, `Provided ETA 13:00 from the ship Predicted ETA 18:31 ±13 min 5 h 31 late ${firmus.way}`);
    await page.screenshot({ path: `${OUT}/now-card-1440.png` });
    const master = await facts("MASTER");
    assert.equal(master.text, `Provided ETA 18:30 out of date, 14 Dec Predicted ETA 18:17 ±13 min ${master.way}`);
    const balder = await facts("BALDER R");
    assert.equal(balder.text, balder.way);
    assert.equal((await facts("ARK GERMANIA")).text, "Length 196 m Kind Merchant Visits 1 Aug to 8 Dec 38 Usual stay 5 h 40 min");
    assert.equal((await facts("MENJA")).text, "Length 50 m Kind Other Visits 1 Aug to 8 Dec 1 Usual stay Unknown");
    assert.equal((await facts("SILVER CRYSTAL")).text, "Length Unknown Kind Other Visits 1 Aug to 8 Dec None seen Usual stay Unknown", "the API answers 404: it knows no visit and no profile");
    assert.deepEqual(errors, []);
    await page.close();
  });

  test("Now: while the visits of a ship load or fail, its card says so and never none", async () => {
    let fail;
    const slow = new Promise((done) => (fail = done));
    const { page } = await open("now", {
      now: "2026-12-15T17:20:00Z",
      routes: async (p) => {
        await newestRun(REPLAY)(p);
        await p.route(/\/api\/vessels\/\d+$/, async (r) => {
          await slow;
          await down(r);
        });
      },
    });
    await row(page, "ARK GERMANIA").click();
    await card(page).waitFor();
    assert.match(await cardText(page), / Visits 1 Aug to 8 Dec Loading Usual stay Loading Open vessel$/);
    fail();
    await card(page).getByText("Not loaded").first().waitFor();
    assert.match(await cardText(page), / Visits 1 Aug to 8 Dec Not loaded Usual stay Not loaded Open vessel$/);
    assert.doesNotMatch(await cardText(page), /none/i);
    await page.close();
  });

  test("Now: the card closes with its ×, with a second click on the ship, and when a filter hides the ship", async () => {
    const { page } = await open("now", { now: "2026-12-15T17:20:00Z", routes: newestRun(REPLAY) });
    const [opened, closed] = [() => card(page).waitFor(), () => card(page).waitFor({ state: "detached" })];
    await row(page, "FIRMUS").click();
    await opened();
    await card(page).getByRole("button", { name: "Close the ship card" }).click();
    await closed();
    for (const ship of [row(page, "FIRMUS"), pin(page, "FIRMUS")]) {
      await ship.click();
      await opened();
      await ship.click();
      await closed();
    }
    await row(page, "FIRMUS").click();
    await opened();
    const water = await map(page).boundingBox();
    await page.mouse.click(water.x + 150, water.y + 500);
    await closed();
    await row(page, "FIRMUS").click();
    await opened();
    await page.getByLabel("Find a ship").fill("wind");
    await closed();
    await page.getByLabel("Find a ship").fill("");
    await row(page, "FIRMUS").waitFor();
    assert.equal(await card(page).count(), 0, "it stays closed when the ship is back");
    await page.close();
  });

  test("Now: a new run leaves the card of a late ship open, also with the Late filter on", async () => {
    const moment = { run: "2026-12-15T17:00:00Z" };
    let release;
    const slow = new Promise((done) => (release = done));
    const { page } = await open("now", {
      now: "2026-12-15T17:20:00Z",
      routes: async (p) => {
        await p.clock.install();
        await movingRun(moment)(p);
        await p.route(/\/api\/forecast$/, async (r) => {
          if (moment.run === REPLAY) await slow;
          await r.fallback();
        });
      },
    });
    await filterButton(page, "1 Late").click();
    await row(page, "FIRMUS").click();
    await card(page).getByText("5 h 11 late").waitFor();
    moment.run = REPLAY;
    await page.clock.fastForward(61_000);
    await page.getByText("at the 18:15 run").waitFor();
    assert.match(await cardText(page), /Provided ETA – Predicted ETA – Speed/, "the ship is there, its new ETAs are not yet");
    release();
    await card(page).getByText("5 h 31 late").waitFor();
    assert.equal(await row(page, "FIRMUS").getAttribute("aria-current"), "true");
    await page.close();
  });

  test("Now: an answer that there is nothing stays that answer while it is asked for again", async () => {
    let wait = null;
    const { page } = await open(`now?run=${REPLAY}`, {
      routes: async (p) => {
        for (const path of [/\/api\/vessels\/257308000$/, /\/api\/live\?run=2026-12-15T17%3A20/]) {
          await p.route(path, async (r) => {
            await wait;
            await r.fallback();
          });
        }
      },
    });
    await row(page, "SILVER CRYSTAL").click();
    await card(page).getByText("None seen").waitFor();
    await row(page, "SILVER CRYSTAL").click();
    await card(page).waitFor({ state: "detached" });
    wait = new Promise(() => {});
    await row(page, "SILVER CRYSTAL").click();
    await row(page, "WIND PEAK").hover();
    assert.match(await cardText(page), / None seen Usual stay Unknown /);

    wait = null;
    await page.goto(`${BASE}/?now=${FRESH}#/now?run=2026-12-15T17:20:00Z`);
    const none = page.getByText("No run is stored at Tue 15 Dec 18:20.");
    await none.waitFor();
    await page.getByRole("button", { name: "Back to live" }).click();
    await page.getByText("at the 01:15 run").waitFor();
    wait = new Promise(() => {});
    await page.goBack();
    await none.waitFor();
    assert.equal(await page.getByRole("alert").count(), 0, "nothing failed");
    await page.close();
  });

  test("Now: a ship opened by keyboard leads to its card, and Escape leads back", async () => {
    const { page } = await open("now", { now: "2026-12-15T17:20:00Z", routes: newestRun(REPLAY) });
    await row(page, "WIND PEAK").focus();
    await page.keyboard.press("Enter");
    await card(page).waitFor();
    assert.ok(await focused(card(page)), "the focus goes to the card");
    assert.match(await card(page).ariaSnapshot(), /^- region "Selected ship, WIND PEAK"/);
    await page.keyboard.press("Tab");
    assert.ok(await focused(card(page).getByRole("button", { name: "Close the ship card" })));
    await page.keyboard.press("Escape");
    await card(page).waitFor({ state: "detached" });
    assert.ok(await focused(row(page, "WIND PEAK")), "and back to the ship in the list");
    await page.keyboard.press("Enter");
    await card(page).waitFor();
    await row(page, "FIRMUS").click();
    await card(page).getByRole("heading", { name: "FIRMUS" }).waitFor();
    assert.ok(await focused(row(page, "FIRMUS")), "the mouse leaves the focus where it is");
    await page.close();
  });

  test("Now: the weather note and the card never cover each other, in a low window neither", async () => {
    await Promise.all([[844, 390], [1024, 600], [1024, 645], [1101, 600], [1440, 700]].map(async ([width, height]) => {
      const { page } = await open("now", { width, height, now: "2026-12-15T17:20:00Z", routes: newestRun(REPLAY) });
      await row(page, "MASTER").click();
      await card(page).waitFor();
      const [over, note] = [await card(page).boundingBox(), await weatherNote(page).boundingBox()];
      assert.ok(apart(over, note), `${width} by ${height}: ${JSON.stringify([over, note])}`);
      await page.close();
    }));
  });

  test("Now: closing the card by keyboard brings the focus back to the ship in the list, the mouse moves nothing", async () => {
    // so low that the map and the ship in the list are never in view together
    const { page } = await open("now", { width: 375, height: 480, now: "2026-12-15T17:20:00Z", routes: newestRun(REPLAY) });
    await row(page, "WIND PEAK").focus();
    await page.keyboard.press("Enter");
    const close = card(page).getByRole("button", { name: "Close the ship card" });
    await close.focus();
    await page.keyboard.press("Enter");
    await card(page).waitFor({ state: "detached" });
    assert.ok(await focused(row(page, "WIND PEAK")));

    await page.getByRole("button", { name: "Reset the map" }).click();
    await page.waitForTimeout(600);
    await pin(page, "FIRMUS").click();
    await close.hover();
    const before = await page.evaluate(() => window.scrollY);
    await page.mouse.down();
    await page.mouse.up();
    await card(page).waitFor({ state: "detached" });
    assert.equal(await page.evaluate(() => window.scrollY), before, "the page stays at the map");
    await page.close();
  });

  test("Now: Open vessel opens the side panel over the map, and closing that comes back to the card", async () => {
    const live = (await api(`/live?run=${REPLAY}`)).find((v) => v.name === "FIRMUS");
    const { page } = await open("now", {
      now: "2026-12-15T17:20:00Z",
      routes: async (p) => {
        await newestRun(REPLAY)(p);
        await p.route(new RegExp(`/api/vessels/${live.mmsi}$`), async (r) => r.fulfill({ json: { ...(await api(`/vessels/${live.mmsi}`)), live } }));
      },
    });
    await row(page, "FIRMUS").click();
    await card(page).getByRole("button", { name: "Open vessel" }).click();
    const dialog = page.getByRole("dialog");
    await dialog.getByText(/^Coming in, position 18:1\d at /).waitFor();
    assert.doesNotMatch(await dialog.innerText(), /heading in/i);
    assert.match(page.url(), /#\/now$/);
    await page.keyboard.press("Escape");
    await dialog.waitFor({ state: "detached" });
    assert.ok(await focused(card(page).getByRole("button", { name: "Open vessel" })), "Escape closes the panel, not the card");
    await row(page, "ASK R").click();
    await card(page).getByRole("button", { name: "Open vessel" }).click();
    await dialog.getByText("No ETA for this vessel since the live ETAs started. It was not seen coming in.").waitFor();
    await page.close();
  });

  test("Now: no times on the map while the ETAs are paused", async () => {
    const { page } = await open("now", { now: "2026-12-15T18:20:00Z", routes: newestRun(REPLAY) });
    assert.deepEqual(await pinTexts(page), ["BALDER R", "FIRMUS", "MASTER", "WINDSUPPLIER"]);
    await page.close();
  });

  test("Now: the map fits the ships of a run, and moves for a selected ship only when that is out of view", async () => {
    const { page } = await open("now", {
      now: "2026-12-15T17:20:00Z",
      routes: async (p) => {
        await p.clock.install();
        await newestRun(REPLAY)(p);
      },
    });
    const place = async (name) => middle(await pin(page, name).locator("svg, .still").boundingBox());
    // the map follows its animation frames, which stand still on the fake clock
    const settled = async () => page.clock.runFor(1_500);
    const allInView = async (what, n) => {
      await loaded(page);
      await settled();
      const box = await map(page).boundingBox();
      const boxes = await Promise.all((await pins(page).all()).map((p) => p.locator("svg, .still").boundingBox()));
      assert.equal(boxes.length, n, what);
      assert.ok(boxes.every((b) => lies(b, box)), `every ship lies on the map: ${what}`);
    };
    await allInView("first load", 57);

    const before = await place("FIRMUS");
    await row(page, "FIRMUS").click();
    await settled();
    assert.deepEqual(await place("FIRMUS"), before, "FIRMUS was in view, so the map stays");

    for (let i = 0; i < 3; i += 1) {
      await page.getByRole("button", { name: "Zoom in" }).click();
      await settled();
    }
    await row(page, "BALDER R").click();
    await settled();
    assert.ok(lies({ ...(await place("BALDER R")), width: 0, height: 0 }, await map(page).boundingBox()), "the map moves to a ship out of view");

    // new positions of the same run leave the map alone
    const there = await place("BALDER R");
    await page.clock.runFor(61_000);
    assert.deepEqual(await place("BALDER R"), there);

    await runButton(page, "Tue 15 Dec 18:00, 1 coming in with an ETA").click();
    await page.getByText("Replay of Tue 15 Dec 18:00, not live.").waitFor();
    await allInView("a picked run", (await api("/live?run=2026-12-15T17:00:00Z")).length);
    await page.getByRole("button", { name: "Zoom in" }).click();
    await settled();
    await page.getByRole("button", { name: "Back to live" }).click();
    await page.getByText("not live").waitFor({ state: "detached" });
    await allInView("back to live", 57);
    await page.close();
  });

  test("Now: a ship picked while the map still moves to another one comes into view too", async () => {
    const { page } = await open("now?run=2026-12-15T12:45:00Z");
    await page.getByRole("button", { name: "Zoom in" }).click();
    await page.waitForTimeout(600);
    await row(page, "ASK R").evaluate((first) => {
      const second = [...document.querySelectorAll(".ship-row")].find((r) => r.textContent.includes("ROTRA VENTE"));
      first.click();
      setTimeout(() => second.click(), 60);
    });
    await card(page).getByRole("heading", { name: "ROTRA VENTE" }).waitFor();
    await page.waitForTimeout(1_500);
    assert.ok(lies(await pin(page, "ROTRA VENTE").locator("svg, .still").boundingBox(), await map(page).boundingBox()));
    await page.close();
  });

  test("Now: the map fits a run you come back to before the next one had loaded", async () => {
    const { page } = await open(`now?run=${REPLAY}`, {
      routes: async (p) => {
        await p.clock.install();
        await p.route((url) => url.pathname === "/api/live" && url.searchParams.get("run") === "2026-12-15T17:00:00Z", () => {}); // never answers
      },
    });
    const place = async () => middle(await pin(page, "FIRMUS").locator("svg").boundingBox());
    await settle(page);
    await page.clock.runFor(1_500);
    const fitted = await place();
    await page.getByRole("button", { name: "Zoom in" }).click();
    await page.clock.runFor(1_500);
    assert.notDeepEqual(await place(), fitted);
    await runButton(page, "Tue 15 Dec 18:00, 1 coming in with an ETA").click();
    await panel(page).getByText("Loading the ships").waitFor();
    await runButton(page, "Tue 15 Dec 18:15, 3 coming in with an ETA").click();
    await page.getByText("at the 18:15 run").waitFor();
    await page.clock.runFor(1_500);
    assert.deepEqual(await place(), fitted);
    await page.close();
  });

  test("Now: the replay bar only says what the page shows", async () => {
    const bar = page => page.locator(".replay-label");
    const at = async (path) => (await open(`now?run=${REPLAY}`, { routes: (p) => p.route(new RegExp(`/api${path}\\?run=`), down) })).page;
    const [ships, etas, both] = await Promise.all([at("/live"), at("/forecast"), at("/nothing")]);
    assert.equal(oneLine(await bar(ships).innerText()), "Replay of Tue 15 Dec 18:15, not live. Back to live");
    assert.equal(oneLine(await bar(etas).innerText()), "Replay of Tue 15 Dec 18:15, not live. The map and the list show that run's ships. Back to live");
    assert.equal(oneLine(await bar(both).innerText()), "Replay of Tue 15 Dec 18:15, not live. The map and the list show that run's ships and ETAs. Back to live");
    await Promise.all([ships, etas, both].map((p) => p.close()));
  });

  test("Now: the hint in the search field has the page's own grey: Safari's is too pale to read", async () => {
    const { page } = await open("now");
    const hint = await page.getByLabel("Find a ship").evaluate((el) => {
      const { color, opacity } = getComputedStyle(el, "::placeholder");
      return [color, opacity];
    });
    assert.deepEqual(hint, ["rgb(78, 91, 102)", "1"]);
    await page.close();
  });

  test("Now: a message is read out once, not again every minute", async () => {
    const { page } = await open("now", { now: "", routes: async (p) => {
      await p.clock.install({ time: "2026-12-15T18:20:00Z" });
      await newestRun(REPLAY)(p);
    } });
    const message = page.getByRole("alert");
    await message.waitFor();
    const [seen, heard] = [await message.innerText(), await message.ariaSnapshot()];
    await page.clock.fastForward(125_000);
    await page.getByText("(1 h 7 min ago)").waitFor();
    assert.notEqual(await message.innerText(), seen);
    assert.equal(await message.ariaSnapshot(), heard);
    await page.close();
  });

  test("Now: the focus can be seen on the map and on the replay bar", async () => {
    const { page } = await open(`now?run=${REPLAY}`);
    await page.keyboard.press("Tab");
    const outline = async (locator) => {
      await locator.focus();
      return locator.evaluate((el) => {
        const { outlineColor, outlineOffset } = getComputedStyle(el);
        return { visible: el.matches(":focus-visible"), outlineColor, inside: parseFloat(outlineOffset) < 0 };
      });
    };
    const canvas = await outline(map(page).locator("canvas"));
    assert.deepEqual([canvas.visible, canvas.inside], [true, true], "the map fills its box, so an outline around it would be cut off");
    assert.deepEqual(await outline(page.getByRole("button", { name: "Back to live" })), { visible: true, outlineColor: "rgb(255, 255, 255)", inside: false });
    await page.close();
  });

  test("Now: without internet the ships are still on the map, and it says what is missing", async () => {
    const { page, errors } = await open("now", {
      now: "2026-12-15T17:20:00Z",
      routes: async (p) => {
        await newestRun(REPLAY)(p);
        await p.route(/openfreemap\.org/, (r) => r.abort());
      },
    });
    await page.getByText("The background of the map could not be loaded").waitFor();
    assert.deepEqual([await pins(page).count(), await mapSays(page)], [57, 57]);
    await pin(page, "FIRMUS, 18:31").waitFor();
    assert.deepEqual(errors, []);
    await page.screenshot({ path: `${OUT}/now-no-internet-1440.png` });
    await page.close();
  });

  test("Now: the weather note says what the ETAs leave out, and blames nothing on the weather", async () => {
    const { page } = await open("now");
    assert.equal(oneLine(await weatherNote(page).innerText()), "Weather is not in these ETAs. Live wind and wave readings are not connected yet.");
    await page.close();
  });

  test("Now: at 1280 by 800 everything is in view without scrolling the page", async () => {
    const states = {
      "ships coming in": { path: "now", now: "2026-12-15T17:20:00Z", routes: newestRun(REPLAY), ship: true },
      replay: { path: `now?run=${REPLAY}`, now: EXAM, routes: silentFeed, ship: true },
      "silent feed": { path: "now", now: EXAM, routes: silentFeed, ship: false },
    };
    await Promise.all(Object.entries(states).map(async ([name, { path, now, routes, ship }]) => {
      const { page } = await open(path, { width: 1280, height: 800, now, routes });
      await page.getByText(ship ? "5 h 31 late" : "Pick an earlier run above").waitFor();
      const window = { x: 0, y: 0, width: 1280, height: 800 };
      const parts = { filters: page.getByRole("group", { name: "Filter ships" }), gauge: gaugeBox(page), map: map(page), weather: weatherNote(page) };
      if (ship) parts["first ship"] = rows(page).first();
      for (const [part, locator] of Object.entries(parts)) {
        const box = await locator.boundingBox();
        assert.ok(lies(box, window), `${name}: the ${part} lies in the window: ${JSON.stringify(box)}`);
      }
      const [list, drawn] = [await panel(page).boundingBox(), await map(page).boundingBox()];
      assert.ok(Math.abs(list.height - drawn.height) <= 4, `${name}: the panel and the map are equally high, ${list.height} and ${drawn.height}`);
      if (ship) assert.ok(lies(await rows(page).first().boundingBox(), list), `${name}: the first ship lies in the panel`);
      await page.screenshot({ path: `${OUT}/now-${name.replaceAll(" ", "-")}-1280x800.png` });
      await page.close();
    }));
  });

  test("Now: the panel and the map follow the height of the window, from 480 to 780 px", async () => {
    const { page } = await open("now", { now: "2026-12-15T17:20:00Z", routes: newestRun(REPLAY) });
    const at = async (height) => {
      await page.setViewportSize({ width: 1440, height });
      const { y, height: high } = await panel(page).boundingBox();
      return { y, high, below: height - y - high };
    };
    assert.equal((await at(600)).high, 480);
    const [low, high] = [await at(800), await at(860)];
    assert.ok(Math.abs(high.high - low.high - 60) <= 1, "60 px more window is 60 px more map");
    assert.ok(low.below >= 0 && low.below <= 24, `it ends at the window's edge, ${low.below} px above it`);
    const tall = await at(1400);
    assert.equal(tall.high, 780);
    const next = await page.getByRole("heading", { name: "Ships by type" }).boundingBox();
    assert.ok(next.y - tall.y - tall.high < 80, "no hole under it in a tall window");
    await page.close();
  });

  test("Now: a type filters the list and the map, and picking a run clears it", async () => {
    const { page, errors } = await open("now", { now: "2026-12-15T17:20:00Z", routes: newestRun(REPLAY) });
    const every = ["Cargo 9", "Fast craft 9", "Fishing 8", "Other 8", "Dredging 6", "Passenger 3", "Reserved 3", "Tanker 3", "Tug 3", "Pilot 2", "Rescue 2", "Type not received 1"];
    assert.deepEqual(await typeTexts(page), every);
    const words = await gaugeWords(page);
    const button = (name) => types(page).getByRole("button", { name });
    const chip = panel(page).locator(".ship-chip");
    const left = async (n, what) => assert.deepEqual([await rows(page).count(), await pins(page).count(), await mapSays(page)], [n, n, n], what);

    await button("Cargo").click();
    await left(9, "Cargo");
    assert.equal(await filterCounts(page), "9 All, 0 Coming in, 0 Late, 0 Waiting, 0 Leaving, 9 In port");
    assert.match(oneLine(await chip.innerText()), /^Type: Cargo ×/);
    assert.equal(await button("Cargo").getAttribute("aria-pressed"), "true");
    assert.deepEqual([await typeTexts(page), await gaugeWords(page)], [every, words], "the bars and the gauge count every ship of the run");
    await page.screenshot({ path: `${OUT}/now-type-1440.png`, fullPage: true });
    await chip.click();
    await left(57, "the chip takes it off");
    await button("Fast craft").click();
    await left(9, "Fast craft");
    await button("Fast craft").click();
    await left(57, "a second click takes it off");

    await button("Fast craft").click();
    await page.getByLabel("Find a ship").fill("m");
    await runButton(page, "Tue 15 Dec 18:00, 1 coming in with an ETA").click();
    await page.getByText("at the 18:00 run").waitFor();
    assert.equal(await chip.count(), 0);
    assert.equal(await types(page).locator('[aria-pressed="true"]').count(), 0);
    assert.equal(await page.getByLabel("Find a ship").inputValue(), "m", "the search stays");
    assert.deepEqual(errors, []);
    await page.close();
  });

  test("Now: a ship without a type has its place among the types", async () => {
    const { page } = await open("now", {
      now: "2026-12-15T17:20:00Z",
      routes: changed(REPLAY, (ships) => Object.assign(ships.find((v) => v.name === "ARK GERMANIA"), { ship_type: null })),
    });
    assert.equal(await rowText(page, "ARK GERMANIA"), "ARK GERMANIA Type not received");
    assert.equal((await typeTexts(page)).at(-1), "Type not received 2", "with WILHELMINA, whose crew set none");
    await types(page).getByRole("button", { name: "Type not received" }).click();
    assert.equal(await rows(page).count(), 2);
    assert.match(oneLine(await panel(page).locator(".ship-chip").innerText()), /^Type not received ×/);
    await page.close();
  });

  test("Now: the arrivals are of the weekday the page shows, with its hour marked", async () => {
    const { page } = await open("now");
    await page.getByRole("heading", { name: "Wednesday arrivals by hour" }).waitFor();
    await page.getByText("The amber bar is the current hour.").waitFor();
    assert.match(await amberHour(page), /^01:00:/);
    await runButton(page, "Tue 15 Dec 18:15, 3 coming in with an ETA").click();
    await page.getByRole("heading", { name: "Tuesday arrivals by hour" }).waitFor();
    await page.getByText("The amber bar is the hour of this run.").waitFor();
    assert.match(await amberHour(page), /^18:00:/);
    await page.close();
  });

  test("Now: a button for each of the newest 15 runs with a ship coming in, then Latest", async () => {
    const { page } = await open("now");
    await runButton(page, "Latest, 0 coming in with an ETA").waitFor();
    const buttons = page.getByRole("group", { name: /^ETA runs/ }).getByRole("button");
    await buttons.nth(15).waitFor();
    const texts = (await buttons.allInnerTexts()).map((t) => t.split(/\s*\n\s*/).join(" | "));
    assert.equal(texts.length, 16);
    assert.equal(texts[0], "1 | 16:30 | 15 Dec");
    assert.ok(texts.includes("3 | 18:15 | 15 Dec"));
    assert.equal(texts[14], "1 | 00:00 | 16 Dec");
    assert.equal(texts[15], "0 | Latest");
    assert.equal(new Set((await Promise.all((await buttons.all()).map((b) => b.boundingBox()))).map((b) => b.y)).size, 1, "all on one line");
    await page.close();
  });

  test("Now: the number of a run button is the ships with an ETA, not every ship coming in", async () => {
    const { page } = await open("now?run=2026-12-15T16:45:00Z");
    assert.equal(await runButton(page, "Tue 15 Dec 17:45, 1 coming in with an ETA").getAttribute("aria-pressed"), "true");
    assert.match(await filterCounts(page), / 2 Coming in,/, "DANPILOT LIMA has none");
    await page.close();
  });

  test("Now: Latest is not among the runs, when a ship is coming in now", async () => {
    const { page } = await open("now", { now: "2026-12-15T17:20:00Z", routes: newestRun(REPLAY) });
    await runButton(page, "Latest, 3 coming in with an ETA").waitFor();
    const buttons = page.getByRole("group", { name: /^ETA runs/ }).getByRole("button");
    await buttons.nth(15).waitFor();
    assert.equal(await buttons.count(), 16);
    assert.equal(await runButton(page, "Tue 15 Dec 18:00, 1 coming in with an ETA").count(), 1);
    assert.equal(await runButton(page, "Tue 15 Dec 18:15, 3 coming in with an ETA").count(), 0);
    await page.close();
  });

  test("Now: picking a run changes the address, lets the ship go and keeps the search and the filters", async () => {
    const { page } = await open("now");
    await page.getByLabel("Find a ship").fill("a");
    await page.getByRole("button", { name: "Merchant only" }).click();
    await page.locator(".ship-row").first().click();
    await card(page).waitFor();
    await runButton(page, "Tue 15 Dec 18:15, 3 coming in with an ETA").click();
    await page.getByText("Replay of Tue 15 Dec 18:15, not live.").waitFor();
    assert.match(page.url(), /#\/now\?run=2026-12-15T17:15:00Z$/);
    assert.equal(await runButton(page, "Tue 15 Dec 18:15, 3 coming in with an ETA").getAttribute("aria-pressed"), "true");
    assert.equal(await runButton(page, "Latest, 0 coming in with an ETA").getAttribute("aria-pressed"), "false");
    assert.equal(await card(page).count(), 0);
    assert.equal(await page.getByLabel("Find a ship").inputValue(), "a");
    assert.equal(await page.getByRole("button", { name: "Merchant only" }).getAttribute("aria-pressed"), "true");
    await runButton(page, "Latest, 0 coming in with an ETA").click();
    await page.getByText("not live").waitFor({ state: "detached" });
    assert.match(page.url(), /#\/now$/);
    assert.equal(await runButton(page, "Latest, 0 coming in with an ETA").getAttribute("aria-pressed"), "true");
    await page.close();
  });

  test("Now: on a phone the run buttons scroll sideways by themselves and start at Latest", async () => {
    const { page } = await open("now", { width: 375 });
    await runButton(page, "Tue 15 Dec 18:15, 3 coming in with an ETA").waitFor();
    await settle(page);
    const inView = async (name) => {
      const box = await runButton(page, name).boundingBox();
      return box.x >= 0 && box.x + box.width <= 375;
    };
    assert.ok(await inView("Latest, 0 coming in with an ETA"));
    assert.ok(!(await inView("Tue 15 Dec 18:15, 3 coming in with an ETA")));
    await runButton(page, "Tue 15 Dec 18:15, 3 coming in with an ETA").focus();
    assert.ok(await inView("Tue 15 Dec 18:15, 3 coming in with an ETA"), "the keyboard brings a button into view");
    assert.ok((await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth)) <= 1, "the page itself does not scroll sideways");
    await page.close();
  });

  test("Now: the list of runs failed: the error stands in place of the buttons, the rest works", async () => {
    let down = true;
    const { page } = await open("now", {
      routes: (p) => p.route(/\/api\/forecast\/runs\?limit=2000$/, (r) => (down ? r.fulfill({ status: 503, json: { detail: "down", store: "cassandra" } }) : r.continue())),
    });
    const place = page.locator(".runs");
    await place.getByRole("button", { name: "Try again" }).waitFor();
    assert.equal(await place.getByRole("button").count(), 1, "no run buttons");
    assert.equal(await rows(page).count(), 52);
    down = false;
    await place.getByRole("button", { name: "Try again" }).click();
    await runButton(page, "Tue 15 Dec 18:15, 3 coming in with an ETA").waitFor();
    await page.close();
  });

  test("Now: a silent feed says since when, and claims no last positions", async () => {
    const { page, errors } = await open("now", { now: EXAM, routes: silentFeed });
    const message = page.getByRole("alert").filter({ hasText: "No new positions since Wed 16 Dec 01:14 (28 d 8 h ago)." });
    await message.waitFor();
    assert.match(await message.innerText(), /The live feed is silent, so the list and the map are empty\. Pick an earlier run above to see one with ships\.$/);
    assert.equal(await runButton(page, "Latest").innerText(), "–\nLatest");
    assert.equal(await page.getByText(/last known positions/).count(), 0);
    assert.equal(await page.locator(".lede").innerText(), "Positions come with each run, every 15 minutes.");
    assert.equal(await page.getByRole("alert").count(), 1, "one message only");
    assert.equal(await filterCounts(page), "– All, – Coming in, – Late, – Waiting, – Leaving, – In port");
    assert.equal(await gaugeWords(page), "Late ships unknown No positions: the live feed is silent.");
    assert.equal(oneLine(await panel(page).locator(".ship-list").innerText()), "No positions: the live feed is silent.");
    assert.equal(await page.getByText("No positions: the live feed is silent.").count(), 3, "beside the gauge, in the list and under the types");
    assert.doesNotMatch(await page.locator("main").innerText(), /\b0 (merchant ships )?late/i);
    assert.deepEqual(errors, []);
    await page.close();
  });

  test("Now: a silent feed without any known position says so without a time", async () => {
    const { page } = await open("now", {
      now: EXAM,
      routes: async (p) => {
        await silentFeed(p);
        await p.route(/\/api\/forecast\/runs\?/, async (r) => r.fulfill({ json: [{ ...(await api("/forecast/runs?limit=1"))[0], scored_at: "2027-01-13T09:00:00Z", data_until: null }] }));
      },
    });
    // the last sentence needs the list of runs, which may come later than the rest
    const message = page.getByRole("alert").filter({ hasText: "None of the newest" });
    await message.waitFor();
    assert.equal(await message.innerText(), "The live feed is silent, so the list and the map are empty. None of the newest 2000 runs has a ship coming in.");
    await page.close();
  });

  test("Now: a silent feed without the list of runs does not point to buttons that are not there", async () => {
    const { page } = await open("now", {
      now: EXAM,
      routes: async (p) => {
        await silentFeed(p);
        await p.route(/\/api\/forecast\/runs\?limit=2000$/, (r) => r.fulfill({ status: 503, json: { detail: "down", store: "cassandra" } }));
      },
    });
    const message = page.getByRole("alert").filter({ hasText: "The live feed is silent" });
    await message.waitFor();
    assert.equal(await message.innerText(), "The live feed is silent, so the list and the map are empty.");
    await page.close();
  });

  test("Now: the ETA job stopped", async () => {
    const { page } = await open("now", { now: STALE });
    const message = page.getByRole("alert");
    await message.waitFor();
    assert.equal(await message.innerText(), "The last ETA run was at Wed 16 Dec 01:15 (1 h 5 min ago). The ETAs are paused until a new run comes in.");
    await page.close();
    // also when that run saw no ships: an old run says nothing about the feed
    const { page: empty } = await open("now", { now: "2027-01-13T10:05:00Z", routes: silentFeed });
    await empty.getByRole("alert").waitFor();
    assert.deepEqual(await empty.getByRole("alert").allInnerTexts(), ["The last ETA run was at Wed 13 Jan 10:00 (1 h 5 min ago). The ETAs are paused until a new run comes in."]);
    assert.equal(await gaugeWords(empty), "Late ships unknown No ships in this run.");
    assert.equal(await empty.getByText(/silent/).count(), 0);
    await empty.close();
  });

  test("Now: a fresh run whose newest position is over 30 minutes old", async () => {
    const { page } = await open("now", { now: "2026-12-15T13:42:00Z", routes: newestRun("2026-12-15T13:15:00Z") });
    const message = page.getByRole("alert");
    await message.waitFor();
    assert.equal(await message.innerText(), "No new positions since Tue 15 Dec 14:11 (31 min ago). The ETAs are paused until new positions come in.");
    await page.close();
  });

  test("Now: the run list loads once, the newest run every minute", async () => {
    const asked = [];
    const { page } = await open("now", {
      routes: async (p) => {
        await p.clock.install();
        p.on("request", (r) => asked.push(new URL(r.url()).search));
      },
    });
    const times = (search) => asked.filter((x) => x === search).length;
    await page.locator(".ship-row").first().waitFor();
    const before = times("?limit=1");
    for (let minute = 0; minute < 3; minute += 1) {
      await page.clock.fastForward(61_000);
      await settle(page);
    }
    assert.ok(times("?limit=1") >= before + 3, `the newest run was asked for ${times("?limit=1") - before} times in 3 minutes`);
    assert.equal(times("?limit=2000"), 1);
    await page.close();
  });

  test("Now and History: API down says what failed and offers a retry", async () => {
    for (const path of ["now", "history"]) {
      const { page } = await open(path, {
        routes: (p) => p.route("**/api/**", (r) => r.fulfill({ status: 503, json: { detail: "cassandra is unavailable, try again shortly", store: "cassandra" } })),
      });
      await page.getByText(/database is unavailable/).first().waitFor();
      assert.ok(await page.getByRole("button", { name: "Try again" }).first().isVisible());
      if (path === "now") {
        const message = await page.getByRole("alert").filter({ hasText: "The map and the list could not be loaded" }).boundingBox();
        const next = await page.getByRole("heading", { name: "Ships by type" }).boundingBox();
        assert.ok(next.y - message.y - message.height < 80, "no hole where the panel and the map would be");
        await page.getByText("The ships could not be loaded.", { exact: true }).waitFor();
        assert.equal(await page.getByText(/No (vessels|ships|positions)/).count(), 0, "it does not claim that there are none");
      }
      await page.screenshot({ path: `${OUT}/${path}-api-down-1440.png`, fullPage: true });
      await page.close();
    }
  });

  test("Now: without the newest run the page can't tell how fresh it is", async () => {
    const { page } = await open("now", {
      routes: (p) => p.route(/\/api\/forecast\/runs\?limit=1$/, (r) => r.fulfill({ status: 503, json: { detail: "down", store: "cassandra" } })),
    });
    const message = page.getByRole("alert").filter({ hasText: "The time of the last ETA run could not be loaded, so the page cannot tell how fresh the positions and ETAs are." });
    await message.waitFor();
    assert.ok(await message.getByRole("button", { name: "Try again" }).isVisible());
    assert.equal(await page.getByText("No ETA run is stored").count(), 0);
    await page.close();
  });

  test("Now: without any run list the ETAs are paused, not loading for ever", async () => {
    const { page } = await open("now", { routes: (p) => p.route(/\/api\/forecast\/runs\?/, down) });
    await page.getByRole("alert").filter({ hasText: "The time of the last ETA run could not be loaded" }).waitFor();
    assert.equal(await gaugeWords(page), "Late ships unknown The ETAs are paused.");
    assert.equal(await rows(page).count(), 52);
    await page.close();
  });

  test("Now: no runs and no ships yet", async () => {
    const { page } = await open("now", {
      routes: async (p) => {
        await p.route(/\/api\/(live|forecast)(\?.*)?$/, answer([]));
        await p.route(/\/api\/forecast\/runs/, answer([]));
      },
    });
    await page.getByText("No ETA run is stored yet.", { exact: true }).waitFor();
    assert.equal(await gaugeWords(page), "Late ships unknown No positions: no ETA run is stored yet.");
    assert.match(await filterCounts(page), /^– All, – Coming in, – Late/);
    assert.equal(await page.getByRole("alert").count(), 0, "nothing failed");
    await page.screenshot({ path: `${OUT}/now-empty-1440.png`, fullPage: true });
    await page.close();
  });

  test("Now: the address of a run opens its replay, on a silent day and for a run that is not in the list", async () => {
    const { page, errors } = await open(`now?run=${REPLAY}`, {
      now: EXAM,
      routes: async (p) => {
        await silentFeed(p);
        await p.route(/\/api\/forecast\/runs\?/, async (r) => r.fulfill({ json: await api("/forecast/runs?limit=3") }));
      },
    });
    const shown = async () => {
      await page.getByText("Replay of Tue 15 Dec 18:15, not live.").waitFor();
      await page.getByText("57 ships near the port at the 18:15 run.").waitFor();
      assert.equal(await page.getByRole("alert").count(), 0, "nothing about the live feed in a replay");
    };
    await shown();
    await page.reload();
    await shown();
    assert.deepEqual(errors, []);
    await page.close();
  });

  test("Now: Back to live and the browser's Back button", async () => {
    const { page } = await open("now");
    await page.getByText("52 ships near the port at the 01:15 run.").waitFor();
    await page.getByLabel("Find a ship").fill("a");
    await page.goto(`${BASE}/?now=${FRESH}#/now?run=${REPLAY}`);
    const bar = page.getByText("Replay of Tue 15 Dec 18:15, not live.");
    await bar.waitFor();
    await page.locator(".ship-row").first().click();
    await card(page).waitFor();
    await page.goBack();
    await page.getByText("52 ships near the port at the 01:15 run.").waitFor();
    assert.equal(await bar.count(), 0);
    assert.equal(await card(page).count(), 0, "a ship of another run is not selected any more");
    assert.equal(await page.getByLabel("Find a ship").inputValue(), "a", "the search stays");
    await page.goForward();
    await bar.waitFor();
    await page.getByRole("button", { name: "Back to live" }).click();
    await page.getByText("52 ships near the port at the 01:15 run.").waitFor();
    assert.match(page.url(), /#\/now$/);
    await page.close();
  });

  test("Now: the address of a run that is not stored, and one that is no time", async () => {
    for (const [run, text] of [["2026-12-15T17:20:00Z", "No run is stored at Tue 15 Dec 18:20."], ["yesterday", "This address does not name a run."]]) {
      const asked = [];
      const { page, errors } = await open(`now?run=${run}`, { routes: (p) => p.on("request", (r) => asked.push(r.url())) });
      await page.getByText(text).waitFor();
      await settle(page);
      assert.equal(await page.locator(".ship-row, canvas").count(), 0, "the message stands in place of the list and the map");
      assert.equal(await page.getByText("not live").count(), 0, "it is no replay");
      assert.equal(await page.getByRole("alert").count(), 0);
      if (run === "yesterday") assert.deepEqual(asked.filter((u) => u.includes("/api/") && u.includes("yesterday")), []);
      await page.getByRole("button", { name: "Back to live" }).click();
      await page.getByText("52 ships near the port at the 01:15 run.").waitFor();
      assert.deepEqual(errors, []);
      await page.close();
    }
  });

  test("Now: a stored run without ships", async () => {
    const { page } = await open(`now?run=${REPLAY}`, { routes: (p) => p.route(/\/api\/(live|forecast)\?run=/, answer([])) });
    await page.getByText("No ships in this run: the live feed was silent then.").waitFor();
    await page.getByText("Replay of Tue 15 Dec 18:15, not live.").waitFor();
    assert.equal(await page.locator(".lede").innerText(), "Positions come with each run, every 15 minutes.");
    assert.equal(await gaugeWords(page), "Late ships unknown No ships in this run.");
    assert.match(await filterCounts(page), /^– All, – Coming in, – Late/);
    await page.close();
  });

  test("Now: a broken answer leaves the menu working", async () => {
    const { page } = await open("now", {
      routes: (p) => p.route(/\/api\/live/, (r) => r.fulfill({ json: { detail: "not a list of ships" } })),
    });
    await page.getByText("This page could not be shown.").waitFor();
    assert.ok(await page.getByRole("button", { name: "Reload" }).isVisible());
    await page.screenshot({ path: `${OUT}/now-broken-1440.png` });
    await page.getByRole("link", { name: "History" }).click();
    await page.getByRole("heading", { level: 1, name: "Arrivals" }).waitFor();
    assert.equal(await page.getByText("This page could not be shown.").count(), 0);
    await page.close();
  });

  test("Now: a vessel that can't be drawn leaves the page and the menu working", async () => {
    const { page } = await open("now", {
      routes: (p) => p.route(/\/api\/vessels\/\d+\/stays/, (r) => r.fulfill({ json: { detail: "not a list of visits" } })),
    });
    await page.locator(".ship-row").first().click();
    await page.getByRole("button", { name: "Open vessel" }).click();
    await page.getByRole("dialog").getByText("This vessel could not be shown.").waitFor();
    await page.getByRole("button", { name: "Close vessel details" }).click();
    await page.getByRole("dialog").waitFor({ state: "detached" });
    // like the panel itself: Tab stays inside, and Escape closes it wherever the focus is
    await page.getByRole("button", { name: "Open vessel" }).click();
    await page.getByRole("dialog").getByText("This vessel could not be shown.").click();
    await page.keyboard.press("Tab");
    assert.ok(await focused(page.getByRole("button", { name: "Close vessel details" })));
    await page.getByRole("dialog").getByText("This vessel could not be shown.").click();
    await page.keyboard.press("Escape");
    await page.getByRole("dialog").waitFor({ state: "detached" });
    assert.ok(await focused(card(page).getByRole("button", { name: "Open vessel" })));
    assert.ok(await page.locator(".ship-row").first().isVisible());
    await page.close();
  });

  test("Now: without WebGL the list works and a message stands in place of the map", async () => {
    const { page, errors } = await open("now", {
      routes: (p) => p.addInitScript(() => {
        const get = HTMLCanvasElement.prototype.getContext;
        HTMLCanvasElement.prototype.getContext = function (type, ...rest) {
          return /webgl/.test(type) ? null : get.call(this, type, ...rest);
        };
      }),
    });
    await page.getByText("The map can't start, because this browser has no WebGL. The list works without it.").waitFor();
    assert.equal(await page.locator("canvas").count(), 0);
    assert.equal(await page.getByRole("button", { name: "Zoom in" }).count(), 0, "nothing to zoom");
    await page.locator(".ship-row").first().click();
    await page.getByRole("button", { name: "Open vessel" }).waitFor();
    assert.deepEqual(errors, []);
    await page.screenshot({ path: `${OUT}/now-no-webgl-1440.png` });
    await page.close();
  });

  test("Now: the keyboard reaches the list, the map, its buttons and the panel, with a visible focus", async () => {
    const { page } = await open("now");
    await settle(page);
    const seen = new Set();
    const noOutline = [];
    for (let i = 0; i < 120; i += 1) {
      await page.keyboard.press("Tab");
      const info = await page.evaluate(() => {
        const el = document.activeElement;
        if (!el || el === document.body) return null; // Tab went round past the last element
        const s = getComputedStyle(el);
        return {
          label: el.getAttribute("aria-label") || el.labels?.[0]?.textContent?.trim().slice(0, 40) || el.textContent?.trim().slice(0, 40) || el.tagName,
          outline: s.outlineStyle !== "none" && s.outlineWidth !== "0px",
        };
      });
      if (!info) continue;
      seen.add(info.label);
      if (!info.outline) noOutline.push(info.label);
    }
    for (const want of ["Skip to the page", "Now", "History", "Tue 15 Dec 18:15, 3 coming in with an ETA", "Latest, 0 coming in with an ETA", "Find a ship", "Merchant only", "52All", "Map of Esbjerg harbour with 52 ships. Every ship is also in the list.", "Zoom in", "Zoom out", "Reset the map"]) {
      assert.ok([...seen].some((s) => s.startsWith(want)), `Tab did not reach ${want}; reached: ${[...seen].slice(0, 12).join(" / ")}`);
    }
    assert.deepEqual(noOutline, [], "every focused element shows an outline");
    // a vessel by keyboard: focus the first list row, Enter selects, then open the panel
    await page.locator(".ship-row").first().focus();
    await page.keyboard.press("Enter");
    await page.getByRole("button", { name: "Open vessel" }).focus();
    await page.keyboard.press("Enter");
    await page.getByRole("dialog").waitFor();
    assert.equal(await page.evaluate(() => document.activeElement?.getAttribute("aria-label")), "Close vessel details");
    await page.keyboard.press("Escape");
    await page.getByRole("dialog").waitFor({ state: "detached" });
    await page.close();
  });
});

test("History opens on the busiest day, also after a group change", async () => {
  const { page } = await open("history");
  const busiest = page.getByRole("button", { name: /Busiest day/ });
  await busiest.waitFor();
  const dayText = (await busiest.locator(".big").innerText()).trim();
  assert.equal((await page.locator(".details h2").innerText()).trim(), dayText);
  assert.equal(await busiest.getAttribute("aria-pressed"), "true");
  await page.getByRole("button", { name: "All vessels" }).click();
  const after = (await busiest.locator(".big").innerText()).trim();
  assert.equal((await page.locator(".details h2").innerText()).trim(), after);
  await page.close();
});

test("Data: the vessels reclassified by hand are counted and listed", async () => {
  const { page } = await open("data");
  await page.getByText("9 vessels were reclassified by hand").waitFor();
  assert.equal(await page.getByRole("cell", { name: /Esvagt standby and rescue vessel/ }).count(), 2);
  await page.close();
});

test("History: a day opens who was in port; the vessel panel opens from it", async () => {
  const { page, errors } = await open("history");
  const row = page.locator(".tl-row").first();
  await row.waitFor();
  await row.click();
  await page.getByRole("dialog").waitFor();
  await page.getByRole("dialog").getByText(/^Visit \d+ of \d+$/).waitFor();
  assert.equal(await page.getByText("Track not available").count(), 0, "no line about a job that is not built");
  await settle(page);
  await page.screenshot({ path: `${OUT}/history-day-panel-1440.png`, fullPage: false });
  assert.deepEqual(errors, []);
  await page.close();
});

test("Vessels: by group view and a search", async () => {
  const { page } = await open("vessels");
  await page.getByLabel("Find a vessel").fill("ark dania");
  await page.getByText("1 vessel, showing 1").waitFor();
  await page.getByRole("button", { name: "By group" }).click();
  await page.locator(".tile").first().waitFor();
  await page.screenshot({ path: `${OUT}/vessels-by-group-1440.png`, fullPage: true });
  await page.close();
});
