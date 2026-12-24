// Browser check of the dashboard: every page at 1440, 768 and 375 px, the Now page's states
// (fresh, stale, nobody heading in, replay, API down, no data) and a keyboard walk, with
// screenshots. Uses an installed Chrome (playwright-core).
//
// Run against the dev server with the API in fixture mode (docs/dashboard.md):
//   BASE=http://localhost:5173 SCREENS=/tmp/screens npm run test:browser
// The fixture data was recorded 14 to 16 Dec 2026, so `?now=` sets the page's clock (dev only).
import assert from "node:assert/strict";
import { mkdirSync } from "node:fs";
import { after, before, describe, test } from "node:test";
import { chromium } from "playwright-core";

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

async function open(path, { width = 1440, now = FRESH, routes } = {}) {
  const page = await browser.newPage({ viewport: { width, height: width < 768 ? 800 : 1000 } });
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
  return { page, errors };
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

// Every check has its own page, so four can run at a time
describe("Now", { concurrency: 4 }, () => {
  test("Now: nobody heading in, then a replay labelled as not live", async () => {
    const { page, errors } = await open("now");
    await page.getByText("No vessels heading in").waitFor();
    await runButton(page, "Tue 15 Dec 18:15, 3 coming in").click();
    await page.getByText("Replay of Tue 15 Dec 18:15, not live.").waitFor();
    await page.getByText("Our ETA").first().waitFor();
    await settle(page);
    await page.screenshot({ path: `${OUT}/now-replay-1440.png`, fullPage: true });
    await page.getByRole("button", { name: "Back to live" }).click();
    await page.getByText("No vessels heading in").waitFor();
    assert.deepEqual(errors, []);
    await page.close();
  });

  test("Now: a button for each of the newest 15 runs with a ship coming in, then Latest", async () => {
    const { page } = await open("now");
    await runButton(page, "Latest, 0 coming in").waitFor();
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

  test("Now: Latest is not among the runs, when a ship is coming in now", async () => {
    const { page } = await open("now", { now: "2026-12-15T17:20:00Z", routes: newestRun(REPLAY) });
    await runButton(page, "Latest, 3 coming in").waitFor();
    const buttons = page.getByRole("group", { name: /^ETA runs/ }).getByRole("button");
    await buttons.nth(15).waitFor();
    assert.equal(await buttons.count(), 16);
    assert.equal(await runButton(page, "Tue 15 Dec 18:00, 1 coming in").count(), 1);
    assert.equal(await runButton(page, "Tue 15 Dec 18:15, 3 coming in").count(), 0);
    await page.close();
  });

  test("Now: picking a run changes the address, lets the ship go and keeps the search and the filters", async () => {
    const { page } = await open("now");
    await page.getByLabel("Find a vessel").fill("a");
    await page.getByLabel(/^Merchant only/).check();
    await page.locator(".vessel-row").first().click();
    await page.locator(".selected-card").waitFor();
    await runButton(page, "Tue 15 Dec 18:15, 3 coming in").click();
    await page.getByText("Replay of Tue 15 Dec 18:15, not live.").waitFor();
    assert.match(page.url(), /#\/now\?run=2026-12-15T17:15:00Z$/);
    assert.equal(await runButton(page, "Tue 15 Dec 18:15, 3 coming in").getAttribute("aria-pressed"), "true");
    assert.equal(await runButton(page, "Latest, 0 coming in").getAttribute("aria-pressed"), "false");
    assert.equal(await page.locator(".selected-card").count(), 0);
    assert.equal(await page.getByLabel("Find a vessel").inputValue(), "a");
    assert.ok(await page.getByLabel(/^Merchant only/).isChecked());
    await runButton(page, "Latest, 0 coming in").click();
    await page.getByText("not live").waitFor({ state: "detached" });
    assert.match(page.url(), /#\/now$/);
    assert.equal(await runButton(page, "Latest, 0 coming in").getAttribute("aria-pressed"), "true");
    await page.close();
  });

  test("Now: on a phone the run buttons scroll sideways by themselves and start at Latest", async () => {
    const { page } = await open("now", { width: 375 });
    await runButton(page, "Tue 15 Dec 18:15, 3 coming in").waitFor();
    await settle(page);
    const inView = async (name) => {
      const box = await runButton(page, name).boundingBox();
      return box.x >= 0 && box.x + box.width <= 375;
    };
    assert.ok(await inView("Latest, 0 coming in"));
    assert.ok(!(await inView("Tue 15 Dec 18:15, 3 coming in")));
    await runButton(page, "Tue 15 Dec 18:15, 3 coming in").focus();
    assert.ok(await inView("Tue 15 Dec 18:15, 3 coming in"), "the keyboard brings a button into view");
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
    assert.ok(await page.locator(".vessel-row").first().isVisible());
    down = false;
    await place.getByRole("button", { name: "Try again" }).click();
    await runButton(page, "Tue 15 Dec 18:15, 3 coming in").waitFor();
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
    const message = page.getByRole("alert").filter({ hasText: "The live feed is silent" });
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
    await page.locator(".vessel-row").first().waitFor();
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
      await page.screenshot({ path: `${OUT}/${path}-api-down-1440.png`, fullPage: true });
      await page.close();
    }
  });

  test("Now: in a stale state the last run's ETAs are shown as paused, with their run time", async () => {
    // The newest fixture run has nobody heading in: serve the 23:00 UTC run (ARCTIC OCEAN heading in) as
    // the newest, an hour and twenty minutes before the page's clock
    const older = await (await fetch(`${BASE}/api/forecast?run=2026-12-15T23:00:00Z`)).json();
    const { page } = await open("now", {
      now: STALE,
      routes: (p) => p.route(/\/api\/forecast$/, (r) => r.fulfill({ json: older })),
    });
    await page.getByText(/These ETAs are from the run at .*out of date/).waitFor();
    await page.getByText(/Our ETA from the 00:00 run, paused/).waitFor();
    assert.equal(await page.locator(".vessel-row .right.in").count(), 0, "no live-looking ETA in the list");
    await page.screenshot({ path: `${OUT}/now-stale-paused-1440.png`, fullPage: true });
    await page.close();
  });

  test("Now: without the newest run the page can't tell how fresh it is", async () => {
    const { page } = await open("now", {
      routes: (p) => p.route(/\/api\/forecast\/runs\?limit=1$/, (r) => r.fulfill({ status: 503, json: { detail: "down", store: "cassandra" } })),
    });
    const message = page.getByRole("alert").filter({ hasText: "The list of ETA runs could not be loaded, so the page cannot tell how fresh the positions and ETAs are." });
    await message.waitFor();
    assert.ok(await message.getByRole("button", { name: "Try again" }).isVisible());
    assert.equal(await page.getByText("No ETA run is stored").count(), 0);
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
    await page.getByLabel("Find a vessel").fill("a");
    await page.goto(`${BASE}/?now=${FRESH}#/now?run=${REPLAY}`);
    const bar = page.getByText("Replay of Tue 15 Dec 18:15, not live.");
    await bar.waitFor();
    await page.locator(".vessel-row").first().click();
    await page.locator(".selected-card").waitFor();
    await page.goBack();
    await page.getByText("52 ships near the port at the 01:15 run.").waitFor();
    assert.equal(await bar.count(), 0);
    assert.equal(await page.locator(".selected-card").count(), 0, "a ship of another run is not selected any more");
    assert.equal(await page.getByLabel("Find a vessel").inputValue(), "a", "the search stays");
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
      assert.equal(await page.locator(".vessel-row, canvas").count(), 0, "the message stands in place of the list and the map");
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
    await page.locator(".vessel-row").first().click();
    await page.getByRole("button", { name: "Open vessel" }).click();
    await page.getByRole("dialog").getByText("This vessel could not be shown.").waitFor();
    await page.getByRole("button", { name: "Close vessel details" }).click();
    await page.getByRole("dialog").waitFor({ state: "detached" });
    assert.ok(await page.locator(".vessel-row").first().isVisible());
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
    await page.locator(".vessel-row").first().click();
    await page.getByRole("button", { name: "Open vessel" }).waitFor();
    assert.deepEqual(errors, []);
    await page.screenshot({ path: `${OUT}/now-no-webgl-1440.png` });
    await page.close();
  });

  test("Now: the keyboard reaches the list, the map, the layers and the panel, with a visible focus", async () => {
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
    for (const want of ["Skip to the page", "Now", "History", "Tue 15 Dec 18:15, 3 coming in", "Latest, 0 coming in", "Find a vessel", "Map of Esbjerg harbour with the vessels. Every vessel is also in the list.", "Zoom in", "Map layers", "Show the whole harbour"]) {
      assert.ok([...seen].some((s) => s.startsWith(want)), `Tab did not reach ${want}; reached: ${[...seen].slice(0, 12).join(" / ")}`);
    }
    assert.deepEqual(noOutline, [], "every focused element shows an outline");
    // a vessel by keyboard: focus the first list row, Enter selects, then open the panel
    await page.locator(".vessel-row").first().focus();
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
