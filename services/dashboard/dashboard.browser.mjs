// npm run test:browser uses an installed Chrome and a private mock server.
import assert from "node:assert/strict";
import { test, before, after } from "node:test";
import { chromium } from "playwright-core";
import { createServer } from "vite";
import ports from "./mock/ports.json" with { type: "json" };
import visits from "./mock/visits.json" with { type: "json" };

let server, origin;
before(async () => {
  server = await createServer({
    mode: "mock", cacheDir: "node_modules/.vite-browser",
    server: { host: "127.0.0.1", port: 5198, hmr: false },
  });
  await server.listen();
  origin = server.resolvedUrls.local[0];
});
after(async () => server?.close());

test("mock counts departures independently, with an exclusive end", async () => {
  const path = "api/movements?from=2026-10-02T00:00:00Z&to=2026-10-03T00:00:00Z";
  const rows = await (await fetch(origin + path)).json();
  assert.deepEqual(rows, [{
    bucket: "2026-10-02",
    arrivals: { complete: 2, incomplete: 0, ambiguous: 1 },
    departures: { complete: 4, incomplete: 0, ambiguous: 1 },
  }]);
});

test("port, vessel, delayed filters, map status and minute refresh", async (t) => {
  const browser = await chromium.launch({ channel: "chrome" });
  t.after(() => browser.close());
  const page = await browser.newPage();
  page.setDefaultTimeout(8000);
  const errors = [];
  page.on("pageerror", e => errors.push(e.message));
  await page.clock.install();
  await page.route("https://tiles.openfreemap.org/**", r =>
    r.fulfill({ json: { version: 8, sources: {}, layers: [] } }));
  const ship = visits.find(v => v.large);
  const other = { ...ship, port: "second", name: "SECOND PORT" };
  let mode = "old", updated = false, movementReads = 0;
  let release;
  const delayed = new Promise(resolve => { release = resolve; });
  await page.route("**/api/**", async r => {
    const { pathname, searchParams: q } = new URL(r.request().url());
    const second = q.get("port") === "second";
    if (pathname === "/api/ports")
      return r.fulfill({ json: [ports[0], { ...ports[0], id: "second", name: "Second" }] });
    if (pathname === "/api/live") {
      if (mode === "offline") return r.fulfill({ status: 503 });
      return r.fulfill({ json: mode === "old"
        ? [{ position_ts: "2000-01-01T00:00:00Z", lat: 55, lon: 8 }] : [] });
    }
    if (pathname === "/api/movements" && second) {
      movementReads++;
      return r.fulfill({ json: [] });
    }
    if (pathname === "/api/visits") {
      if (!second) return r.fulfill({ json: [ship] });
      if (!q.has("large")) {
        await delayed;
        return r.fulfill({ json: [{ ...other, name: "LATE RESULT" }] });
      }
      return r.fulfill({ json: [{ ...other, name: updated ? "UPDATED" : other.name }] });
    }
    if (pathname.endsWith("/stays")) {
      if (pathname.includes("999999999")) return r.fulfill({ status: 503 });
      return r.fulfill({ json: [ship, other] });
    }
    return r.continue();
  });
  await page.goto(origin);
  const table = page.locator("section[aria-labelledby=stays-heading]");
  const input = page.getByRole("searchbox");
  await page.getByText(/1 vessel position hidden/).waitFor();
  await table.getByText(ship.name).waitFor();
  await page.locator("header select").selectOption("second");
  await table.getByText(other.name).waitFor();
  await page.getByText("No movements in this period.").waitFor();
  assert.ok(movementReads > 0);
  await input.fill(String(ship.mmsi));
  await table.getByText(other.name).waitFor();
  assert.equal(await table.getByText(ship.name).count(), 0);
  await input.fill("999999999");
  await table.getByText("Stays unavailable.").waitFor();
  assert.equal(await table.getByText(other.name).count(), 0);
  await input.fill("");
  await table.getByText(other.name).waitFor();
  const checkbox = page.getByRole("checkbox");
  const pending = page.waitForRequest(r => r.url().endsWith("/visits?port=second"));
  await checkbox.uncheck();
  await pending;
  const cancelled = page.waitForEvent("requestfailed", r => r.url().endsWith("/visits?port=second"));
  await checkbox.check();
  await cancelled;
  await table.getByText(other.name).waitFor();
  release();
  mode = "offline";
  updated = true;
  const reads = movementReads;
  await page.clock.fastForward(61_000);
  await table.getByText("UPDATED").waitFor();
  await page.getByText(/Live positions unavailable/).waitFor();
  assert.ok(movementReads > reads);
  mode = "empty";
  await page.clock.fastForward(61_000);
  await page.getByText(/No vessel positions reported/).waitFor();
  assert.equal(await table.getByText("LATE RESULT").count(), 0);
  assert.deepEqual(errors, []);
});

test("planner separates demo limits, warns on future load and stops stale alerts", async t => {
  const browser = await chromium.launch({ channel: "chrome" });
  t.after(() => browser.close());
  const page = await browser.newPage({ viewport: { width: 375, height: 812 } });
  page.setDefaultTimeout(10000);
  await page.route("https://tiles.openfreemap.org/**", r =>
    r.fulfill({ json: { version: 8, sources: {}, layers: [] } }));
  let state = "replay";
  await page.route("**/api/planning?*", r => {
    const time = new Date().toISOString();
    return r.fulfill({ json: {
      source: state === "replay" ? "fixture" : "cassandra",
      state, scored: time, as_of: time, checked: time, ais: time,
      pipeline: { state: "measured", at: time, stages: { recorder: "FAIL" } },
      projection: {
        in_port: 6, observed: 10, sample: 50, stationary: 4, outside_berth: 1,
        horizons: [{ hours: 3, expected: 9, arrivals: 4, no_departures: 10 }],
      },
    } });
  });
  await page.goto(origin);
  const limit = page.getByLabel("Vessel limit");
  await limit.fill("10");
  await page.getByText(/Demo alert.*forecast/).waitFor();
  state = "live";
  await page.reload();
  await page.getByText("Live", { exact: true }).waitFor();
  assert.equal(await limit.inputValue(), "");
  await limit.fill("10");
  await page.getByText(/Capacity alert.*forecast/).waitFor();
  await page.getByText("FAIL", { exact: true }).waitFor();
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), 375);
  await page.reload();
  await page.getByText(/Capacity alert/).waitFor();
  state = "stale";
  await page.reload();
  await page.getByText(/Occupancy and alerts paused/).waitFor();
  assert.equal(await page.locator(".planner [role=alert]").count(), 0);
});

test("school dashboard uses live inputs only and expires the crew schedule", async t => {
  const browser = await chromium.launch({ channel: "chrome" });
  t.after(() => browser.close());
  const page = await browser.newPage();
  page.setDefaultTimeout(10000);
  await page.clock.install();
  await page.route("https://tiles.openfreemap.org/**", r =>
    r.fulfill({ json: { version: 8, sources: {}, layers: [] } }));
  const time = new Date().toISOString();
  const due = new Date(Date.now() + 3600000).toISOString();
  const requested = new Set();
  const forecast = { mmsi: 1, name: "TEST MODEL", status: "heading_in", eta: due,
    large: true, scored_at: time, data_until: time, model_version: "test",
    typical_error_min: null };
  const position = { mmsi: 1, name: "TEST MODEL", status: "heading_in",
    scored_at: time.replace("Z", "+00:00"), position_ts: time, lat: 55.47, lon: 8.43 };
  let positions = [position];
  await page.route("**/api/**", r => {
    const path = new URL(r.request().url()).pathname;
    requested.add(path);
    if (path === "/api/ports") return r.fulfill({ json: [{ ...ports[0], school: true }] });
    if (path === "/api/forecast") return r.fulfill({ json: [forecast] });
    if (path === "/api/live") return r.fulfill({ json: positions });
    if (path === "/api/traffic") return r.fulfill({ json: {
      at: time, calls: [], matches: 0,
      expected: [{ name: "TEST CREW", kind: "Cargo ship", time: due, event: "exp" }],
    } });
    if (path === "/api/observations") return r.fulfill({ json: { scored: null } });
    if (path === "/api/planning") return r.fulfill({ json: { source: "cassandra", state: "offline", checked: time } });
    return r.continue();
  });
  await page.goto(origin);
  const modelArrival = page.getByRole("region", { name: "Expected arrivals" }).getByText("TEST MODEL");
  await modelArrival.waitFor();
  await page.getByText("TEST CREW").waitFor();
  for (const mismatch of [{ status: "in_port" }, { scored_at: new Date(Date.parse(time) + 60000).toISOString() }]) {
    positions = [{ ...position, ...mismatch }];
    const response = page.waitForResponse(r => r.url().includes("/api/live?"));
    await page.clock.fastForward(61000);
    await response;
    await modelArrival.waitFor({ state: "hidden" });
    positions = [position];
    await page.clock.fastForward(61000);
    await modelArrival.waitFor();
  }
  assert.ok(!requested.has("/api/visits") && !requested.has("/api/movements"));
  await page.clock.fastForward(11 * 60000);
  await page.getByText(/No recent schedule available/).waitFor();
  assert.equal(await page.getByText("TEST CREW").count(), 0);
  assert.equal(await page.getByText("Demo", { exact: true }).count(), 0);
});
