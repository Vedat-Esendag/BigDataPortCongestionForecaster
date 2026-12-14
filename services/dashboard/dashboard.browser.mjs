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
