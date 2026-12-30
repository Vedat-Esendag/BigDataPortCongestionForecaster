# Dashboard

The Port Analysis Tool for Esbjerg's harbour duty planner: who is here, who is coming in the next
hour, and is that normal. Every number on screen is a field of an API answer, and the evidence
for it is on the "Data and accuracy" page. Built in M2 (December 2026) from the approved boards;
the Now page was rebuilt after the "Now E" board later that month. The style rules are Barlow type,
nautical colours (ink, paper, depth blue for merchant vessels and for ships in port, signal amber
for ships coming in, red only for errors, a stale feed and late ships), sentence case, and cards
only for the ship panel and what floats over the map.

## Pages

| Page | What it shows | API |
|---|---|---|
| Now (home) | The ships of one ETA run, the newest or a replayed one, with a button for each of the newest runs with a ship coming in. On the left the ship panel: search and filters, the late gauge, and the ships, those coming in first with both ETAs, how late they are and whether they may have to wait. On the right the MapLibre map of the harbour (OpenFreeMap tiles) with the harbour zone, the same ships by state, the card of the selected ship and the weather note. Below, the ships by type and the arrivals by hour for the weekday | `/live`, `/forecast`, `/forecast/runs`, `/visits`, `/vessels/{mmsi}` |
| History | Arrivals per day, by weekday and time of day, stay lengths and visits by group, for a period preset and a group; every figure opens the visits behind it, a day opens who was in port (the busiest day when nothing is selected) | `/visits` |
| Vessels | Every vessel with a visit, as a sortable list or as tiles by group | `/vessels` |
| Data and accuracy | Pipeline numbers, the ETA's test accuracy by lead, the live check of our ETAs, crew ETA against the real arrival, data quality | `/stats/{name}`, `/visits`, `/openapi.json` |

One vessel side panel opens from any page (`/vessels/{mmsi}`, `/vessels/{mmsi}/stays`,
`/forecast/{mmsi}/runs`).

Rules the pages follow, each a tested function in `services/dashboard/src/logic/`:

- **Vessel group** comes from the API (`group`, `merchant`), never from the page.
  Merchant means Cargo, Tanker or Passenger, and 50 m long or more. Before that rule, 9 vessels
  are classified by hand (`vessel_groups.overrides`, each with a reason). Their AIS type and length
  say merchant, but they are standby, offshore or ferry vessels: ESVAGT BETA, ESVAGT SERVER, WIND
  ENTERPRISE, WIND PEAK, ISLAND DILIGENCE, EDT JANE, M/F FENJA, GROTTE and HELGOEY. Both the rule
  and the list are in `config/dashboard.yaml`. The "Data and accuracy" page lists them.
- **Merchant counts.** On the data of 16 Dec (1 Aug to 8 Dec) they are 157 vessels with 425
  visits, the same on History and Vessels. The rule alone gave 166 and 474.
- **ETA range.** A distance and speed ETA shows ±`range_min` (13 min, `config/dashboard.yaml`).
  A model ETA and an ETA more than 2 hours out show no range. How often the range held is on "Data
  and accuracy". When it was chosen, on 16 Dec, it had held for 50 of the 66 ETAs up to 2 hours out
  (76 %). Over all 70 ETAs, 4 of them with no range, that is 71 %.
- **Known arrivals.** Arrival charts leave out the visits whose vessel was already inside when
  its data starts (`known_arrival` false). Their arrival time is only the first message.
- **Times** are Danish (Europe/Copenhagen). The header says so once.

## The rules of the Now page

All its limits are in one file, `services/dashboard/src/settings.ts`. The rules are tested functions
in `src/logic/`: `late.ts`, `ships.ts`, `now.ts` and `map.ts`.

- **One set of filters.** The list and the map always show the same ships. The gauge, the waiting
  rule and "Ships by type" count every ship of the run, whatever the filters show.
- **Two ETAs.** The crew's ETA is the one the crew typed, often the berth time. Our ETA is when the
  ship enters the harbour zone, typically 40 to 55 min earlier
  ([eta/weather.md](eta/weather.md)). Both are always of the run whose ships are on the page.
- **Late.** The page compares the two times it shows. Our ETA more than 1 h after the crew's is
  late. More than 6 h apart, either way, the crew's is out of date and the ship is not
  judged. Under 5 min apart is on time.
- **Late gauge.** It counts late merchant ships, and names smaller late ships beside it. It is
  yellow from 3 and red from 5 (`GAUGE`); the port has not confirmed these two limits. It is grey
  and says "Late ships unknown" when there are no current ETAs, and when the merchant ships that
  can't be judged (no ETA sent, out of date or not predicted) could change its colour.
- **Waiting.** The limit is the most ships in port at one moment, counted in the browser from
  `/visits`. On school's visits up to 25 Dec 2026 that is 14 merchant ships and 69 ships in all. Only
  visits with a departure count, so the real number can be higher: the page says "at least". A
  merchant ship is compared with the first number, any other ship with the second. Below the limit
  the page says nothing. At the limit it says "May have to wait", without a time: the visits are a
  few days behind, so for most ships in port they have no arrival yet.
- **Not predicted.** Pilot boats, tugs, port tenders and rescue vessels get no ETA
  (`HARBOUR_CRAFT_TYPES` in `spark/common/eta_dataset.py`).
- **Replay.** The run is in the address: `#/now?run=2026-12-15T17:15:00Z` (UTC) opens any stored run,
  however old, labelled "Replay of ..., not live". The buttons are "Latest" and the newest 15
  earlier runs with a ship coming in, out of the newest 2000 runs (about 21 days), the most
  `/forecast/runs` gives.
- **Silent feed.** When the newest run is under 30 minutes old but has no ships, and the last
  position is more than 30 minutes old, a red banner says since when, and that the list and the map
  are empty.
- **Paused ETAs.** When the last ETA run or the newest position is more than 30 minutes old, a red
  banner says so. The ships stay, their ETAs are grey and marked "paused", nothing is called late
  and nothing is said about waiting. The same when the page can't load the time of the last run. An old run
  says nothing about the feed, so the banner names the ETA job also when that run has no ships.
- **Weather** is not in the ETAs. A note on the map says so. Live weather is collected and stored, but
  not shown on the dashboard.

## Run it locally on real data, without a cluster

The API serves fixture files when `VISITS_SOURCE=fixture`. With the full-size files (every visit,
the 14 to 16 Dec runs, 411 profiles and the five stats documents, cut from school data), from the
repo root:

```bash
cd services/api && VISITS_SOURCE=fixture VISITS_FIXTURE=<dir>/visits.json FORECAST_FIXTURE=<dir>/forecast.json DASHBOARD_FIXTURE=<dir>/dashboard.json uv run uvicorn api.main:app --port 8000
```

```bash
cd services/dashboard && npm ci && npm run dev
```

Open <http://localhost:5173>. Without the three variables the API serves the small samples in
`services/api/src/api/fixtures/`. The fixture runs are from 14 to 16 Dec 2026, so in development
`?now=2026-12-16T00:20:00Z` in the address sets the page's clock. A production build ignores it.

## Checks

```bash
cd services/dashboard && npm test && npm run build
```

```bash
cd services/dashboard && BASE=http://localhost:5173 SCREENS=/tmp/screens npm run test:browser
```

`npm run test:browser` needs the two servers above and an installed Chrome. It opens every page
at 1440, 768 and 375 px with no horizontal scroll. At these three widths it also checks the Now page
in four states, each with the same texts and numbers, and saves a picture of each
(`now-<state>-<width>.png`):

| State | How the test makes it |
|---|---|
| Ships coming in | the run of 15 Dec 18:15 as the newest one: 57 ships, 3 coming in, 1 late |
| Nobody coming in | the newest saved run, 16 Dec 01:15: 52 ships, all in port |
| Replay | the 18:15 run, picked from there |
| Silent feed | 13 Jan 10:05, with no positions since 16 Dec 01:14 |

It also checks that a window of 1280 by 800 shows the filters, the gauge, the first ship and the
whole map without scrolling, what the page says when something is missing (an old run, old
positions, a request that fails, no stored run, no WebGL), and walks the page by keyboard.

## Where the data comes from

- **Vessel profiles.** The daily `vessel-profiles` CronJob (`spark/jobs/build_vessel_profiles.py`)
  writes Cassandra `vessel_profiles`.
- **Data and accuracy figures.** The daily `dashboard-stats` CronJob
  (`spark/jobs/build_dashboard_stats.py`) writes Cassandra `dashboard_stats`.
- **Visits** come from `refresh-visits`. **Runs and live positions** come from `score-eta`.
- How to deploy and check them on school: [runbook.md](runbook.md), "The dashboard's daily jobs".
