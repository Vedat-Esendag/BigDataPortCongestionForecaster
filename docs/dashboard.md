# Dashboard

The Port Analysis Tool for Esbjerg's harbour duty planner: who is here, who is coming in the next
hour, and is that normal. Every number on screen is a field of an API answer, and the evidence
for it is on the "Data and accuracy" page. Built in M2 (December 2026) from the approved boards;
the style rules are Barlow type, nautical colours (ink, paper, depth blue for merchant, signal
amber for vessels heading in, red only for errors and a stale feed), sentence case, and cards
only for the panels that float over the map.

## Pages

| Page | What it shows | API |
|---|---|---|
| Now (home) | MapLibre map of the harbour (OpenFreeMap tiles) with the harbour zone and the Nordby ferry zone, the vessels by group or state, the list with search and filters, the selected vessel, coming in with our ETA, in port by group, arrivals by hour for today's weekday | `/live`, `/forecast`, `/forecast/runs`, `/visits`, `/stats/eta_live`, `/vessels/{mmsi}` |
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
- **Stale feed.** If the newest position or the last ETA run is more than 30 minutes old, a red
  banner says so. The map then shows the last known positions. The last run's ETAs are shown
  greyed as paused, with the run they are from. If the list of runs cannot be loaded, the page
  says so instead of guessing.
- **ETA range.** A distance and speed ETA shows ±`range_min` (13 min, `config/dashboard.yaml`).
  It held for 50 of the 66 ETAs up to 2 hours out (76 %). Over all 70 ETAs, 4 of them with no
  range, that is 71 %.
  A model ETA shows no range and says it has no live accuracy yet. An ETA more than 2 hours out
  shows no range either.
- **Crew ETA.** It is shown greyed as "already passed" when it is not after the run time.
- **Nobody heading in.** The page says so and gives the last run time. "Show an earlier run"
  replays a stored run (`?run=`), labelled "Replay of ..., not live".
- **Known arrivals.** Arrival charts leave out the visits whose vessel was already inside when
  its data starts (`known_arrival` false). Their arrival time is only the first message.
- **Times** are Danish (Europe/Copenhagen). The header says so once.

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
at 1440, 768 and 375 px with no horizontal scroll, and forces the stale, empty, replay, API down
and no data states. It also walks the Now page by keyboard and saves screenshots.

## Where the data comes from

- **Vessel profiles.** The daily `vessel-profiles` CronJob (`spark/jobs/build_vessel_profiles.py`)
  writes Cassandra `vessel_profiles`.
- **Data and accuracy figures.** The daily `dashboard-stats` CronJob
  (`spark/jobs/build_dashboard_stats.py`) writes Cassandra `dashboard_stats`.
- **Visits** come from `refresh-visits`. **Runs and live positions** come from `score-eta`.
- How to deploy and check them on school: [runbook.md](runbook.md), "The dashboard's daily jobs".
