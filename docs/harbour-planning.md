# Harbour planning

Open the dashboard and select a port. The left panel always counts all vessels. The merchant checkbox affects the ETA list and historical panels. Times are UTC. The dashboard checks for changes every minute.

## What the numbers mean

- `GET /planning?port=dkebj` reads one published scoring run. For live service the run and its latest AIS timestamp must be at most 30 minutes old. The calculation drops expired positions and counts unique MMSIs with `in_port` status. Missing inputs, an empty observation set or a mismatch with the published forecast count pauses the projection.
- Sample mode replays the original scoring instant. It uses an illustrative 60-vessel limit. The live default is unset unless the port has a `vessel_limit` in `config/ports.yaml`. The limit must describe the entire scoring zone, including service craft. The dashboard remembers overrides per browser, port and source. An alert appears in the open dashboard at or above the configured percentage (default 90%) now or at a forecast horizon. A failed refresh pauses alerts. No messages leave the browser.
- Spaces left means the selected limit less observed vessels. Physical berth assignments require surveyed quay geometry, vessel compatibility, reservations and usable lengths. No free berth inventory is inferred from AIS.
- At each horizon h the baseline weights present ships by sum(max(stay - h, 0)) / sum(stay). This estimates remaining time when sampling a random moment during a visit. For each distinct inbound ship due by h it adds the fraction of complete historical stays longer than h minus time to ETA. Only complete calls ending by the snapshot and starting in the preceding 120 days contribute. A lack of completed visits produces unavailable future estimates. The no-departures scenario shows how much the result depends on turnover.
- This is a conditional occupancy estimate using known ETAs, not a calibrated congestion probability. Missing distant vessels, AIS silence and changes in vessel mix can bias it. Validate against later snapshots before operational use.
- `GET /planning/accuracy?port=dkebj` examines up to 20 recent complete calls in 120 days. Match the same port and MMSI to the latest published run 30 to 60 minutes before actual arrival, with recent AIS. Use each prediction once. Report coverage, mean absolute error and signed bias in minutes. Positive bias means predicted arrival was later than observed. Results cache for 15 minutes per API process. No matches means no error metric.

## Health and geometry

The API exposes the store, scoring time, newest AIS timestamp and latest recorded arrival in the window. An arrival older than seven days gets a history warning. This measures the last recorded event, not continuous data coverage.

For upstream checks, publish stdout from `GAP=60 infra/k8s/health.sh` to a report file on a trusted collector every five minutes. Keep the report on failed checks too. Write a temporary file then rename it after collection. Mount the directory read-only into the API and set `PIPELINE_HEALTH_REPORT` to the file path. No Kubernetes credentials are required by the API. Reports expire after 15 minutes. Only aggregate verdicts and the timestamp are returned. Without this input upstream health is unknown.

Esbjerg's eight published [sea limit points](https://portesbjerg.dk/downloads/Ordensreglement-for-Esbjerg-Havn_2023-03-28-113717_mlac.pdf#page=2) are converted from WGS84 degrees and decimal minutes to longitude and latitude. The line remains open. Compare it with the solid vessel counting rectangle. The map omits the approximate approach, anchorage and berth polygons. For berth locations consult the [2026 quay plan](https://portesbjerg.dk/downloads/Pullertplan-2026-UTM-Oversigt-Pullertplan.pdf). The API checks closure, area and coordinates, then reports stationary in-port observations outside the berth polygon. A stopped ship alone cannot establish berth occupancy. Keep `placeholder: true` until the port confirms the geometry. Changing the training geofence requires a separate data rebuild and model review.

## Verification

Run `uv run pytest` in `services/api`. In `services/dashboard`, run `npm test`, `npm run test:browser` with Chrome installed, and `npm run build`.

## Live school mode for the local planner

Set KUBECONFIG to the team configuration outside the repository and connect to the university VPN or Wi-Fi. In services/api run `uv run uvicorn api.school:app --host 127.0.0.1 --port 8000`. Run `npm run dev -- --host 127.0.0.1` in services/dashboard. Use one API worker. The API manages a loopback-only kubectl port forward on 19043 in bd-gr-05-context and retries on disconnect. It only issues Cassandra reads. Pod readiness is checked every 90 seconds and does not prove that records are flowing. The live view never loads fixtures.

The dashboard polls each minute. Vessel positions and model ETAs expire after 30 minutes. Forecast runs are scheduled every 15 minutes and take additional time to publish. The last 24 hours of scoring runs give a lower bound on observed time inside. Gaps over 30 minutes or missing vessels reset the interval. Model accuracy compares forecasts made 30 to 60 minutes ahead to observed outside-to-inside transitions. These transitions approximate arrivals at the scoring boundary.

[PortLocals / AISHub](https://portlocals.com/dk/esbjerg/verwacht?hl=en) supplies the public Esbjerg schedule every two minutes. Its first fetch covers roughly 12 hours. The dashboard shows up to 24 hours of events. Seven days of events and pre-arrival crew reports are retained locally in HARBOUR_DB (default data/esbjerg.sqlite3). Crew ETA error compares by IMO with the last estimate seen 30 to 60 minutes before arrival. The public page can change or be unavailable. Reject reports older than 10 minutes. No page content supplies vessel coordinates. Public and model ETAs are labelled separately and names are used to avoid counting the same inbound ship twice in planning. Historical DMA calls still provide the stay distribution: per vessel type where a type has at least 20 stays, with stays still running when the data ends counted as at least that long (Kaplan-Meier). In-port vessels of a type with no stay history, such as Class B leisure boats, are assumed to stay. ETA accuracy only counts calls that a scoring run came before. No source establishes free berths or guarantees navigational accuracy.

On Windows, after running `uv sync --frozen` in `services/api` and `npm ci` in `services/dashboard`, set `KUBECONFIG` and run [the live launcher](../scripts/start-harbour-planner.cmd). It checks the school mode flag before opening the dashboard.
