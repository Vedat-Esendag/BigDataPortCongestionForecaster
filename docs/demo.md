# Demo commands

How to show the dashboard in the oral exam (13 to 15 Jan 2027). Short version: forward one port from school, open one address.

## What the script does

`scripts/demo_forward.sh` keeps a `kubectl port-forward` to school open and starts it again when it drops (a VPN blink, a pod restart).

- It checks first: the kubectl context exists, the target exists (`svc/dashboard` by default), and the local port is free. For the dashboard case it also checks that the `api` and `dashboard` deployments have a ready pod. If the school API server does not answer (timeout or connection error), it says "is the VPN on?". If something is missing, it names it.
- Every 15 seconds it asks the dashboard page for an answer. After 3 failures in a row it restarts the forward.
- It runs only `kubectl config get-contexts`, `kubectl get` and `kubectl port-forward`. It never changes the cluster and never switches your kubectl context.
- It does not fix a broken pod, the VPN or the browser. After a restart, reload the browser page.
- Stop it with Ctrl+C.

### How kubectl gets the context

Do one of these in every terminal, from the repo root:

- `export KUBECONFIG=$PWD/infra/k8s/cluster/kubeconfig.yaml`. The file is not in git (`.gitignore:5`); it comes from the team.
- Or run `bash`, then `source infra/k8s/cluster/env.sh`. It needs bash, not zsh: it uses `BASH_SOURCE` (`infra/k8s/cluster/env.sh:6`) and exports `KUBECONFIG` (`:15`).

## Case (a): the dashboard is on school

M2 has been live on school since 19 Dec 2026. One forward to `svc/dashboard` serves the page and the API.

```bash
scripts/demo_forward.sh
# or, without the script:
kubectl --context bd-gr-05-context -n bd-gr-05 port-forward svc/dashboard 8080:8080
```

Then open http://localhost:8080/#/now in a private browser window.

**The link to show ships:** http://localhost:8080/#/now?run=2026-12-15T17:15:00Z

It replays the run of Tue 15 Dec 18:15: 57 ships, 3 of them coming in and 1 of those late. The run is in the address, so a reload keeps it. School still had this run on 28 Dec 2026, and the tables have no expiry date.

The link needs the new Now page. School has run it since 28 Dec 2026, 17:45 UTC, and the version with less text (build `2a4d12e`) since 30 Dec 2026, 01:04 UTC. If school's dashboard fails but its API still answers, run the page on the laptop with school's API:

```bash
# 1: school's API on local port 8000
TARGET=svc/api LPORT=8000 RPORT=8000 HEALTH=http://127.0.0.1:8000/health scripts/demo_forward.sh
# 2: the new page, from a checkout that has it; Vite passes /api on to port 8000
cd services/dashboard && npm run dev
```

Then open the same run on port 5173: http://localhost:5173/#/now?run=2026-12-15T17:15:00Z

Without the VPN, use B2.

The port is 8080 on both sides (`services/dashboard/nginx.conf:3`, `infra/k8s/apps/dashboard/service.yaml:12`). nginx passes `/api/` on to the API (`services/dashboard/nginx.conf:18-22`).

## Case (b): fallback if M2 cannot be used on school

Run the API and the dashboard on the laptop, from a checkout that has the new Now page: `main` once pull request 140 is merged, until then the branch `feat/now-e`. The old page has no address for a run. You need `uv` and Node with `npm`. Run `npm ci` once at home the day before.

### B1: school's Cassandra through a forward (needs the VPN)

Three terminals:

```bash
# 1: tunnel to school's Cassandra. Never curl or nc this port.
TARGET=svc/cassandra LPORT=19042 RPORT=9042 HEALTH=none scripts/demo_forward.sh
# 2: the API on the laptop, reading school's Cassandra
cd services/api && VISITS_SOURCE=cassandra CASSANDRA_CONTACT_POINTS=127.0.0.1 CASSANDRA_PORT=19042 uv run uvicorn api.main:app --port 8000
# 3: the dashboard; Vite passes /api on to port 8000
cd services/dashboard && npm run dev
```

Open http://localhost:5173/#/now.

- The API reads these variables in `services/api/src/api/settings.py:33` and `:52-54`. The Vite proxy is in `services/dashboard/vite.config.ts:10-18`.
- Cassandra is on local port 19042, not 9042, so it cannot clash with a local Cassandra.
- Data page: the 2 M2 tables have been on school since 19 Dec 2026, so it should read them. On a school without them it shows "database is unavailable" (`services/dashboard/src/useApi.ts:47`).
- Not tested here: the API driver may try the pod's own address after it connects through the forward. If the API fails with "NoHostAvailable", use B2.

### B2: saved files, no VPN

Two terminals. The fixtures are outside git: saved files under `~/milestones` on Vedat's laptop, or the USB copy.

```bash
# 1: the API on the laptop, reading the saved files
D=~/milestones/M2/build/fixtures/dev   # the saved files, outside git
cd services/api && VISITS_SOURCE=fixture VISITS_FIXTURE=$D/visits.json FORECAST_FIXTURE=$D/forecast.json DASHBOARD_FIXTURE=$D/dashboard.json uv run uvicorn api.main:app --port 8000
# 2: the dashboard; Vite passes /api on to port 8000
cd services/dashboard && npm run dev
```

Open http://localhost:5173/?now=2026-12-16T00:20:00Z#/now

To see the same ships as with the link of case (a), press "3, 18:15, 15 Dec" at the top, or open
http://localhost:5173/?now=2026-12-16T00:20:00Z#/now?run=2026-12-15T17:15:00Z

- `?now=` sets the page clock only in a development build (`services/dashboard/src/time.ts:96-104`). It must come before the `#`.
- Say: "This is the same code on data saved from school on 16 Dec; the clock is set to that night."

## Before the demo

- Open all four pages once (Now, History, Vessels, Data), so their code is loaded.
- After a restart of the forward, reload the browser page.
- If the room blocks the VPN, use a phone hotspot and run the VPN over it. Try this once at home first.
- If there is no internet at all, show the video.

## No live ships on the exam days

aisstream.io, the live AIS source, shuts down on 31 Dec 2026 (its own notice). On school the last
position came on 23 Dec 2026 at 07:56 UTC (checked on 28 Dec). So on the exam days the Now page has
no live ships. It then says "No new positions since Wed 23 Dec 08:56", and that the list and the map
are empty. That is right, not a fault. If the ETA job has stopped, so that its last run is over 30
minutes old, the page says "The last ETA run was at ..." instead, also when that run saw no ships.

Show a stored run instead:

1. **Open the link of case (a).** It opens any stored run, however old, and says "Replay of Tue 15 Dec
   18:15, not live." "Back to live" returns to the live page. For a run that is not stored the page
   says "No run is stored at ...".
2. **Don't count on the run buttons.** The page finds the runs with a ship coming in among the newest
   2000 runs, about 21 days. On school the last one was on 23 Dec 2026 at 05:45 UTC. Unless ships
   come back, the buttons are gone from about 13 Jan 2027, 03:30 UTC, and only "Latest" is left.

If the VPN fails, use B2: the same page on the runs saved from school (14 to 16 Dec), with the clock
set back.
