# Processing and insights: port calls, weather and arrival times

Until now the lake stored positions but nothing turned them into knowledge. This step adds the
processing in the middle: from millions of position reports to one row per port call, joined to
the weather, and from there to the numbers a planner can act on. Everything runs in Spark, on the
lake, as one Kubernetes Job (`make k8s-insights`).

```
standardized AIS positions ─┐
                            ├─ jobs/port_calls.py ── curated/port_calls ─┬─ batch/port_insights.py ── curated/insights/*
Open-Meteo wind + waves ────┘   (common/visits.py)                       └─ training/train_arrival.py ── /models/arrival/v=…
   jobs/load_weather.py
```

## The steps

| Step | File | In | Out |
|---|---|---|---|
| Weather | `spark/jobs/load_weather.py` | `/lake/landing/weather/<port>/{wind,waves}.json` | `/lake/standardized/weather/port=<port>/`, one row per UTC hour |
| Port calls | `spark/jobs/port_calls.py`, rules in `spark/common/visits.py` | standardized positions + hourly weather | `/lake/curated/port_calls/port=<port>/`, one row per visit |
| Insights | `spark/batch/port_insights.py` | port calls + weather | `/lake/curated/insights/<name>/port=<port>/` |
| Arrival model | `spark/training/train_arrival.py` | port calls | `/models/arrival/v=<UTC timestamp>/` |

### How a port call is found (`common/visits.py`)

1. **Thin**: one report per ship per minute (a moving ship sends one every few seconds).
2. **Zone** of every report from `config/ports.yaml`, first match wins: berth area, anchorage,
   approach zone, outside. Point-in-polygon is a Column expression (ray casting), no Python UDF.
3. **Stopped**: speed below 0.5 kn, or status "At anchor" / "Moored".
4. **Visit**: the reports of one ship inside the port area, cut when it is outside or silent for
   more than 3 hours. Per visit: entry time and position, minutes stopped at anchor before the
   quay (stops of 30 min or more), first stop at the quay of 15 min or more (= berthing), when it
   left the quay, and when it left the area.
5. **Ship info**: the most common known name, type, length and draught per ship (DMA writes
   "Undefined" on many reports of ships whose type is known). Types become groups: `merchant`
   (Cargo, Tanker), `offshore_service` (HSC, Other: the wind farm crew and service vessels),
   `passenger`, `fishing`, `other`.
6. **ETA repair**: AIS sends the ETA without a year and DMA guesses one, often wrong (an ETA of
   24/03/2026 sent in September 2025). We keep day and time and pick the year closest to when it
   was sent.
7. **Measures** per call (minutes): `wait_min` at anchor, `approach_min` from entry to the quay,
   `eta_error_min` against the ship's own ETA, and `baseline_error_min` against a plain
   distance ÷ speed estimate made at entry.

Calls cut by the start or end of the data are flagged (`cut_at_start`, `cut_at_end`) and left out
of every statistic.

The berth area in `config/ports.yaml` was widened on 30 Nov from where cargo, tanker and service
ships actually stood still in the DMA data: the old box missed the quays east of 8.46 E
(Østhavn) and west of 8.42 E.

## Results, September 2025

Data: DMA daily files 1–30 Sept 2025 cut to the Esbjerg box (13.6 million reports, 10.2 million
after cleaning; 26 Sept is missing because `clean_dma.py` failed on it locally), Open-Meteo hourly
wind and waves. 752 visits, of which 166 merchant and 197 offshore service ships reached the quay.
Run locally with the same code that runs on the cluster.

### 1. The ETA ships send is not good enough to plan with

Held-out test: the last 25 % of arrivals (21–30 Sept, 89 ships), ETA made at the moment the ship
entered the port area, about 1.5–2 hours before the quay.

| Estimate | Typical error (median) | Within 30 min | Within 60 min |
|---|---|---|---|
| The ship's own ETA (what the port uses today) | 98 min | 29 % | 41 % |
| Distance ÷ speed (physics only) | 19 min | 70 % | 98 % |
| **Calibrated: distance ÷ speed + learned slowdown** | **10 min** | **93 %** | **98 %** |
| MLlib gradient-boosted trees (challenger) | 12 min | 76 % | 91 % |

The calibrated estimate is the production one. It adds the median extra minutes that ships of the
same group needed in the same sea state in the training weeks: ships slow down for the pilot and
the harbour channel, and more in rough sea. The MLlib model learns the same correction from more
features but, with a few hundred arrivals, learns the training ships rather than the rule. The
training job keeps fitting both, so the comparison is repeated as the history grows.

### 2. Waves make ships slower to reach the quay

Learned slowdown on top of distance ÷ speed (median, minutes, training weeks):

| Ship group | Waves 0–1 m | 1–1.5 m | 1.5–2 m | 2 m + |
|---|---|---|---|---|
| Merchant (cargo, tanker) | +33 | +34 | +40 | +49 |
| Offshore service | +9 | +12 | +13 | +16 |
| Other | +25 | +27 | +29 | (too few) |

Time from entering the port area to the quay, merchant ships, worst waves met on the way:
median 96 min below 1 m, 113 min at 1–1.5 m, 128–129 min at 1.5–3 m.

### 3. Waiting at anchor was rare in September

Only 3 merchant arrivals waited at anchor before the quay (under 5 % in every weather bucket), so
September says little about queues. The `waited_pct` and wait length per weather bucket are
already computed, so more months fill this in without new code.

### 4. Wind farm boats stay in port in rough sea: a 48-hour outlook from the wave forecast

About 28 offshore service vessels are in port on a normal day. The share that sails out in
daylight, by the day's highest daylight wave:

| Daylight waves | Days | Vessels sailing per day | Share that sails |
|---|---|---|---|
| below 1 m | 10 | 3.4 | 13–19 % |
| 1–1.5 m | 4 | 5.8 | 20 % |
| 1.5–2 m | 6 | 3.5 | 12 % |
| 2–3 m | 4 | 2.0 | 7 % |
| 3 m + | 3 | 1.7 | 5 % |

Above 2 m, three to four times fewer service vessels go out. Because the input is the wave
height, the 48-hour marine forecast turns this into an outlook of busy and quiet days for crews,
pilots and the quays used by these boats. This is the part that is not limited by ships being
visible only about 2 hours before they arrive.

## Running it

Locally (Java 21, PySpark 4.2), with a lake folder on disk:

```bash
cd spark
export TZ=UTC PYTHONPATH=. HDFS_URI=file:// LAKE_ROOT=$HOME/lake
python3 jobs/load_weather.py                     # needs $LAKE_ROOT/landing/weather/dkebj/*.json
python3 jobs/port_calls.py --from 2025-09-01 --to 2025-09-30
python3 batch/port_insights.py
python3 training/train_arrival.py
```

On the school cluster (the image must contain these files: rebuild and push it first,
`make spark-push`, and set the new tag in `infra/k8s/spark/school/image/kustomization.yaml`):

```bash
scripts/download_weather.sh 2025-09-01                           # data/weather/dkebj/*.json
infra/k8s/spark/school/put-weather.sh data/weather/dkebj         # into /lake/landing/weather
make k8s-insights FROM=2026-10-01 TO=2026-10-07                  # days clean-dma has cleaned
make k8s-dma-cleanup                                             # after it has finished
```

## Not done yet

- **Live**: the live job still uses the placeholder predictor. Next step: apply the slowdown
  table to ships in the approach zone (ETA = now + distance ÷ speed + slowdown) and write the
  ships waiting at anchor right now to Redis.
- **More months**: one month gives about 350 usable arrivals. The school lake has 1–7 Oct 2026
  and the recorder adds every live day; more history makes the waiting statistics usable and may
  let the MLlib challenger win.
- **Cassandra**: the insights are Parquet in the curated zone, read by the analysis page. Sending
  them through Kafka to the existing `weather_delay_by_port` and `eval_metrics_by_port_day` tables
  is the next step for the dashboard.

Weather data by Open-Meteo.com (CC BY 4.0). AIS data from the Danish Maritime Authority.
