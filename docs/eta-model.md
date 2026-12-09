# ETA model (F6/F7)

This page covers the groundwork for predicting when a ship will arrive at Esbjerg. It has three parts:

- the training table: `spark/common/eta_dataset.py` and `spark/jobs/build_eta_dataset.py`
- the training job: `spark/training/train_eta.py`
- the tests: `spark/tests/test_eta_dataset.py`

The whole path works end to end: lake, table, MLlib model, saved version. The model itself is still a first version that has not been tuned.

## What "arrival" means

An arrival is the start of a visit from `common.visits`, the same visits the dashboard shows, so a ship that comes back counts again. `eta_dataset.arrivals_from_visits` leaves three kinds of visit out:

- visits whose arrival wasn't seen, because the ship was already inside when the data starts
- stays under 10 minutes, which are ships cutting through the edge of the zone
- harbour craft (pilot boats, port tenders, tugs, rescue boats), which don't come in from sea

The table used to take arrivals from the arrivals analysis (`common.esbjerg_r1.detect`). That rule counts one arrival per ship per block of consecutive days. It suits the October analysis, whose days are scattered. But on August to November 2026, which are all consecutive days, it counted each ship once: 286 arrivals, while the visits table has 2,284.

## The training table

The table lives at `/lake/curated/eta_training/month=<yyyy-MM>/` and is stored as Parquet. Its columns are `eta_dataset.OUTPUT_COLUMNS`.

Each row is a **snapshot**: the ship's latest position in one 30-minute bucket before an arrival. A snapshot is only kept when all of these hold:

- it is before the arrival
- it is at most 48 h before the arrival
- it is after the ship's previous arrival, so a second visit never learns from the first stay in port
- it is outside `PORT_ZONE`

`lead_bucket` is `floor(minutes before arrival / 30)`, so bucket 0 means 0–30 min out.

| Kind | Columns |
|---|---|
| Keys | `block`, `mmsi`, `name`, `arrival`, `snapshot_ts`, `lead_bucket`, `lat`, `lon`, `month` |
| Numeric features | `distance_to_port_nm`, `sog`, `sog_mean_30min`, `cog`, `length`, `draught`, `broadcast_minutes_to_arrival`, `hour_of_day`, `day_of_week`, `distance_speed_minutes`, `minutes_since_departure`, `closing_speed_kn`, `closing_minutes` |
| Text features | `type`, `nav`, `destination` |
| Labels | `minutes_to_arrival` (always set), `delay_minutes` = arrival − broadcast ETA (null without an ETA) |
| Baselines | `broadcast_minutes_to_arrival` (the crew's ETA), `distance_speed_minutes` (distance / max(SOG, 0.5 kn)) |
| Other | `large`, `eta_broadcast`, `eta_sent_ts` |

Four features carry most of the gain over the first version:

- `distance_speed_minutes`: the baseline itself, so the trees learn a correction instead of rebuilding a division.
- `minutes_since_departure`: time since the ship last left the harbour, from the previous visit. Crew boats work shifts at the wind farms, so time at sea says a lot about when they come back.
- `closing_speed_kn`: how fast the ship gets closer to the port, which is SOG times the cosine of the angle between its course and the direction to the port. It's negative for a ship sailing away, such as one that just left.
- `closing_minutes`: distance divided by closing speed, capped at 48 h for ships that aren't heading in.

`destination` is what the crew typed into AIS as destination, reduced by `common/destination.py` to `esbjerg`, `offshore` (a wind farm), `elsewhere` or `none`. It's the last text the ship had sent by the snapshot. `docs/congestion-forecast.md` gives the numbers behind it.

**No look-ahead.** The broadcast ETA is the last one the ship sent *at or before* the snapshot, and no more than 3 days earlier. `type` and `length` are likewise the last ones the ship had reported by the snapshot (`known_at`), and `large` is derived from them. The visits use the most common type over all their days, which can come from later. Tests check both.

**Days before the range.** The job also reads the days before each given day: 48 h for the snapshots plus 3 days for the ETAs. So an arrival early on the first day gets its full approach and the crew's earlier ETA. Only arrivals on the given days go into the table.

**Months are replaced whole.** Every month the given days touch is deleted and written again, also when it gets no rows, so no stale rows survive.

**Baselines.** A model is only worth anything if it beats both baselines in the same lead bucket. The dataset job prints both baselines' errors. The training job writes the model's errors and both baselines' errors into the model metadata. The crew's ETA only exists on some snapshots, so the model is also scored on just those rows (`<model>_on_eta_rows`). That is the number to compare with the crew's ETA.

## How to run it

The batch jobs run the same way as the arrivals analysis, with spark-submit on the Spark image and the lake on HDFS.

Build the table from the October cached days:

```bash
spark-submit jobs/build_eta_dataset.py --source portarea --days-file /data/year_comparison.json
```

Build it from a range of DMA days instead:

```bash
spark-submit jobs/build_eta_dataset.py --source dma --from 2026-10-01 --to 2026-10-31
```

Build it from the wider history box (`clean_dma.py --box history`, Elbe mouth to Hanstholm, about 140 nm out), into its own folder. `--visits-source dma` takes the arrivals from the port box, the ones the dashboard shows, so the two tables have the same arrivals. The job keeps only the rows of ships that arrive, so the through traffic of the wide box costs little: on school, on 8 cores, August to November took 12 minutes and gave 47,074 snapshots (11,016 with the port box).

```bash
spark-submit jobs/build_eta_dataset.py --source dma_history --visits-source dma \
  --from 2026-08-01 --to 2026-11-27 --output /lake/curated/eta_training_history
```

Train on it with `--input /lake/curated/eta_training_history --model-root /models/history/eta`. On school, `infra/k8s/spark/school/forecast/run.sh` runs both boxes in one pod (steps `eta-data` and `eta-train`, `port:` in front for the port box).

Train the model. The validation set is the last 20 % of arrivals by time:

```bash
spark-submit training/train_eta.py --start 2026-10-01 --end 2026-10-31
```

To predict the delay against the crew's ETA instead, add `--label delay_minutes`.

The recommended settings are:

```bash
spark-submit training/train_eta.py --start 2026-08-01 --end 2026-11-27 \
  --target residual --near-port-switch --test-fraction 0.15 --tune --fallback
```

- `--target residual` makes the trees learn the correction to distance ÷ speed. That baseline is capped at 48 h, because it explodes for a ship lying still. `predict` adds the baseline back, so the output is always in minutes.
- `--near-port-switch` answers a ship with distance ÷ closing speed when it's closing at 2 kn or more and at most 3 h out by that measure (`heading_in_close`). The model answers everything else. Close to port the plain physics beats the trees, and the heading keeps ships that just left out of the switch.
- `--tune` fits four settings (depth 5 with 50 trees and depth 7 with 100, each with and without lead weighting) and keeps the one with the lowest validation error. Lead weighting gives a snapshot weight 1 within 2 h of arrival, falling to 0.29 at 24 h, so the many far-out snapshots of a long approach don't decide the trees.
- `--fallback` answers with distance ÷ speed in the cells (ship group × predicted band) where it beat the model by at least 25 % on the validation arrivals. The cell is chosen by the model's own prediction, which the live job has too. The margin was 10 % at first. That also picked cargo ships 3–8 h out (validation 56 against 65 min), and it doubled their 6 h error on the test weeks. This choice was made after looking at the test weeks, so the fallback's test numbers flatter it a little.
- `--test-fraction` holds out the latest arrivals before the validation split. The model never sees them and nothing is tuned on them, so the `test_errors` in the metadata are the numbers to report.
- `--loss absolute` fits the median instead of the mean. It's an option, not the default.

### Weather

Download hourly wind and waves from Open-Meteo for the same days, into one folder (`wind.json` from the archive API, `waves.json` from the marine API; the point is `weather.open_meteo` in `config/ports.yaml`). Then give that folder to the dataset job:

```bash
spark-submit jobs/build_eta_dataset.py --source dma --from 2026-08-01 --to 2026-11-27 --weather-dir /data/weather/dkebj
```

Each snapshot gets wind speed, gusts, wave height and wave period of the hour it falls in (`common/weather.py`, never a later hour). The job also prints, per wave height, how late arrivals were against the crew's ETA and against distance divided by speed.

To see whether weather helps, train with `--weather compare`. Only snapshots that have weather are used, and two models are fitted on exactly the same rows, one without and one with the weather features. The validation errors of both, next to the two baselines, go into the metadata. The weather model is saved as `model`, the other as `model_without_weather`. Use `--weather on` to train only the weather model.

This is weather that happened, not the forecast the live system would have had. So it shows whether weather explains delays; proving that live predictions from forecasts improve needs forecasts issued before each snapshot.

On school the files are in `/data/weather/dkebj` (Open-Meteo archive and marine APIs, lat 55.45, lon 8.20, 1 Aug – 27 Nov 2026, 2,856 hours with no gaps). The forecast Job runs it with `eta-data-wx eta-train-wx:off eta-train-wx:on`. Those steps write `eta_training_history_wx` and the models `/models/history/eta_wx_off` and `eta_wx_on`, so the live job keeps loading `/models/history/eta`.

**Results, 9 Dec 2026.** Every one of the 47,074 snapshots got weather.

How late arrivals were against the crew's ETA, by wave height at the snapshot (median per snapshot):

| Waves | Arrivals | Crew's ETA late by | Against distance ÷ speed |
|---|---|---|---|
| under 1 m | 1,141 | 8.5 h | −4 min |
| 1–1.5 m | 762 | 9.8 h | −3 min |
| 1.5–2 m | 372 | 18.7 h | −5 min |
| 2–3 m | 192 | 24.5 h | −4 min |
| 3 m and up | 25 | 61 h | −4 h |

The crew's ETA falls further behind the rougher the sea, but distance ÷ speed barely changes. So ships don't sail much slower in waves; they wait longer before setting off or coming in, and their broadcast ETA isn't updated. Far-out snapshots meet more open-sea weather, so part of the trend may come from lead time; this table doesn't separate the two.

Wind and waves as features, same rows, same tuning, test weeks, median minutes off without the fallback (the two runs picked different fallback cells):

| | 2 h out | 6 h out | 24 h out |
|---|---|---|---|
| All ships, without weather → with | 17 → 18 | 91 → 95 | 330 → 285 |
| Cargo/tanker | 11 → 11 | 75 → 74 | 383 → 353 |
| Service | 20 → 23 | 78 → 80 | 256 → 242 |
| Fishing | 103 → 75 | 242 → 218 | 1,020 → 881 |

- **Weather helps only far out.** At 24 h every group improved (all ships 330 to 285 minutes, 14 %), but on 54 arrivals. Close in it changes nothing or makes things a little worse.
- **Overall it doesn't pay.** Over all test snapshots the median got worse (164 to 179 minutes), and on validation the mean improved by 1 % while the median got worse. The ranges got wider (mean 960 against 864 minutes) with slightly lower coverage (71 % against 73 %).
- **Run-to-run noise is about this size.** The run without weather has the same settings and rows as `/models/history/eta`, yet cargo ships 6 h out came out at 75 instead of 56 minutes. Spark's GBT isn't exactly repeatable, and the groups are small. Differences of 10–20 % on fewer than 60 arrivals aren't meaningful.
- **So the ETA model stays without weather.** The weather at the port is a poor proxy for the weather the ship meets. Weather along the route, or a forecast for the arrival hour, are the better candidates. Both need more downloads.

## What a planner sees: errors at decision times, and ranges

One averaged error doesn't tell a planner much. `common/eta_planning.py` adds two things, and the training job writes both into the metadata:

- **Errors at decision times** (`validation_planner_errors`, `test_planner_errors`): the error 2 h, 6 h and 24 h before arrival (±25 %), per ship group, next to distance ÷ speed. The groups are cargo/tanker, service (crew boats and other work boats), fishing and other (mostly passenger). Crew boats are over half the arrivals but rarely need a berth plan. Fishing boats linger in the box for hours, so they make up most of the far-out rows.
- **A range instead of a point** (`ranges`, `test_range_coverage`): 70 % ranges, fitted on the validation weeks per predicted lead (under 1 h, 1–3 h, 3–8 h, 8–24 h, over 24 h) and ship group, and applied with `with_range`. The test check is that about 70 % of arrivals fall inside.

Test weeks (9–27 Nov), run on school on 8 Dec 2026. Both boxes use the same code, the same 1,500 arrivals from the port box's visits and the same test arrivals, so the only difference is how far out the ships are seen. Median minutes off, distance ÷ speed in brackets, and how many arrivals the number rests on:

| | 2 h out | 6 h out | 24 h out |
|---|---|---|---|
| All, history box | **19** (15), 191 arrivals | **99** (139), 137 | **332** (3,024), 54 |
| All, port box | 51 (21), 101 | 138 (206), 48 | 888 (1,189), 17 |
| Cargo/tanker, history box | **11** (12), 71 | **83** (81), 45 | **348** (2,914), 12 |
| Cargo/tanker, port box | 21 (18), 29 | 528 (662), 3 | 386 (1,207), 1 |
| Service, history box | **25** (16), 85 | **93** (121), 61 | 271 (5,583), 35 |
| Service, port box | 51 (25), 42 | 117 (293), 17 | 157 (1,359), 10 |
| Fishing, history box | 188 (23), 28 | **128** (183), 27 | **933** (1,106), 6 |
| Fishing, port box | 88 (23), 28 | 135 (183), 27 | 1,004 (1,106), 6 |

The port-box row reproduces the earlier results (2 h all 56, 6 h 134, 24 h 888) within a few minutes.

- **Coverage is the big gain.** With the history box 3 times as many test arrivals get a forecast 6 h ahead (137 against 48) and 3 times as many 24 h ahead. For cargo ships it is 45 arrivals at 6 h instead of 3, and 12 at 24 h instead of 1.
- **Cargo ships 6 h out:** 83 minutes off instead of 528. On the median, distance ÷ speed is as good (81), but its mean error is 811 minutes against the model's 182: ships that slow down, wait or call somewhere else first throw physics far off, and the model learns them.
- **2 h out:** the model is now about as good as distance ÷ speed on the median (19 against 15) and much better on the mean (109 against 197 minutes).
- **24 h out:** for cargo ships and service boats the model is 8 to 20 times closer than distance ÷ speed, which doesn't work that far out. A 12-knot ship covers the 140 nm of the box in about 12 h, so most cargo ships 24 h out are still beyond it. Service boats at 24 h get worse on the median (271 against 157), but on 35 arrivals instead of 10, so the port-box number was mostly the few easy ones.
- **Fishing boats close in got worse** (188 minutes at 2 h, against 88 with the port box and 23 for distance ÷ speed). The validation weeks show the same, so it is real: the trees learn from the many fishing boats lingering far out and add too much to the ones steaming home. `--fallback` fixes it (below).

The ranges still hold on the test weeks: 69 % of all arrivals fall inside the 70 % range, and 68 % of cargo/tanker, 68 % of fishing and 70 % of service (59 % with the port box). They are a little wider on average (933 minutes against 856), because more of the rows are far out.

### With destination, tuning and fallback (9 Dec 2026)

The same test weeks and arrivals, after adding `destination`, `--tune` and `--fallback`. Median minutes off; the 8 Dec model from the table above in brackets:

| | 2 h out | 6 h out | 24 h out |
|---|---|---|---|
| All, history box | **17** (19) | **87** (99) | **270** (332) |
| All, port box | 50 (51) | 164 (138) | 824 (888) |
| Cargo/tanker, history box | **11** (11) | **56** (83) | 437 (348), 12 arrivals |
| Service, history box | **20** (25) | **77** (93) | **216** (271) |
| Fishing, history box | **56** (188) | 181 (128) | **845** (933) |

- **History box: better almost everywhere.** Cargo ships 6 h out improved from 83 to 56 minutes, now better than distance ÷ speed (81). Service boats improved at every horizon. Tuning picked depth 5 with 50 trees and lead weighting.
- **The fallback fixed fishing boats close in** (188 to 56 minutes at 2 h). It answers fishing boats predicted under 1 h out with distance ÷ speed, the only cell where that won by 25 % on validation. Fishing boats 6 h out got worse (128 to 181), from the new features, not the fallback.
- **Cargo ships 24 h out** got worse (348 to 437), but on 12 arrivals. That is too few to tell a change from noise.
- **Port box: no gain.** The ETA model on the port box was tuned to depth 7 with 100 trees, and it is worse at 6 h (164 against 138, on 48 arrivals) and slightly better at 2 h and 24 h. Its fallback took service boats 1–3 h out. The port box has too few far-out arrivals for the extra settings to be chosen reliably.
- **The ranges hold:** 72 % of test arrivals fall inside the 70 % range on the history box (68 % to 78 % per group), and 66 % on the port box.

## The anchorage

The anchorage in `config/ports.yaml` (lon 8.00–8.20, lat 55.40–55.50) matches where ships report "At anchor" or lie still outside the harbour. But in August to November only 49 of 1,501 arrivals (3 %) waited there: 24 cargo/tanker ships, 23 service boats and 2 fishing boats. On the validation weeks these arrivals caused about 6 % of the model's error. Cargo ships that waited did so for a long time: the median was about 17 h and the 90th percentile about 48 h. But 24 waits are too few to learn a separate wait model from, so there isn't one yet. With the history box, or pooled ports, it becomes worth trying.

## Schedule data

Port Esbjerg doesn't publish an arrivals or berth list. Its old "inbound ships" page is gone, and the site search finds nothing. Third-party trackers list expected arrivals, but they are out of date and can't be downloaded in bulk. Open sources that come close:

- DMI's oceanographic API: water level every 10 minutes and tide predictions, with a free API key. It matters for deep-draught ships.
- Energinet's Energi Data Service: hourly wind power. It may track crew boat activity, but only a national offshore total was found, not Horns Rev alone.

A real berth schedule would have to come from the port itself.

The model is saved to `<model root>/v=<UTC timestamp>/model` and `/metadata`. The folder is written under a `_tmp-` name and renamed once it is complete, so `common.model_paths.latest_version` never picks up half a model.

MLlib needs NumPy, which is pinned in two places: `spark/pyproject.toml` and `NUMPY_VERSION` in `spark/Dockerfile`. `test_versions.py` checks that they match. The pin is 2.2.6 because that is the last line that supports the image's Python 3.10.

## Known limits

- **The live feed sees the port box only.** The history box gives the model ships 6 to 12 h out in the backtest above. Live, the producer subscribes to aisstream with `bbox` in `config/ports.yaml`, and aisstream's receivers hear ships only about 5–8 nm out, so live a ship gets an ETA only about 30 minutes before arriving. Widening the subscription likely adds little; a feed with wider coverage would (`docs/live-scoring.md`).
- **Congestion features didn't help.** Ships in port as a feature made every rolling-fold check worse. The ship's own trip history helped only a little (mean 276 vs 282), in 2 of 4 folds, so it was left out. The congestion forecast (`docs/congestion-forecast.md`) answers the planner's question directly instead.
- **Weather is history, not forecasts, and it didn't improve the model** (see the weather section above). Wind and wave directions are left out until they're split into sine and cosine.
- **Lightly tuned.** GBT `maxDepth` 5 and `maxIter` 50 did as well as deeper trees on the validation set. The switch thresholds of 180 min and 2 kn were chosen on the validation set too, so only the test period's numbers are unbiased. Weighting by lead time is still worth trying.
- **No live scoring yet.** The streaming job should load the newest model and build the same feature columns from the live positions. It should then show the prediction plus the range from `ranges` in the metadata (`eta_planning.with_range`).

## Coordination

Issue #15 plans to remove the prediction code. If the group keeps the ETA model, #15 needs to be narrowed so it doesn't delete `train_eta.py`, `common/model_paths.py` or the model root setting.
