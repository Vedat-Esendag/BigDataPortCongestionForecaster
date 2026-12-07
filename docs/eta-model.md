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
| Text features | `type`, `nav` |
| Labels | `minutes_to_arrival` (always set), `delay_minutes` = arrival − broadcast ETA (null without an ETA) |
| Baselines | `broadcast_minutes_to_arrival` (the crew's ETA), `distance_speed_minutes` (distance / max(SOG, 0.5 kn)) |
| Other | `large`, `eta_broadcast`, `eta_sent_ts` |

Four features carry most of the gain over the first version:

- `distance_speed_minutes`: the baseline itself, so the trees learn a correction instead of rebuilding a division.
- `minutes_since_departure`: time since the ship last left the harbour, from the previous visit. Crew boats work shifts at the wind farms, so time at sea says a lot about when they come back.
- `closing_speed_kn`: how fast the ship gets closer to the port, which is SOG times the cosine of the angle between its course and the direction to the port. It's negative for a ship sailing away, such as one that just left.
- `closing_minutes`: distance divided by closing speed, capped at 48 h for ships that aren't heading in.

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

Train the model. The validation set is the last 20 % of arrivals by time:

```bash
spark-submit training/train_eta.py --start 2026-10-01 --end 2026-10-31
```

To predict the delay against the crew's ETA instead, add `--label delay_minutes`.

The recommended settings are:

```bash
spark-submit training/train_eta.py --start 2026-08-01 --end 2026-11-27 \
  --target residual --near-port-switch --test-fraction 0.15
```

- `--target residual` makes the trees learn the correction to distance ÷ speed. That baseline is capped at 48 h, because it explodes for a ship lying still. `predict` adds the baseline back, so the output is always in minutes.
- `--near-port-switch` answers a ship with distance ÷ closing speed when it's closing at 2 kn or more and at most 3 h out by that measure (`heading_in_close`). The model answers everything else. Close to port the plain physics beats the trees, and the heading keeps ships that just left out of the switch.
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

## What a planner sees: errors at decision times, and ranges

One averaged error doesn't tell a planner much. `common/eta_planning.py` adds two things, and the training job writes both into the metadata:

- **Errors at decision times** (`validation_planner_errors`, `test_planner_errors`): the error 2 h, 6 h and 24 h before arrival (±25 %), per ship group, next to distance ÷ speed. The groups are cargo/tanker, service (crew boats and other work boats), fishing and other (mostly passenger). Crew boats are over half the arrivals but rarely need a berth plan. Fishing boats linger in the box for hours, so they make up most of the far-out rows.
- **A range instead of a point** (`ranges`, `test_range_coverage`): 70 % ranges, fitted on the validation weeks per predicted lead (under 1 h, 1–3 h, 3–8 h, 8–24 h, over 24 h) and ship group, and applied with `with_range`. The test check is that about 70 % of arrivals fall inside.

Test weeks (9–27 Nov), minutes off. The model's median is shown first, with distance ÷ speed in brackets:

| | 2 h out | 6 h out | 24 h out |
|---|---|---|---|
| All | 56 (21) | **134** (206) | **888** (1,189) |
| Cargo/tanker | 21 (18) | 529 (662), 3 arrivals | 386 (1,207), 1 arrival |
| Service | 61 (25) | **117** (293) | **157** (1,359) |
| Fishing | 88 (23) | **133** (183) | 1,004 (1,106) |

- From 6 h out, the model beats physics clearly.
- At 2 h, distance ÷ speed is still better, even after the switch point moved from 2 h to 3 h. The move was chosen on the validation weeks, and on the test weeks it lowered the 2 h median from 81 to 56 minutes.
- For cargo ships, 6 h and 24 h rest on 3 and 1 arrivals, because the box sees them too late. More lead time needs the history box.

The ranges hold up on the test weeks: 70 % of all arrivals fall inside the 70 % range, as do 76 % of cargo/tanker and 73 % of fishing. Service boats are the exception at 59 %, because their ranges close in are only minutes wide.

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

- **Short lead times for ships from far away.** The DMA loader keeps only rows inside the `ports.yaml` bbox, so a cargo ship is mostly first seen 1–2 h out. Crew boats working inside the box, and ships at the anchorage, reach further. The wider history box (`clean_dma.py --box history`, then `--source dma_history`) fixes this. In a one-day test it gave 13 of 15 arrivals snapshots more than 2 h out, up to 19 h. Remember that the live feed itself is estimated to see only 3–5 h out.
- **Congestion features didn't help.** Ships in port as a feature made every rolling-fold check worse. The ship's own trip history helped only a little (mean 276 vs 282), in 2 of 4 folds, so it was left out. The congestion forecast (`docs/congestion-forecast.md`) answers the planner's question directly instead.
- **Weather is history, not forecasts.** See the weather section above. Wind and wave directions are left out until they're split into sine and cosine.
- **Lightly tuned.** GBT `maxDepth` 5 and `maxIter` 50 did as well as deeper trees on the validation set. The switch thresholds of 180 min and 2 kn were chosen on the validation set too, so only the test period's numbers are unbiased. Weighting by lead time is still worth trying.
- **No live scoring yet.** The streaming job should load the newest model and build the same feature columns from the live positions. It should then show the prediction plus the range from `ranges` in the metadata (`eta_planning.with_range`).

## Coordination

Issue #15 plans to remove the prediction code. If the group keeps the ETA model, #15 needs to be narrowed so it doesn't delete `train_eta.py`, `common/model_paths.py` or the model root setting.
