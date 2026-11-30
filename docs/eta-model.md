# ETA model (F6/F7)

This page covers the groundwork for predicting when a ship will arrive at Esbjerg. It has three parts:

- the training table: `spark/common/eta_dataset.py` and `spark/jobs/build_eta_dataset.py`
- the training job: `spark/training/train_eta.py`
- the tests: `spark/tests/test_eta_dataset.py`

The whole path works end to end: lake, table, MLlib model, saved version. The model itself is still a first version that has not been tuned.

## What "arrival" means

Arrivals come from the same rules as the arrivals analysis (`common.esbjerg_r1.detect`). An arrival is the first time a Class A ship enters `PORT_ZONE` in a block. That means the analysis and the model count the same events.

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
| Numeric features | `distance_to_port_nm`, `sog`, `sog_mean_30min`, `cog`, `length`, `draught`, `broadcast_minutes_to_arrival`, `hour_of_day`, `day_of_week` |
| Text features | `type`, `nav` |
| Labels | `minutes_to_arrival` (always set), `delay_minutes` = arrival − broadcast ETA (null without an ETA) |
| Baselines | `broadcast_minutes_to_arrival` (the crew's ETA), `distance_speed_minutes` (distance / max(SOG, 0.5 kn)) |
| Other | `large`, `eta_broadcast`, `eta_sent_ts` |

**No look-ahead.** The broadcast ETA is the last one the ship sent *at or before* the snapshot, and no more than 3 days earlier. A test checks that a later ETA is never used.

**Baselines.** A model is only worth anything if it beats both baselines in the same lead bucket. The dataset job prints both baselines' errors. The training job writes the model's errors and both baselines' errors into the model metadata.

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

The model is saved to `<model root>/v=<UTC timestamp>/model` and `/metadata`. The folder is written under a `_tmp-` name and renamed once it is complete, so `common.model_paths.latest_version` never picks up half a model.

MLlib needs NumPy, which is pinned in two places: `spark/pyproject.toml` and `NUMPY_VERSION` in `spark/Dockerfile`. `test_versions.py` checks that they match. The pin is 2.2.6 because that is the last line that supports the image's Python 3.10.

## Known limits

- **Short lead times on DMA data.** The DMA loader keeps only rows inside the `ports.yaml` bbox, so most snapshots are 1–2 h out. Only ships waiting at the anchorage reach longer. Predicting further ahead needs a wider loader box (#10). The October `portarea` caches have the same limit.
- **No congestion or weather features yet.**
  - TODO(F7): queue length at the snapshot time (ships in or waiting at the port), from the arrivals analysis.
  - TODO(F7): wind from DMI (station 06080, Esbjerg Lufthavn).
- **Not tuned.** The current settings are GBT `maxDepth` 5, `maxIter` 50. They still need tuning on the validation set, and weighting by lead time is worth trying.
- **No live scoring yet.** The streaming job should load the newest model and build the same feature columns from the live positions. It should then show the prediction plus `residual_window_min`, which is the 70 % range from `thresholds.yaml`.

## Coordination

Issue #15 plans to remove the prediction code. If the group keeps the ETA model, #15 needs to be narrowed so it doesn't delete `train_eta.py`, `common/model_paths.py` or the model root setting.
