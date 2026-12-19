# Weather and the ETA model (M3)

Checked on 16 Dec 2026. Short answer: the four weather columns do not make the ETA model better, so the model that runs has no weather in it. Weather does not explain lateness against the crew ETA either. What it does change is how many ships arrive.

## The weather data

- Hourly wind (Open-Meteo archive API) and waves (Open-Meteo marine API), 1 Aug to 27 Nov 2026, 2,856 hours, for **one lookup point at the port**: `weather.open_meteo` in `config/ports.yaml` (55.45 N, 8.20 E). It is not the weather where the ship is.
- It is weather that happened, not a forecast.
- `jobs/build_eta_dataset.py --weather-dir` joins it to the ETA snapshots (`common/weather.py`): each snapshot gets the hour that started at or before it, never a later one. The table with weather on school is `/lake/curated/eta_training_history_wx`: 47,074 snapshots, 1,500 arrivals, 273 ships, the same rows as the table the live model was trained on, all four weather values filled.
- Used as features: wind speed and gusts (kn), wave height (m), wave period (s). Directions are not used.

## Does weather help the model?

`spark/training/weather_experiment.py` (`make eta-weather`) fits three models per fold on the same training rows and scores them on the same rows, with the live model's tree setting:

- **without**: the live model's features
- **with**: the same plus the four weather columns
- **placebo**: the same plus the four columns taken 7 days later in the weather files, so real weather of the wrong week

Splits are by arrival time, as everywhere (`config/eta_eval.yaml`). Errors are absolute minutes; intervals are 95 % and resample ships; the difference between two models is paired (the same resampled ships for both).

The rule, fixed before the first run: weather helps only if (1) the validation mean error is more than 1 % lower, (2) the 95 % interval of that difference lies below 0, (3) it is also lower on the test split and in at least 2 of the 3 backtest folds, and (4) it beats the placebo on validation.

The model alone, all leads together (mean absolute error, minutes):

| Fold | Snapshots / arrivals / ships | Without | With weather | Placebo | With minus without [95 %] | Relative |
|---|---|---|---|---|---|---|
| Validation, 16 Oct to 8 Nov | 8,066 / 255 / 102 | 356.1 | 355.4 | 367.1 | -0.7 [-16.2, +14.1] | -0.2% |
| Test, 9 to 27 Nov | 6,298 / 230 / 79 | 327.0 | 338.2 | 374.0 | +11.2 [-12.7, +34.3] | +3.4% |
| Backtest, September | 12,051 / 374 / 121 | 410.3 | 412.1 | 421.0 | +1.8 [-24.8, +26.1] | +0.4% |
| Backtest, 1 Oct to 8 Nov | 13,150 / 417 / 144 | 345.5 | 356.2 | 353.0 | +10.7 [-1.6, +24.3] | +3.1% |

Checks passed: 1 of 4 (only the placebo check). Weather changes the validation error by -0.2%, inside an interval about 15 minutes wide on each side, and it is worse on the test split and in both earlier backtest folds. The hybrid answer that runs live gives the same result (-0.4% on validation, 1 of 4).

By lead band on validation (median absolute error, minutes, model alone):

| Band (true lead) | Snapshots / arrivals / ships | Without [95 %] | With weather [95 %] | With minus without [95 %] |
|---|---|---|---|---|
| 0-30 min | 254 / 254 / 101 | 11 [9, 16] | 18 [13, 28] | +7.4 [+3.1, +15.0] |
| 30 min-1 h | 252 / 252 / 100 | 12 [9, 19] | 19 [14, 26] | +6.3 [+2.8, +10.3] |
| 1-3 h | 886 / 236 / 99 | 23 [16, 34] | 25 [19, 36] | +1.9 [-3.1, +6.4] |
| 3-6 h | 1,048 / 209 / 96 | 66 [54, 81] | 69 [52, 85] | +2.2 [-9.1, +13.1] |
| 6-12 h | 1,544 / 178 / 80 | 119 [94, 189] | 117 [100, 163] | -2.8 [-37.3, +13.5] |
| 12-24 h | 1,648 / 99 / 51 | 345 [271, 453] | 371 [268, 499] | +26.8 [-26.2, +94.1] |
| 24 h+ | 2,434 / 85 / 37 | 522 [386, 743] | 535 [412, 742] | +12.9 [-66.1, +71.4] |
| all | 8,066 / 255 / 102 | 178 [125, 245] | 177 [130, 246] | -0.5 [-16.8, +19.7] |

Under 1 h the weather model is a little worse; that never reaches the user, because distance / speed answers there. From 1 h out every interval includes 0.

How big is noise here? The same setting on the same rows gave 359.2 min before the fit order was fixed (#95) and gives 356.1 min now: 3.1 min from row order alone, against 0.7 min from weather. And across the 8 settings of the selection stage, weather lowers the validation error in 4 and raises it in 4.

So: no weather in the model. The `weather` feature group in `config/eta_eval.yaml` and `train_eta.py --weather on` stay, and the experiment can be run again when there is more data:

```bash
make eta-weather ETA_INPUT=<table with weather> ETA_WEATHER_DIR=<folder with wind.json, waves.json> ETA_WEATHER_OUT=<folder>
```

It writes `weather_experiment.json` (every number), `bands.csv`, `differences.csv` and `weather_experiment.md`. Two runs give the same numbers (largest difference 1.3e-12 min).

## Weather and lateness against the crew ETA

`spark/jobs/weather_delay.py` (`make weather-delay`) answers the question of the old `analytics_weather_delay` stub: how much later than the crew ETA do ships arrive when wind or waves are high?

- One row per arrival: the snapshot nearest harbour entry that has a crew ETA, with that hour's weather. Crew ETAs more than 72 h from the snapshot time are left out (left over from another voyage or mistyped). 1,138 of 1,500 arrivals remain, 420 of them merchant (Cargo, Tanker or Passenger, 50 m or longer).

The merchant rule in this file is the weather job's own copy in `spark/jobs/weather_delay.py` (Cargo, Tanker or Passenger, 50 m or longer), without the 9 hand overrides in `config/dashboard.yaml`. With the shared rule the merchant arrivals would be 384, not 420, and 3.3 instead of 3.8 per 24 h at 0-1 m waves (checked 19 Dec 2026). The conclusions do not change.

- Delay = arrival in the harbour zone minus crew ETA, minutes. Negative: before the crew ETA.
- Buckets: wind speed on the Beaufort steps (kn), wave height (m). A bucket under 30 arrivals is marked `small_n`.

All vessels:

| Wind speed | Arrivals | Ships | Mean | Median | p90 |
|---|---|---|---|---|---|
| 0-11 kn | 327 | 121 | +117 | -45 | +588 |
| 11-17 kn | 465 | 157 | +165 | -42 | +702 |
| 17-22 kn | 253 | 101 | +143 | -54 | +293 |
| 22-28 kn | 73 | 51 | +62 | -53 | +109 |
| 28-34 kn (small) | 17 | 15 | +156 | -46 | +72 |
| 34+ kn (small) | 3 | 3 | -61 | -67 | +27 |
| all | 1,138 | 240 | +139 | -48 | +589 |

| Wave height | Arrivals | Ships | Mean | Median | p90 |
|---|---|---|---|---|---|
| 0-1 m | 617 | 170 | +172 | -42 | +695 |
| 1-1.5 m | 304 | 106 | +130 | -52 | +531 |
| 1.5-2 m | 142 | 79 | +42 | -55 | +111 |
| 2-3 m | 63 | 44 | +58 | -48 | +88 |
| 3+ m (small) | 12 | 11 | +284 | -30 | +76 |
| all | 1,138 | 240 | +139 | -48 | +589 |

Merchant ships only:

| Wind speed | Arrivals | Ships | Mean | Median | p90 |
|---|---|---|---|---|---|
| 0-11 kn | 112 | 64 | +61 | -22 | +114 |
| 11-17 kn | 159 | 86 | +106 | -15 | +354 |
| 17-22 kn | 103 | 52 | +35 | -52 | +89 |
| 22-28 kn | 38 | 26 | +9 | -53 | +77 |
| 28-34 kn (small) | 7 | 6 | -4 | -46 | +72 |
| 34+ kn (small) | 1 | 1 | +51 | +51 | +51 |
| all | 420 | 147 | +66 | -40 | +117 |

| Wave height | Arrivals | Ships | Mean | Median | p90 |
|---|---|---|---|---|---|
| 0-1 m | 202 | 93 | +53 | -22 | +144 |
| 1-1.5 m | 100 | 55 | +118 | -41 | +99 |
| 1.5-2 m | 77 | 47 | +5 | -51 | +113 |
| 2-3 m | 35 | 22 | +136 | -48 | +532 |
| 3+ m (small) | 6 | 6 | +7 | +2 | +73 |
| all | 420 | 147 | +66 | -40 | +117 |

The median does not rise with wind or waves, for all vessels or for merchant ships: ships reach the harbour zone some 40 to 55 minutes before the crew ETA in calm and in rough weather alike (the crew ETA is often the berth or pilot time). The mean is pulled up by a few ETAs that are a day or more old. Rough weather is rare in these four months (20 arrivals at 28 kn or more, 12 with waves of 3 m or more), so the top buckets say nothing firm.

The job writes one JSON document (a text folder with one part file, `--output`, by default `/lake/curated/weather_delay`): per group (`all`, `merchant`) the wind and wave buckets with `n`, `ships`, `mean_delay_min`, `median_delay_min`, `p90_delay_min` and `small_n`, plus the rule and the weather point. Nothing reads it yet and it is not scheduled: the dashboard's stats job can load it once the dashboard work is merged. `--lead-min 180` reads the crew ETA and the weather 3 h before the arrival instead; that gives the same picture.

## What weather does change

All 1,500 arrivals by the weather of the hour they arrived in, against the hours that had that weather (harbour craft are not in the table):

| Wave height | Hours | Arrivals | Arrivals per 24 h | Merchant arrivals | Merchant per 24 h |
|---|---|---|---|---|---|
| 0-1 m | 1,318 | 845 | 15.4 | 207 | 3.8 |
| 1-1.5 m | 667 | 388 | 14.0 | 102 | 3.7 |
| 1.5-2 m | 465 | 175 | 9.0 | 79 | 4.1 |
| 2-3 m | 312 | 80 | 6.2 | 35 | 2.7 |
| 3+ m | 94 | 12 | 3.1 | 6 | 1.5 |

Fewer ships come when the sea is rough: crew boats and service vessels first, merchant ships from about 2 m. This mixes weather with the month (August was the calmest and the busiest), so it describes these four months and is not a tested cause. It is the weather insight worth showing on the dashboard.

## Limits

- One weather point at the port; reanalysis, not forecasts; four months; 273 ships; no directions.
- The crew ETA is whatever the crew typed.

Weather data by Open-Meteo.com, CC BY 4.0.
