# Congestion forecast

How many ships will arrive at Esbjerg in the next 6, 12 and 24 hours, for all ships and for large ships (the ones that need a berth plan). A planner asks this more often than "when does this one ship come", and totals are easier to predict, because the errors of single ships partly cancel out.

It has three parts:

- the tables: `spark/common/congestion.py` and `spark/jobs/build_congestion_dataset.py`
- the training and test job: `spark/training/train_congestion.py`
- the tests: `spark/tests/test_congestion.py`

## How the forecast works

For a whole hour *t*, the forecast for the next *h* hours is the sum of two parts.

1. **Ships in view.** Each ship seen outside the harbour in the half hour before *t* gets its chance of arriving within *h*. A GBT classifier per horizon gives that chance, from the ship's position, speed, heading toward the port, type, size, time since it last left and stated destination. The sum of the chances is the expected number of arrivals from these ships.
2. **Ships not in view yet.** This is the usual number of arrivals, for that hour of the day, from ships that were not in view at *t*. It is learned from the training period and scaled by how busy the last 7 days were compared with the training period. Traffic moves a lot from month to month (August averaged 15.5 arrivals a day, October 10.0). The scaling only uses arrivals already known at *t*.

**Calibration.** Before the chances are summed, an isotonic map (`fit_calibrator`) turns each raw chance into how often ships with that chance actually arrived. Spark's GBT starts every ship at 50 % and 50 small steps don't bring the ships that plainly won't arrive down to near 0: they keep about 1–2 % each. With about 30 ships in view that hardly shows. With the ~255 of the history box it added 4 ships too many to every 6 h forecast. The map is fitted on the latest 15 % of the training hours, which the classifier does not see (with the same 24 h gap as before the test period). The training job logs a calibration table (expected against arrived, per ship group and distance band) for the test hours, before and after the map, and keeps it in the metadata.

**Destination.** `common/destination.py` reduces the destination the crew typed into AIS to `esbjerg` (ESBJERG, DK EBJ, DKEBJ OWF HR3, typos), `offshore` (a wind farm without the port in the text), `elsewhere` or `none`. A ship gets the last text it had sent at or before *t*. On the history box, 98 % of arriving cargo ships and tankers and 89 % of service boats named Esbjerg in the 48 h before arriving, but only 25 % of fishing boats. Of the cargo ships and tankers in view that named Esbjerg, 80 % arrived within 24 h, against 2.4 % of all cargo ships and tankers in view.

**Tuning and weekdays.** With `--tune`, each horizon tries two tree settings (depth 5 with 50 trees, depth 7 with 100) and keeps the one with the lower Brier score on the calibration hours. The not-in-view rate can get a factor per day of the week. It is only used for a horizon when it lowers the error on the calibration hours, with rates fitted on the earlier hours.

**Ships in port.** `common/occupancy.py` forecasts how many ships will be in port at *t* + *h*. It adds two parts:

- **Still there.** Each ship in port at *t* counts with its chance of still being there at *t* + *h*, given how long it has stayed so far: S(stayed + *h*) / S(stayed). S is the share of stays of its ship group that last longer than a given time, estimated with Kaplan–Meier from the stays before the test period. A ship still in port counts as "at least this long", so the long stays aren't missed.
- **New arrivals.** Each expected arrival counts with the chance it is still in port at *t* + *h*. Its arrival time inside the window is taken as even.

The stays come from the visits (`congestion_stays`, one row per stay, written by the dataset job).

The ETA table cannot give part 1 on its own. It only holds ships that did arrive, so it says *when* but not *whether*. The classifier also sees the ships that sail past.

Arrivals are the visits of `common.visits`, filtered as the ETA table filters them, so all the counts match. They always come from the port box (`--visits-source dma`), also when the ships in view come from the history box, so both boxes are scored on the same arrivals as the dashboard.

## Tables

`/lake/curated/congestion_ships/month=…` has one row per ship in view per forecast hour, with the position features and `arrives_within_6h/12h/24h`. `/lake/curated/congestion_counts/month=…` has one row per forecast hour, with `arrivals_<h>h` and `large_arrivals_<h>h`. `/lake/curated/congestion_stays/month=…` has one row per stay in port (by month of arrival). Every month the given days touch is replaced completely.

```bash
spark-submit jobs/build_congestion_dataset.py --source dma --from 2026-08-01 --to 2026-11-27
spark-submit training/train_congestion.py --start 2026-08-01 --end 2026-11-27
```

The history box (`clean_dma.py --box history`, Elbe mouth to Hanstholm, about 140 nm out) goes to its own tables:

```bash
spark-submit jobs/build_congestion_dataset.py --source dma_history --visits-source dma \
  --from 2026-08-01 --to 2026-11-27 \
  --ships-output /lake/curated/congestion_ships_history \
  --counts-output /lake/curated/congestion_counts_history
spark-submit training/train_congestion.py --start 2026-08-01 --end 2026-11-27 \
  --ships /lake/curated/congestion_ships_history \
  --counts /lake/curated/congestion_counts_history \
  --model-root /models/history/congestion
```

On school both run in one pod with `infra/k8s/spark/school/forecast/run.sh` (steps `congestion-data` and `congestion-train`, `port:` in front for the port box). On 8 cores the history box took 7 minutes to build (2,832 forecast hours, 722,688 ships in view) and under 3 minutes to train.

The training job holds out the latest 15 % of forecast hours as the test period. Training hours whose 24 h horizon reaches into it are dropped. Per horizon, it saves `model_<h>h` and `calibrator_<h>h` with metadata holding the rates, the test errors with and without calibration, and the calibration table, under `<models>/congestion/v=<UTC time>/`.

## Results on the test period (9–27 Nov, 425 forecast hours)

Run on school on 9 Dec 2026, both boxes with the same code, arrivals and test hours, with destination and `--tune`. Mean absolute error in ships, bias (forecast minus actual) in brackets. The 8 Dec run, without destination and tuning, is in brackets after the history box. The baselines are the same for both boxes except heading-in, which is shown for the port box.

| Next | Ships | Actual (mean) | History box (8 Dec) | Port box | Hour-of-day average | Heading-in count |
|---|---|---|---|---|---|---|
| 6 h | large | 1.1 | **0.43** (−0.09) (0.46) | 0.66 (−0.06) | 0.84 (+0.35) | 0.69 (+0.17) |
| 12 h | large | 2.2 | **0.71** (−0.05) (0.73) | 1.04 (−0.15) | 1.28 (+0.69) | 1.13 (+0.42) |
| 24 h | large | 4.3 | **1.33** (−0.12) (1.46) | 1.67 (−0.16) | 2.05 (+1.37) | 1.84 (+1.01) |
| 6 h | all | 3.0 | **1.25** (−0.26) (1.28) | 1.65 (+0.30) | 1.76 (+0.18) | 1.58 (+0.11) |
| 12 h | all | 6.0 | **1.96** (−0.45) (1.99) | 2.62 (+0.56) | 2.79 (+0.37) | 2.57 (+0.01) |
| 24 h | all | 11.9 | **3.90** (−0.22) (3.91) | 4.65 (+1.21) | 4.49 (+0.79) | 4.22 (+0.21) |

What the new features and settings changed:

- **Destination and tuning.** On the history box they lowered the large-ship error by 9 % at 24 h (1.46 to 1.33) and a little at 6 h and 12 h. The totals for all ships barely moved, and the port box is unchanged. Most ships the classifier was unsure about were already settled by position and heading; the destination helps most with cargo ships far out, which are few per hour.
- **Tuning** chose depth 7 with 100 trees at 6 h on the history box, and depth 5 with 50 elsewhere.
- **Weekday factors** helped on the calibration hours only at 6 h, and not on the test weeks (1.25 with them, 1.24 without). They are kept as an option, not as a gain.

### Ships in port

Mean ships in port at *t* + *h* on the test weeks: 76 (all) and 17 (large). Mean absolute error in ships, bias in brackets. "Nothing changes" is the ships in port at *t*.

| In | Ships | History box | Port box | Nothing changes | Hour-of-day average |
|---|---|---|---|---|---|
| 6 h | large | **1.00** (−0.19) | 1.07 (−0.15) | 1.11 (0.00) | 3.82 (+2.08) |
| 12 h | large | **1.44** (−0.23) | 1.51 (−0.30) | 1.58 (0.00) | 3.82 (+2.08) |
| 24 h | large | **1.93** (−0.45) | 1.96 (−0.46) | 1.96 (−0.06) | 3.77 (+2.04) |
| 6 h | all | 1.97 (+0.04) | 2.07 (+0.54) | **1.95** (−0.06) | 11.38 (−11.38) |
| 12 h | all | **2.76** (+0.05) | 3.04 (+0.85) | 3.02 (−0.20) | 11.44 (−11.44) |
| 24 h | all | **3.63** (+0.37) | 3.99 (+1.33) | 4.24 (−0.60) | 11.64 (−11.64) |

- **The stock dominates.** Most ships in port at *t* are still there at *t* + 6 h, so "nothing changes" is a hard baseline, and the forecast beats it by 5–15 %. The gain grows with the horizon, where more ships come and go: 14 % for all ships at 24 h. For a planner the forecast's value is the change it predicts ("two more large ships by tonight"), not the level.
- **Kaplan–Meier mattered.** With only the stays whose departure was seen, the curves fell too fast and the forecast ran 1.5 ships low at 24 h. Counting the ships still in port as censored brought that to +0.4.
- **The hour-of-day average** is far off: in the test weeks 11 more ships lay in port than on average in the training period, so a level that ignores the present misses.

The baselines:

- **Hour-of-day average:** the mean count for that hour of the day in the training period.
- **Heading-in count:** the ships in view that are closing at 2 kn or more and would arrive within *h* by distance ÷ closing speed, plus the same not-in-view part as the forecast. In the history box it means nothing: through traffic in the German Bight is often closing on Esbjerg for a while, so it counts 5 to 15 ships too many.

What the results show:

- **The history box is the best forecast at every horizon, for large ships and for all ships.** For large ships, the ones a berth plan is about, the error at 6 h and 12 h is about a third lower than with the port box, and 13 % lower at 24 h. It is also nearly unbiased.
- **Many more arrivals come from ships already in view.** In the history box 80 % of the arrivals in the next 6 h, 66 % in the next 12 h and 46 % in the next 24 h come from ships in view at *t*. In the port box it was 31 % at 6 h and 12 % at 24 h, so the forecast was mostly the hour-of-day rate.
- **Calibration is what makes the wide box work.** Without it the same history-box model runs 4.4 ships high at 6 h (error 4.42 instead of 1.28). With the port box it changes little (all ships at 6 h: 1.72 to 1.65), which is why it wasn't noticed there.
- **All ships with the port box** is still no better than the heading-in count. With the history box it is.

## Limits

- The not-in-view rate is per hour of the day, scaled by the recent level. A weekday factor didn't help on the test weeks.
- No "will the anchorage queue grow" forecast. Only 3 % of arrivals waited at the anchorage in August to November (see `eta-model.md`), too few to model.
- **The live feed sees the port box only.** The producer subscribes to aisstream with `bbox` in `config/ports.yaml`, and aisstream's receivers hear ships only about 5–8 nm out. Live, the ships-in-view part therefore covers only the last half hour, and the forecast rests on the not-in-view rate and the ships in port (`docs/live-scoring.md`). `eta-model.md` estimates the live feed itself reaches 3–5 h out, so live results may fall between the two boxes.
- **The calibration can drift.** It is fitted on late October and early November. Check the calibration table in the metadata after each retraining: expected and arrived should stay close in the cells with many ships.
- Live scoring is `spark/jobs/score_live.py`, in `docs/live-scoring.md`.
- The ships-in-port forecast takes the arrival time inside the window as even, and the stay curves don't depend on the hour of arrival or the berth. Both are simplifications.
