# Congestion forecast

How many ships will arrive at Esbjerg in the next 6, 12 and 24 hours, for all ships and for large ships (the ones that need a berth plan). A planner asks this more often than "when does this one ship come", and totals are easier to predict, because the errors of single ships partly cancel out.

It has three parts:

- the tables: `spark/common/congestion.py` and `spark/jobs/build_congestion_dataset.py`
- the training and test job: `spark/training/train_congestion.py`
- the tests: `spark/tests/test_congestion.py`

## How the forecast works

For a whole hour *t*, the forecast for the next *h* hours is the sum of two parts.

1. **Ships in view.** Each ship seen outside the harbour in the half hour before *t* gets its chance of arriving within *h*. A GBT classifier per horizon gives that chance, from the ship's position, speed, heading toward the port, type, size and time since it last left. The sum of the chances is the expected number of arrivals from these ships.
2. **Ships not in view yet.** This is the usual number of arrivals, for that hour of the day, from ships that were not in view at *t*. It is learned from the training period and scaled by how busy the last 7 days were compared with the training period. Traffic moves a lot from month to month (August averaged 15.5 arrivals a day, October 10.0). The scaling only uses arrivals already known at *t*.

The ETA table cannot give part 1 on its own. It only holds ships that did arrive, so it says *when* but not *whether*. The classifier also sees the ships that sail past.

Arrivals are the visits of `common.visits`, filtered as the ETA table filters them, so all the counts match.

## Tables

`/lake/curated/congestion_ships/month=…` has one row per ship in view per forecast hour, with the position features and `arrives_within_6h/12h/24h`. `/lake/curated/congestion_counts/month=…` has one row per forecast hour, with `arrivals_<h>h` and `large_arrivals_<h>h`. Every month the given days touch is replaced completely.

```bash
spark-submit jobs/build_congestion_dataset.py --source dma --from 2026-08-01 --to 2026-11-27
spark-submit training/train_congestion.py --start 2026-08-01 --end 2026-11-27
```

The training job holds out the latest 15 % of forecast hours as the test period. Training hours whose 24 h horizon reaches into it are dropped. Per horizon, it saves `model_<h>h` with metadata holding the rates and the test errors, under `<models>/congestion/v=<UTC time>/`.

## Results on the test period (9–27 Nov, 425 forecast hours)

Mean absolute error in ships. Bias is the forecast minus the actual count.

| Next | Ships | Actual (mean) | Forecast | Hour-of-day average | Heading-in count |
|---|---|---|---|---|---|
| 6 h | large | 1.1 | **0.68** (bias −0.01) | 0.84 (+0.35) | 0.69 (+0.17) |
| 12 h | large | 2.2 | **1.07** (−0.06) | 1.28 (+0.69) | 1.13 (+0.42) |
| 24 h | large | 4.3 | **1.68** (−0.18) | 2.05 (+1.37) | 1.84 (+1.01) |
| 6 h | all | 3.0 | 1.60 (+0.42) | 1.76 | **1.58** |
| 12 h | all | 6.0 | 2.66 (+0.76) | 2.79 | **2.57** |
| 24 h | all | 11.9 | 4.61 (+1.27) | 4.49 | **4.22** |

The baselines:

- **Hour-of-day average:** the mean count for that hour of the day in the training period.
- **Heading-in count:** the ships in view that are closing at 2 kn or more and would arrive within *h* by distance ÷ closing speed, plus the same not-in-view part as the forecast.

What the results show:

- **Large ships:** the forecast is the best of the three at every horizon, and it is almost unbiased. Large ships are the ones a berth plan is about.
- **All ships:** the forecast is no better than the simple heading-in count, and it runs high. Service and fishing boats arrive in bursts, and the 7-day scaling, which helped all ships on the validation weeks, did not help on the test weeks.
- **Most arrivals come from ships not yet in view.** Only 31 % of the arrivals in the next 6 h, and 12 % of those in the next 24 h, come from ships already in view. The bbox the DMA loader keeps reaches only 1–2 h out for most cargo ships, so most of the forecast is the hour-of-day rate. The wider history box (`clean_dma.py --box history`) would put far more ships in view. That is the change most likely to improve this forecast, and the group still has to agree to run it.

## Limits

- The not-in-view rate is per hour of the day only. Day of week and recent arrivals by type are next to try.
- No "will the anchorage queue grow" forecast. Only 3 % of arrivals waited at the anchorage in August to November (see `eta-model.md`), too few to model.
- No live scoring yet. The streaming job would need the same ship-in-view rows each hour.
