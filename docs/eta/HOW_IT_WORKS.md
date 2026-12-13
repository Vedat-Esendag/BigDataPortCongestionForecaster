# How the ETA model works

A plain-language guide. The numbers live in [`results/`](results/): every one there was written by a script, and this page repeats none of them.

## The question

A ship is out at sea, heading for Esbjerg. **How many minutes until it arrives?** That is the ETA (estimated time of arrival) we predict.

## What a row is

One row is a **snapshot**: one moment before a real arrival, at which we pretend to ask the question.

- We take every arrival in the data. An arrival is the start of a visit to the harbour, the same visits the dashboard shows. A ship that comes back counts again.
- For each arrival we go back up to 48 hours and cut that time into 30-minute steps. The ship's last position in each step becomes one snapshot.
- The answer is known afterwards, because the arrival is in the data: **minutes to arrival = arrival time − snapshot time**. That is the label the model learns.
- One approach therefore gives many rows, from far out to close in. All rows of one approach always stay together (see "The splits").

Some visits are left out: ships already inside when the data starts, stays under 10 minutes (a ship cutting through the edge of the zone), and harbour boats (pilots, tugs, tenders, rescue), which never come in from sea.

The table is built by `spark/jobs/build_eta_dataset.py`. Two boxes exist:

- the **port box**: positions only near the port, so most ships are first seen 1–2 h out;
- the **history box**: positions about 140 nm out (`--source dma_history`), with the arrivals still taken from the port box (`--visits-source dma`), so ships are seen many hours earlier.

The evaluation runs on the history-box table. Which table and how many rows: [`results/selection.md`](results/selection.md).

## The features (what the model sees)

Everything is as it was **at the snapshot**, never later:

- **Where and how fast:** distance to the port, speed over ground, average speed over the last 30 min, course, and the *closing speed* (how much of the speed brings the ship closer). A ship sailing away has a negative closing speed.
- **Two simple answers as inputs:** distance ÷ speed, and distance ÷ closing speed. The model learns how to correct them.
- **The ship:** type (cargo, tanker, crew boat …), length, draught, navigation status. Type and length are the last ones the ship had reported by then.
- **The crew's ETA:** the last ETA the crew typed into AIS in the 3 days before the snapshot, as minutes from the snapshot.
- **Time:** hour of the day and day of the week.
- **Time since it last left the harbour:** crew boats work shifts at the wind farms, so this says a lot.
- **Destination** (optional): what the crew typed as destination, reduced to four classes: Esbjerg, an offshore wind farm, somewhere else, or nothing. From PR #65.
- **Weather** (optional): wind, gusts, waves and wave period of that hour. Only when the table was built with weather data.

The optional groups are switched on only if they help on validation (see "Choices").

## The model

A **gradient-boosted tree model** (Spark MLlib `GBTRegressor`), in one MLlib pipeline: text features become numbers, missing numbers are filled with the median, everything goes into one vector, then the trees.

- The trees don't predict the minutes directly. They predict the **correction to distance ÷ speed** ("residual"). Close to port distance ÷ speed is already good, so the model only has to add a little there.
- Settings tried: 5 or 7 levels deep, 50 or 100 trees, and with or without giving far-out snapshots less weight (a long approach has many far-out rows; the weight keeps them from drowning the close-in ones).

## The two simple answers the model must beat (baselines)

- **Distance ÷ speed:** distance to the port divided by the current speed (at least 0.5 kn).
- **The crew's ETA**, but only when it is **not already in the past and at most 72 h ahead**. Without this filter it is useless: the DMA data dates some old ETAs into 2027.

Every method is scored on the same snapshots. The crew ETA exists on fewer rows, so its own count is always shown next to it, and there is a second table with only the rows where it exists.

## The hybrid

Close to port, distance ÷ speed is as good as the model or better; far out, the model wins. The hybrid uses each where it is good:

- if **distance ÷ speed says less than the cutoff** and the ship is **heading in** (closing on the port at 2 kn or more), answer with distance ÷ speed;
- otherwise, answer with the model.

The switch uses distance ÷ speed's own prediction, because the true time to arrival isn't known when we predict. The "heading in" part matters: a ship lying still just off the port is close, so distance ÷ speed says "soon", but it may wait for hours. A first run on validation tried the switch without it, and it was worse than the model at every cutoff; the heading-in version was then added as a second option, still before the test weeks were scored ([`results/selection.md`](results/selection.md) shows both). The cutoff and which version to use are chosen on validation (below). On top of it, PR #65's **fallback** can send whole cells (ship group × predicted time band) to distance ÷ speed; it is kept only if it helps on validation.

## The splits

All splits are by **arrival time**, so all snapshots of one approach land on the same side, and the past always trains while the future is scored. The boundaries are fixed in [`config/eta_eval.yaml`](../../config/eta_eval.yaml) and written into the model's metadata.

| Split | Arrivals | What it is for |
|---|---|---|
| Train | from 1 Aug to before 16 Oct | the model learns here |
| Validation | 16 Oct to before 9 Nov | **every choice** is made here |
| Test | 9 Nov to 27 Nov | scored **once**, with the final choices |

The final model is refitted on train + validation before it is scored on test.

**Backtest (rolling origin).** One test period is small, so the same final setting is also run as if we had stopped at earlier dates: train on everything before 1 Sep and score September; before 1 Oct and score October up to 8 Nov; before 9 Nov and score the test weeks (that last fold *is* the test). The October fold contains the validation weeks, where the choices were made, so it is marked as optimistic. Nothing is chosen from the backtest.

## Choices, and the tie rule

Each choice is made on validation by the **mean absolute error (MAE)**: on average, how many minutes off.

**Tie rule** (fixed before any result was seen), for the model settings and the fallback: among the options within **1 %** of the best validation MAE, take the **simplest**. Simplest means the fewest additions to the base model:

- features and settings: fewer optional feature groups, then fewer trees × depth, then no weighting;
- fallback: none, then the stricter margin.

So two settings that are 0.1 minutes apart count as equal, and the simpler one wins.

The **hybrid cutoff** is simply the best on validation (lowest MAE). "Simpler" has no clear meaning for a cutoff. The first test scoring read it as "the smallest cutoff within 1 %", which was an interpretation, not the rule; that scoring is kept in [`results/scoring1/`](results/scoring1/), and the test split was scored a second time with the validation-best cutoff.

The fallback's cells are fitted on the first half of the validation arrivals and judged on the second half, so a cell is never judged on the rows that chose it.

The test stage refuses to run a second time (`test.json` exists), so test results can't be tuned by rerunning. The one exception so far is the second scoring above: the first scoring was moved to `results/scoring1/`, not deleted.

## The full-year retrain: a monthly backtest (#96)

With the history from 1 Dec 2025 to 27 Nov 2026 (two sources, #96), the model can learn from a
whole year. How it will be judged is fixed in `config/eta_eval.yaml` (`monthly_backtest`), on
13 Dec 2026, before any run on the full year. The November test weeks above can't judge it: they
have been looked at twice (#76). So the main evidence is a **rolling-origin backtest by month**.

| | For test month M (March to November 2026) |
|---|---|
| Choose | Train on every arrival from 1 Dec 2025 up to the month before M; validate on the month before M. The same choices as above, the same way: feature groups and trees by the tie rule, the hybrid cutoff as the validation best, the fallback on the two halves of that month. |
| Score | Refit those settings on every arrival before M, then score M (November up to the 27th). |

So every month from March to November is scored by a model that never saw it, chosen without
looking at it. March's model learns from December and January and is chosen on February;
November's learns from December to September and is chosen on October. A month is the
validation month of the next one, which is how a rolling origin works: each fold only ever uses
what came before its test month.

The **pooled** table puts every test month's snapshots together, each scored by its own month's
model. Read it like the tables above: bands by the true lead, intervals that resample ships.

**The final model** is trained on every arrival of the year, with the choices the folds made
**most often**. Each choice is counted on its own: the model setting (feature groups and trees),
the hybrid (gate and cutoff) and the fallback margin. A draw goes the tie rule's way: fewer
feature groups, fewer trees × depth, no weighting; for the hybrid the smaller cutoff, then the
plain gate; for the fallback none, then the stricter margin. If a fallback margin wins, its cells
are fitted on the last test month's held-out predictions. The final model's typical error per
band, which `/forecast` shows next to each ETA, is the hybrid's median in the pooled backtest:
every snapshot there was scored by a model that hadn't seen its month.

Run it once the table for the year exists (`make k8s-eta-data FROM=2025-12-01 TO=2026-11-27`).
On school:

```bash
make k8s-eta-monthly
```

It needs 2 GiB free on the node's root disk and an image built after the monthly stage was added;
`run-dma.sh` checks both before it starts anything. The final model goes to `/models/eta-year`, so
the live scorer keeps #77's model until it is switched on purpose; the report (`monthly.md`) is
saved next to the model and printed as `[eta-monthly]` lines in the driver log. On a laptop:

```bash
make eta-monthly ETA_INPUT=<year table> ETA_MONTHLY_OUT=<folder> ETA_MODEL_ROOT=<where to save>
```

It writes `monthly.json` and `monthly.md` to its folder (not `docs/eta/results`, which it
refuses), and runs once: a second run stops while `monthly.json` exists, or while the model folder
already holds a model. Nine folds of eight
trials each make about 80 model fits. Dry runs on small synthetic years took 17 minutes (1,448
snapshots) and 21 minutes (5,792) on a laptop, so on the real table plan for hours. The model is
saved only if every lead band had snapshots in the backtest, since its typical error comes from
there.

## The output: how to read the tables

Results are reported per **band of true time to arrival**: 0–30 min, 30 min–1 h, 1–3 h, 3–6 h, 6–12 h, 12–24 h, 24 h+. The band uses hindsight (how far out the ship really was); it is only for reporting, never for choosing an answer.

Each cell shows:

- **median** minutes off (half the predictions are closer than this) and **mean** minutes off (sensitive to a few very wrong ones);
- a **95 % interval** for each, in brackets. It comes from a bootstrap that resamples **ships**: many ships call again and again, so resampling single rows would make the intervals look too narrow;
- **n**: snapshots / arrivals / ships behind the cell. Few ships means a wide interval: trust it less.

Files:

- [`results/frozen_check.md`](results/frozen_check.md): the harness reproduces the PR #65 review's distance ÷ speed and crew-ETA numbers on its frozen 2,040 snapshots.
- [`results/selection.md`](results/selection.md): every setting tried on validation, and what was chosen.
- [`results/test.md`](results/test.md): the final table on the test weeks.
- [`results/backtest.md`](results/backtest.md): the rolling-origin folds and all folds together.
- `results/*.json`: the same, for machines, including the final model's metadata.

**Row order and the committed results (#95).** Every fit now first puts its rows in an order
that depends on the data alone (`train_eta.in_fit_order`: hash-partitioned on mmsi, arrival and
snapshot time, then sorted), so the same table gives the same model on a Mac, in the image and on
HDFS. The files in `results/` were made before that change, from the row order of one Mac
folder, and are kept as they are: rerunning `eta-select` or `eta-test` with today's code gives a
different model and slightly different numbers. On the same table, four runs in different
layouts put the hybrid's median between 153 and 166 minutes over all test snapshots (#95). The
baselines don't depend on the fit and don't move.

## How to run it

```bash
make eta-check-frozen FROZEN_CSV=<path to shared_snapshots.csv>
make eta-select ETA_INPUT=<ETA table>
make eta-test ETA_INPUT=<ETA table> ETA_MODEL_ROOT=<where to save the model>
```

`eta-test` checks that the table is the one `eta-select` used (a fingerprint of its rows), and stops if the test was already scored.

On the school cluster (#77), `make k8s-eta-train` runs the test stage from the image on a table
rebuilt there from main's code, with `--other-input`:
- it applies the committed `selection.json` as it is;
- it records whether the table's fingerprint matches;
- it saves the model with its commit, image and data range to `/models/eta-vedat`.

That run is a check against `docs/eta/results/test.md`, not a new scoring: nothing in
`docs/eta/results` changes. Details: `infra/k8s/spark/README.md`, "The ETA model".

## Live scoring (#78)

`spark/jobs/score_eta.py` asks the trained model about the ships near Esbjerg now, from the live
feed, and writes the answer to Cassandra for the API (`/forecast`, #79).

- **Which ships.** Each ship whose last position is from the last 30 minutes and outside the
  harbour zone. A ship whose last position is inside has arrived (or is in port). Harbour craft
  are left out, as in training.
- **The same features.** The live rows are put in the layout of the cleaned DMA rows
  (`common/live.py`, adapted from PR #65), and the features come from the functions that built
  the training table (`common/eta_dataset.py`): the snapshot is the ship's last position.
- **Status.** A ship closing on the port at 2 kn or more (the hybrid's own "heading in" test) is
  `heading_in` and gets an ETA. One moving away at 2 kn or more is `leaving`. Anything else is
  `waiting_off_port`: it is near, but not coming in now, so no ETA is given.
- **ETA.** The committed hybrid, read from the model's metadata: distance ÷ speed under the chosen
  cutoff for a ship heading in, else the model. `method` says which answered.
- **Typical error.** The hybrid's median error on the validation split for the same band of
  minutes (`selection.json`, `validation_bands`), stored as `typical_error_min` next to the ETA.
  Half of the validation snapshots in a band were off by less than that. It is a typical error,
  never a confidence interval. The band is picked by the predicted minutes, because the true
  ones are unknown.
- **Live positions (#81).** The same run also writes, for the map, the last position of every ship
  seen in the port box (`config/ports.yaml` bbox) in the last 30 minutes to
  `live_positions_by_run`: harbour craft and ships in the harbour too, with the status
  `in_port` for a position inside the harbour zone and the rule above for the others. They go in
  with the ship rows, both are counted, and the run row comes last.

The live feed sees ships only close to the coast (PR #65 measured how far, with
`live_reach.py`), much closer than the history box the model learned from. So live, a ship gets
its ETA late, and most ETAs come from the distance ÷ speed part of the hybrid.

Run on school: `infra/k8s/spark/README.md`, "The live ETA": once as a Job, or every 15 minutes as
a CronJob that ships suspended.
