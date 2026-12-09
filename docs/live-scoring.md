# Live scoring

Once an hour, `spark/jobs/score_live.py` turns the live feed into what a port planner looks at:

- **Arrivals:** how many ships will arrive in the next 6, 12 and 24 hours, all ships and large ships.
- **Ships in port:** how many ships will be in port 6, 12 and 24 hours from now, against how many are there now.
- **Ships in view:** each ship's chance of arriving within 6, 12 and 24 hours, what its crew typed as destination, and its ETA with a 70 % range.
- **Weather outlook:** wind, gusts and waves for the next 48 hours from Open-Meteo's newest forecast, with the hours that reach the operating limits flagged.

The API serves the newest hour at `GET /forecast?port=dkebj`. The dashboard shows it as **Next 24 hours** above the movements chart, and hides the panel while there is no forecast.

## How it is computed

The scorer runs the training code, so nothing is computed differently live than in the backtest:

1. **Read the feed.** It reads the last 8 days of `/lake/raw/ais_position` and `ais_static`, which the recorders write from Kafka.
2. **Match the DMA layout.** `common/live.py` puts the rows in the layout of the cleaned DMA data. AIS codes become DMA's names (type 70 is `Cargo`, navigation status 0 is `Under way using engine`), and each position carries the static data (type, length, destination, ETA) its ship had sent by then.
3. **Build the features.**
   - **Visits.** `common/visits.py` finds the visits in those 8 days. They give each ship's time since it last left the port, the ships in port now, and the recent traffic level.
   - **Ships in view.** `common/congestion.ship_hours` picks the ships in view at the whole hour t: the last position in the half hour before t, outside the harbour.
   - **Destination.** `common/destination.py` reduces the destination text to `esbjerg`, `offshore`, `elsewhere` or `none`.
4. **Load the models.** It loads the newest version of each model under `--models-root`:
   - **ETA:** the model, its near-port switch, the cells where it falls back to distance ÷ speed, and the ranges.
   - **Congestion:** per horizon, the classifier and its calibrator, the rates for ships not in view yet (per hour of day, times a weekday factor when that helped), and the stay-length curves.
5. **Score.** The congestion and ships-in-port forecasts are added up the same way as in `training/train_congestion.py` (`docs/congestion-forecast.md`).
6. **Weather outlook.** See below.

## Weather outlook

The Open-Meteo connectors fetch a 72-hour hourly forecast for the port every hour. One fetch is for wind, gusts and direction (in knots), the other for waves and period. The recorder archives each response unchanged to `/lake/raw/weather_forecast`, with the JSON in `payload`. Until this outlook, nothing read them.

- `common/weather.parse_forecasts` unpacks the hourly arrays into one row per product, fetch and hour.
- `common/weather.outlook` keeps the newest fetch of each product issued by *t*, so a run never uses a forecast it couldn't have had. It takes the hours *t* to *t* + 47 (`outlook.horizons_hours` in `config/thresholds.yaml`) and flags the hours that reach the limits.
- The limits are `weather_limits` in `config/thresholds.yaml`: gusts of 39 kn (about 20 m/s, where container cranes usually stop) and waves of 1.5 m (where crew transfer vessels to the wind farms usually stop). These are typical values, not confirmed for Esbjerg.
- The job writes the outlook to `/lake/curated/live_weather` and the Cassandra table `weather_outlook_by_port`, with the limits on each row. `GET /forecast` returns it as `weather`, `weather_issued_at` and `weather_limits`. Without a recorded forecast, `weather` is empty and the rest of the forecast still runs.
- The dashboard shows it in the forecast panel, between the totals and the ships. The hours that reach a limit are listed in words ("Waves of 1.5 m or more: 9 Dec, 20:00 – 10 Dec, 05:00"), above the strongest gust and highest waves per 6-hour block, with the blocks over a limit in red.

Dry run on school, 9 Dec 2026 at 11:00 UTC:

```text
[live] weather next 48 h (issued 09 10:18 UTC; limits gusts 39 kn, waves 1.5 m):
[live]   09 11:00  gusts   22 kn  waves 1.6 m  waves over limit
[live]   09 17:00  gusts   24 kn  waves 2.1 m  waves over limit
...
[live]   10 23:00  gusts   48 kn  waves 2.9 m  gusts over limit, waves over limit
[live]   11 05:00  gusts   41 kn  waves 3.2 m  gusts over limit, waves over limit
```

The outlook is the forecast as issued, not a model of ours. `docs/eta-model.md` (weather) shows how arrivals relate to the waves. In the backtest, weather at the port didn't improve the ETA model, so the models don't use the outlook.

## Running it

Dry run on school, printing only:

```bash
infra/k8s/spark/school/forecast/run.sh 2026-12-09 2026-12-09T10:00 port:live
```

The `port:` prefix picks the port-box models (`/models`). They match the live subscription, which covers the port box (`bbox` in `config/ports.yaml`).

Two dry runs on 9 Dec 2026 with the port-box models from that night took about 3.5 minutes each, most of it starting Spark and reading 7 days of the live lake. For 8 Dec at 14:00 UTC it printed:

```text
[live] ships in view 1, traffic level 0.83 / 0.90
[live] next  6 h: arrivals 2.8 (large 1.1); in port then 63.1 (large 21.2); in port now 64
[live] next 12 h: arrivals 4.0 (large 1.6); in port then 60.6 (large 19.8); in port now 64
[live] next 24 h: arrivals 9.3 (large 4.5); in port then 58.9 (large 19.5); in port now 64
[live]    219027308 ASK R              Dredging     3.4 nm  dest elsewhere p6 0.06 p24 0.00  eta 08 22:11
```

At 01:00 UTC on 9 Dec no ship was outside the harbour, so the forecast was the not-in-view part alone. With the port box few ships are in view at any time, so almost all of the arrivals forecast comes from that part. "Traffic level 0.83" means the live feed counted 17 % fewer arrivals in the last 7 days than the training average.

Every hour, writing to the lake and Cassandra:

```bash
kubectl -n bd-gr-05 apply -f infra/k8s/spark/school/live-score/cronjob.yaml
```

Before the first run, Cassandra needs the three new tables in `cassandra/schema.cql` (`port_forecast_by_port`, `ship_forecast_by_port`, `weather_outlook_by_port`). The cassandra-init Job applies the file and changes nothing that exists. The API and dashboard need an image built from this branch.

## The live view and the history box

The models trained on the history box (about 140 nm out) forecast much better than the port-box ones (`docs/congestion-forecast.md`, `docs/eta-model.md`). They only pay off live if the live feed sees that far.

- **Widen the feed.** The producer subscribes to `bbox` by default. `AISSTREAM_BOX=history_bbox` makes it subscribe to the wide box instead, with the same API key and one connection.
- **Switch the models.** Point the CronJob's `MODELS_ROOT` at `$(HDFS_URI)/models/history`.
- **Check the reach.** `spark/jobs/live_reach.py` measures how many hours before arrival a feed first sees a ship. It reports this per source (`live`, `dma`, `dma_history`), so the live reach can be compared with what the models were trained on:

  ```bash
  infra/k8s/spark/school/forecast/run.sh 2026-11-28 2026-12-08 job:live_reach:live
  infra/k8s/spark/school/forecast/run.sh 2026-10-01 2026-11-27 job:live_reach:dma job:live_reach:dma_history
  ```

  The live lake really starts on 27 Nov 2026 (1 Oct holds only a test), and DMA's data ends on 27 Nov, so the sources are compared on different weeks.

### How far the live feed sees

Run on school on 9 Dec 2026. "First seen" is the start of the unbroken track (no gap over 30 min) before each arrival, as a median with quartiles in brackets:

| Source | Days | Arrivals | First seen, hours before | Distance then |
|---|---|---|---|---|
| Live (aisstream, port box) | 28 Nov – 8 Dec | 95 | 0.5 (0.3–0.8) | 5.1 nm |
| DMA, port box | 1 Oct – 27 Nov | 646 | 1.6 (1.0–4.1) | 14.9 nm |
| DMA, history box | 1 Oct – 27 Nov | 647 | 11.0 (4.4–48) | 37.6 nm |

For cargo ships and tankers alone: live 0.6 h and 5.4 nm (40 arrivals), DMA port box 1.5 h and 15.2 nm, DMA history box 5.3 h and 45.9 nm.

**The limit is aisstream's receivers, not the subscribed box.** The port box reaches about 15 nm out, and DMA sees ships across all of it. But 99.3 % of the live positions lie within 5 nm of the port and 0.7 % at 5–10 nm. Before an arrival the farthest live position was a median 5.4 nm out (90th percentile 8.6 nm). aisstream relies on volunteer shore receivers, and around Esbjerg they hear little beyond the coast.

What this means:

- **Widening to `history_bbox` likely adds little.** No positions beyond about 10 nm come in from the port box today, and the wider box lies further out still. It is cheap to try with `AISSTREAM_BOX=history_bbox` and one more reach run, but it shouldn't be expected to.
- **Live, almost every arrival is "not in view yet".** The ships-in-view part covers only the last half hour or so. The live forecast is then mostly the not-in-view rate × traffic level, plus the ships-in-port forecast, which only needs the ships in port. Those two parts work as well live as in the backtest.
- **The ETA model gives little lead time live.** Live, a ship gets an ETA only about 30 minutes out. The history-box ETA model needs a feed that sees ships hours out: DMA's (published a day or more late) or a paid AIS provider with satellite or wider shore coverage.
- **Fewer arrivals in the live data:** 95 in 11 days (8.6 a day) against 11.1 a day in DMA's autumn data. Part is the season, and part is ships the receivers miss entirely. The traffic level (0.83) absorbs this, but the counts of visits it is based on are themselves low, so the not-in-view forecast likely reads low live.

## Where live differs from the backtest

- **Coverage.** The live feed sees what aisstream's receivers pick up in the subscribed box. If it sees ships later or loses them more often than DMA's data, the share of arrivals "not in view yet" grows. The unseen rates then come out too low, because they were counted on DMA data.
- **Traffic level.** It is counted from the live visits of the last 7 days. If the live feed misses arrivals that DMA has, the level reads low, and so does the forecast for ships not in view yet.
- **Calibration drift.** The calibrators were fitted on autumn 2026. The lake keeps every live forecast (`/lake/curated/live_forecast`, `live_ships`), so they can be checked against the arrivals that follow and refitted when they drift.
