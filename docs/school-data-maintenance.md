# School visits refresh and AIS compaction trial

## Visits refresh (#82)

The suspended `refresh-visits` CronJob checks for one day every six hours, beginning on 28 November 2026 after the existing school history. It stops at the first unpublished day. It reuses any atomically landed DMA file, cleans and balances the rows, rebuilds visits from the full standardized history, and loads Cassandra with the existing upsert-before-delete logic. Rebuilding the full history allows a vessel that arrived in an earlier month to receive its eventual departure. A marker under `/lake/curated/_operations/visit-refresh` records a successful day after the Cassandra counts agree. A failed attempt leaves the day pending.

Before the first school run, publish and pin a Spark image that includes these jobs. Check HDFS and scratch disk headroom using the existing school runbook. Pause the schedule if anyone needs to run the one-off visits or Cassandra loaders. They write the same datasets.

Apply only the new schedule with `kubectl apply -k infra/k8s/spark/school/maintenance -l scheduled=refresh-visits` using the school context. The manifest is suspended. Start a trial with `kubectl create job --from=cronjob/refresh-visits refresh-visits-check`. Read the Job log and check the API for an arrival on a day after 27 November. Compare the count for the selected arrival day with the matching curated rows and confirm the API stays available through another refresh before resuming the schedule. Record the observed delay from DMA publication to API availability. The provider publishes with a delay, so these visits describe historical activity.

## AIS small files (#85)

A read-only school HDFS count on 14 December 2026 showed:

| UTC day | Position files | Position bytes | Static files | Static bytes |
|---|---:|---:|---:|---:|
| 11 Dec | 4,114 | 19,109,303 | 2,456 | 11,939,103 |
| 12 Dec | 3,982 | 18,321,177 | 2,304 | 11,174,693 |
| 13 Dec | 4,014 | 18,448,957 | 2,333 | 11,332,674 |

Increasing the recorder trigger from one minute to five or ten minutes reduces the number of write opportunities by a factor of five or ten. Actual file counts depend on traffic and Kafka partitions. That option also adds up to four or nine minutes of recorder latency before the next ETA scoring run.

The recorder change coalesces each AIS micro-batch to one writer. It targets one file per populated UTC day per batch and retains the one-minute trigger. For a day with one populated partition in each batch, this puts a ceiling around 1,440 new files per topic per day. Late records can populate additional days. Compare counts and Kafka offsets after a checkpoint-preserving restart, and repeat the count after a week. Weather topics keep their previous writer behaviour.

The separate compaction pilot measures what a closed-day rewrite can save. Submit `spark/jobs/compact_ais.py --topic ais_position --day YYYY-MM-DD --measure` using Spark local mode and the school HDFS settings. Use a day that ended at least 24 hours earlier. The job reports HDFS files and bytes and counts committed rows. Repeat without `--measure` to write a verified copy under `/lake/curated/ais-compaction-pilot`. Do the same for `ais_static`. Results include output file count and bytes. The row comparison accounts for duplicate AIS messages. The pilot caps comparisons at 100,000 rows per day. The pilot leaves source files, streaming metadata, checkpoints and live readers in place.

One Parquet file per topic per day is the pilot target. Check the actual reduction and record runtime before choosing a retention and reader migration policy. The trial does not reduce the raw-zone file count by itself. Any transition needs a defined strategy for late arrivals and the existing Spark file sink metadata. Repeat the same measurements after a week to verify the result once a production approach has been selected.
