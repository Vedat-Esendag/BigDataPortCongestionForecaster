# Check the ETA pipeline

## Local replay

Use Linux or WSL with Docker, Java 21, uv, Python 3.12 and Node 24. Run from the
repository root. Reserve localhost ports 9042 and 8000 for this test. Use a fresh
disposable Cassandra instance. The schema contains legacy DROP statements, so the
commands below redirect it to a dedicated test keyspace.

```bash
set -e
docker run -d --rm --name eta-replay-db -p 127.0.0.1:9042:9042 cassandra:5.0.9
for i in {1..90}; do
  if docker exec eta-replay-db cqlsh -e 'SHOW VERSION' >/dev/null 2>&1; then break; fi
  sleep 2
done
sed 's/portcongestion/eta_replay/g' cassandra/schema.cql | docker exec -i eta-replay-db cqlsh
(cd spark && TZ=UTC PYTHONPATH=. uv run --frozen --python 3.12 python tests/eta_replay.py)
(cd services/api && VISITS_SOURCE=cassandra CASSANDRA_CONTACT_POINTS=127.0.0.1 \
  CASSANDRA_KEYSPACE=eta_replay uv run --frozen --python 3.12 uvicorn api.main:app)
```

In another terminal from the repository root, run

```bash
node services/dashboard/check-eta-replay.mjs
cd services/dashboard
npm ci && npm test && npm run build && npm run preview
```

The replay trains a small synthetic Spark model, saves it, writes two vessels in
the raw Parquet layout and runs the normal scorer at 10:00 UTC on 9 December 2026.
The Node check reads the real API and exercises the dashboard's filtering, sorting,
time formatting and freshness logic. Expect both merchant ships in the following order.

| MMSI | Method | ETA UTC | Typical range UTC |
|---|---|---|---|
| 219000001 | Distance and speed | 10:22 | 10:17–10:27 |
| 219000002 | Model | 14:46 | 14:01–15:31 |

The dashboard should mark this fixed historical run stale after 10:25 UTC because
its newest AIS report is at 09:55 UTC. This replay checks integration only.
It bypasses live ingestion and cannot measure real-world prediction accuracy.
Stop the preview and API with Ctrl+C, then run `docker stop eta-replay-db`.

## School acceptance

Follow the [deployment runbook](../runbook.md) for coordination and disk limits.
Check the image pins and the model path in the [scoring job](../../infra/k8s/spark/school/one-off/job-score-eta.yaml).
Review the schema against existing tables before applying it. With room for the images,
run `make k8s-eta-schema`, then `make k8s-score-eta`. Check the Spark driver's exit
code and output before `make k8s-dma-cleanup`. Deploy the reviewed API and dashboard
images by label. The dashboard polls once per minute. Each new forecast requires a
new scoring job.

Query Cassandra with cqlsh and compare the latest run to the dashboard's API.

```sql
SELECT scored_at, data_until, ships, heading_in, model_version
FROM portcongestion.eta_runs_by_port WHERE port = 'dkebj' LIMIT 1;
```

With the dashboard forwarded to port 8080, check
`curl -fsS 'http://localhost:8080/api/forecast?port=dkebj'`.
The response length must equal `ships`. Check the timestamps and model version
on each row. With the merchant filter off, the inbound count should match
`heading_in`. Verify the range, stale warning and empty state, then record a
school screenshot. An empty run returns an empty list. A 503 needs investigation.

## Historical sources

The school ETA dataset job assigns December 2025 through July 2026 to
`dma_history`, then uses `dma_history_main` for positions and `dma` for visits
from August through 27 November 2026. Preserve the overlapping older extract.
The source ranges exclude it. New builds store the requested read plans, including
lookback, as `position_sources` and `visit_sources` for model summaries.
The frozen evaluation still starts on 1 August 2026. A full-year evaluation needs
a separate selection and test run with revised dates.
