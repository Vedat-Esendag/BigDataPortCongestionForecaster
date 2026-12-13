#!/usr/bin/env bash
# Loads the 16 sample visits into the LOCAL kind cluster's Cassandra, so the dashboard has
# something to show. Cassandra starts empty there: the real visits only exist on school.
#   infra/k8s/load-sample-visits.sh      (or: make local-load-sample)
#
# It runs the same load as school (spark/jobs/load_cassandra.py), on this machine:
#   1. writes the sample the API ships (services/api/src/api/fixtures/visits_sample.json) as
#      Parquet, partitioned by month, the way the visits job writes /lake/curated/visits
#   2. port-forwards the cassandra Service and runs load_cassandra.py against it: write every
#      visit to both visits tables, delete the visits of those months the sample doesn't have,
#      fail if a count is off (it never truncates, #82)
# Safe to repeat: it always ends with the same 16 rows.
# Needs uv and Java 21 (the same as the Spark tests), and a running `make local-up` cluster.
set -euo pipefail
cd "$(dirname "$0")/../.."

source infra/k8s/kind/env.sh >/dev/null || exit 1

FIXTURE=services/api/src/api/fixtures/visits_sample.json
PORT=19042 # not 9042, so a compose Cassandra can keep running alongside
# The same driver version as the Spark image, read from its Dockerfile.
DRIVER="$(grep -o 'cassandra-driver==[0-9.]*' spark/Dockerfile)"

# No Spark progress bar in between the results, for both Spark runs below.
export PYSPARK_SUBMIT_ARGS="--conf spark.ui.showConsoleProgress=false pyspark-shell"

work="$(mktemp -d)"
pf_pid=""
cleanup() {
  [[ -n "$pf_pid" ]] && kill "$pf_pid" 2>/dev/null || true
  rm -rf "$work"
}
trap cleanup EXIT

echo "1. Write the sample as curated Parquet"
(
  cd spark
  TZ=UTC uv run -q python - "../$FIXTURE" "$work/visits" <<'PY'
import json
import sys
from datetime import datetime

from pyspark.sql import SparkSession

from common import visits as V

fixture, out = sys.argv[1], sys.argv[2]
spark = (
    SparkSession.builder.master("local[1]")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
rows = json.load(open(fixture))
for row in rows:
    for column in ("arrival", "departure"):
        if row[column]:
            row[column] = datetime.fromisoformat(row[column].replace("Z", "+00:00")).replace(tzinfo=None)
data = [tuple(row[c] for c in V.VISITS_COLUMNS) for row in rows]
spark.createDataFrame(data, V.VISITS_SCHEMA).write.partitionBy("month").parquet(out)
print(f"  {spark.read.parquet(out).count()} visits from {fixture}", flush=True)
spark.stop()
PY
) 2>&1 | grep -v -E "WARN|log4j|setLogLevel"

echo "2. Load them into Cassandra"
# Wait for kubectl to say it is forwarding. Don't probe the port: anything that isn't CQL makes
# Cassandra reset the connection, and kubectl port-forward gives up on the first reset.
kubectl port-forward svc/cassandra "$PORT:9042" >"$work/port-forward.log" 2>&1 &
pf_pid=$!
for _ in $(seq 30); do
  grep -q "Forwarding from" "$work/port-forward.log" && break
  sleep 1
done
grep -q "Forwarding from" "$work/port-forward.log" || {
  cat "$work/port-forward.log" >&2
  echo "kubectl port-forward to the cassandra Service did not start" >&2
  exit 1
}
(
  cd spark
  PYTHONPATH=. uv run -q --with "$DRIVER" python jobs/load_cassandra.py \
    --visits "$work/visits" --cassandra 127.0.0.1 --port "$PORT"
) 2>&1 | grep "load-cassandra" | sed 's/^/  /'

echo
echo "Done. Open the dashboard with:"
echo "  kubectl port-forward svc/dashboard 8080:8080    # http://localhost:8080"
