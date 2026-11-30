#!/usr/bin/env bash
# Copy the Open-Meteo files of one port into the school lake, where jobs/load_weather.py reads them.
#   infra/k8s/spark/school/put-weather.sh data/weather/dkebj
# The folder name is the port id; it must hold wind.json and waves.json
# (scripts/download_weather.sh). The files are streamed into HDFS through the namenode pod, so
# nothing is written to the pod's own disk. Existing files are replaced.
set -euo pipefail
cd "$(dirname "$0")/../../../.."

DIR="${1:?usage: put-weather.sh data/weather/<port>}"
PORT="$(basename "$DIR")"
TARGET="/lake/landing/weather/$PORT"

source infra/k8s/cluster/env.sh >/dev/null
nn() { kubectl -n bd-gr-05 exec -i hdfs-namenode-0 -c namenode -- "$@"; }

nn hdfs dfs -mkdir -p "$TARGET"
for f in wind.json waves.json; do
  [[ -s "$DIR/$f" ]] || { echo "missing or empty: $DIR/$f" >&2; exit 1; }
  nn hdfs dfs -put -f - "$TARGET/$f" < "$DIR/$f"
done
nn hdfs dfs -ls "$TARGET"
