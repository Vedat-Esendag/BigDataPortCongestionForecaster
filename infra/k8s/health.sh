#!/usr/bin/env bash
# Is the running system healthy? Reads the school cluster twice, GAP seconds apart, and prints one
# line per check with a verdict: OK, WARN or FAIL. Read-only, safe to run any time.
#   infra/k8s/health.sh            two rounds 60 s apart   (or: make k8s-health)
#   GAP=300 infra/k8s/health.sh    a longer gap            (or: make k8s-health GAP=300)
# Exits 1 when any line is FAIL.
#
# Every read is here, and each is one of: kubectl get pods, or kubectl exec of a command that
# only reads (HTTP GET from inside a pod, kafka-get-offsets, hdfs dfs -stat/-count/-cat). No data
# is written anywhere. While they run, the in-pod JVMs keep their usual perf files under
# /tmp/hsperfdata_*, and -cat may update the access time of the four checkpoint files it reads.
# Every in-pod command runs under `timeout` (when the image has it), so a dropped connection to
# the API server can't leave it running inside the pod.
# scripts/tests/test_k8s_health.py allows exactly these commands and nothing else.
# scripts/k8s_health.py turns the output into the table; it runs nothing itself.
#
# What each round reads:
#   producer    the ais-producer's counters (GET :9100/metrics inside the pod)
#   offsets     the end offset of every partition of the four topics the recorders read
#   connect     each Kafka Connect connector's state, its tasks, topic and poll period
#   commits     the newest committed batch of each recorder (its checkpoint's commits/ folder)
#   files       files and bytes per day in /lake/raw/<dataset>/day=*
#   checkpoint  the Kafka offsets of each recorder's newest committed batch
#   pods        each pod's phase, readiness, restarts and last termination
# And once, before round 1: the ais.position offsets at the start of the last 4 UTC days, for the
# rows-per-day lines (Kafka messages per day: see scripts/k8s_health.py, check_rows).
set -uo pipefail
cd "$(dirname "$0")/../.."

gap="${GAP:-60}"
if [[ ! "$gap" =~ ^[0-9]+$ ]]; then
  echo "GAP must be a whole number of seconds, got '$gap'" >&2
  exit 2
fi

source infra/k8s/cluster/env.sh >/dev/null || exit 1

# The topics of infra/k8s/spark/school/recorder-*.yaml (the tests keep this in step).
topics=(ais.position ais.static weather.forecast weather.observation)
topic_list="$(IFS=,; echo "${topics[*]}")"

# One section of input for k8s_health.py: a header line with the exit code and the time the
# read ended (epoch seconds), then the output. A read that fails is tried once more: the
# connection to the API server drops now and then.
last_output=""
section() { # round, name, then the command
  local round="$1" name="$2" rc
  shift 2
  last_output="$("$@" 2>&1)"
  rc=$?
  if [[ $rc -ne 0 ]]; then
    sleep 3
    last_output="$("$@" 2>&1)"
    rc=$?
  fi
  printf '@@ %s %s %s %s\n%s\n' "$round" "$name" "$rc" "$(date +%s)" "$last_output"
}

# Runs "$@" inside a pod under `timeout <seconds>`, or as it is if the image has no `timeout`.
# Use: kubectl exec <pod> -- sh -c "$in_pod" _ <seconds> <command...>
in_pod='s=$1; shift; if command -v timeout >/dev/null 2>&1; then exec timeout "$s" "$@"; fi; exec "$@"'

# The Python of these images has urllib; both only send GET requests.
producer_metrics='import urllib.request
print(urllib.request.urlopen("http://localhost:9100/metrics", timeout=10).read().decode())'
# Only the state, topic and poll period of each connector leave the pod, not its whole config.
connector_states='import json, urllib.parse, urllib.request
def get(path):
    return json.load(urllib.request.urlopen("http://localhost:8083" + path, timeout=10))
out = {}
for name in get("/connectors"):
    quoted = urllib.parse.quote(name, safe="")
    status = get("/connectors/%s/status" % quoted)
    config = get("/connectors/%s/config" % quoted)
    out[name] = {
        "state": status["connector"]["state"],
        "tasks": [task["state"] for task in status["tasks"]],
        "topic": config.get("topics", ""),
        "period_ms": config.get("camel.kamelet.http-source.period", ""),
    }
print(json.dumps(out))'
# Name, phase, deletion time, then per container: name, ready, restarts, last termination time
# and reason, and why it is waiting now (empty when it is not).
pod_fields='{range .items[*]}{.metadata.name}{"\t"}{.status.phase}{"\t"}{.metadata.deletionTimestamp}'
pod_fields+='{"\t"}{range .status.containerStatuses[*]}{.name}{","}{.ready}{","}{.restartCount}{","}'
pod_fields+='{.lastState.terminated.finishedAt}{","}{.lastState.terminated.reason}{","}'
pod_fields+='{.state.waiting.reason}{";"}{end}{"\n"}{end}'

# Each checkpoint folder, then the files in its commits/ folder: the folder line marks the topic.
commit_paths=()
for topic in "${topics[@]}"; do
  commit_paths+=("/checkpoints/kafka_to_lake/$topic" "/checkpoints/kafka_to_lake/$topic/commits/*")
done

# The offsets file of each recorder's newest committed batch, from the -stat output.
newest_offsets_files() {
  awk -F'|' '
    $1 == "directory" { topic = $2; next }
    topic != "" && $2 ~ /^[0-9]+$/ && (!(topic in newest) || $2 + 0 > newest[topic] + 0) {
      newest[topic] = $2
    }
    END { for (t in newest) print "/checkpoints/kafka_to_lake/" t "/offsets/" newest[t] }' <<<"$1"
}

read_round() { # round, its start time
  local round="$1" files=() file
  printf '@@ %s time 0\n%s\n' "$round" "$2"
  section "$round" producer \
    kubectl exec deploy/ais-producer -c ais-producer -- sh -c "$in_pod" _ 30 \
    python -B -c "$producer_metrics"
  section "$round" offsets \
    kubectl exec kafka-0 -c kafka -- sh -c "$in_pod" _ 45 \
    kafka-get-offsets --bootstrap-server localhost:9092 --topic-partitions "$topic_list" --time -1
  section "$round" connect \
    kubectl exec deploy/kafka-connect -c kafka-connect -- sh -c "$in_pod" _ 60 \
    python3 -B -c "$connector_states"
  section "$round" commits \
    kubectl exec hdfs-namenode-0 -c namenode -- sh -c "$in_pod" _ 45 \
    hdfs dfs -stat '%F|%n|%Y' "${commit_paths[@]}"
  while read -r file; do
    [[ -n "$file" ]] && files+=("$file")
  done <<<"$(newest_offsets_files "$last_output")"
  section "$round" files \
    kubectl exec hdfs-namenode-0 -c namenode -- sh -c "$in_pod" _ 45 \
    hdfs dfs -count '/lake/raw/*/day=*'
  if [[ ${#files[@]} -gt 0 ]]; then
    section "$round" checkpoint \
      kubectl exec hdfs-namenode-0 -c namenode -- sh -c "$in_pod" _ 45 \
      hdfs dfs -cat "${files[@]}"
  else
    printf '@@ %s checkpoint 1 %s\nno committed batch found\n' "$round" "$(date +%s)"
  fi
  section "$round" pods kubectl get pods --request-timeout=30s -o jsonpath="$pod_fields"
}

collect() {
  local now today_ms starts=() back start elapsed
  now="$(date +%s)"
  today_ms=$((now / 86400 * 86400 * 1000)) # 00:00 UTC today, in ms
  for back in 3 2 1 0; do
    starts+=($((today_ms - back * 86400000)))
  done
  printf '@@ 0 meta 0\ngap=%s\ntoday_ms=%s\n' "$gap" "$today_ms"
  echo "Reading the ais.position offsets at the start of each of the last 4 UTC days..." >&2
  # For each time: the earliest offset per partition with a Kafka timestamp at or after it.
  section 0 daystarts \
    kubectl exec kafka-0 -c kafka -- sh -c "$in_pod" _ 90 bash -c 'for t in "$@"; do
      echo "T $t"
      kafka-get-offsets --bootstrap-server localhost:9092 --topic-partitions ais.position --time "$t"
    done' _ "${starts[@]}"

  start="$(date +%s)"
  echo "Round 1 at $(date -u +%H:%M:%SZ)..." >&2
  read_round 1 "$start"
  elapsed=$(($(date +%s) - start))
  if [[ $elapsed -lt $gap ]]; then
    echo "Round 1 took ${elapsed} s; round 2 starts in $((gap - elapsed)) s (GAP=${gap})..." >&2
    sleep $((gap - elapsed))
  else
    echo "Round 1 took ${elapsed} s, longer than GAP=${gap}: round 2 starts now..." >&2
  fi
  read_round 2 "$(date +%s)"
  echo >&2
}

collect | python3 scripts/k8s_health.py
