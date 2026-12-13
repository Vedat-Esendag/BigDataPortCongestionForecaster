#!/usr/bin/env bash
# Run a one-off Job on the school cluster, without editing any YAML.
#   run-dma.sh load-dma   FROM TO   DMA zips -> /lake/landing/dma (refreshes load-dma-script)
#   run-dma.sh clean-dma  FROM TO   landing CSVs -> standardized + quarantine zones (waits)
#   run-dma.sh week-count FROM TO   independent count of the cleaned days (week-count-script)
#   run-dma.sh visits     FROM TO   standardized rows -> /lake/curated/visits, whole months (waits)
#   run-dma.sh load-cassandra       /lake/curated/visits -> the Cassandra visits tables (waits)
#   run-dma.sh dma-history FROM TO  DMA zips -> source=dma_history, raw deleted per day (#84)
#   run-dma.sh clean-dma-history FROM TO  landing CSVs -> history box, source=dma_history_main (waits)
#   run-dma.sh eta-data   FROM TO   that history box -> /lake/curated/eta_training_history_main (waits)
#   run-dma.sh train-eta            that table -> /models/eta-vedat, with the test check (waits)
#   run-dma.sh eta-check            the same check on the original table (read-only) (waits)
#   run-dma.sh eta-schema           the ETA tables in Cassandra, from cassandra/schema.cql (waits)
#   run-dma.sh score-eta            score the ships near port from the live feed -> Cassandra (waits)
#   run-dma.sh eta-monthly          full-year monthly backtest and model -> /models/eta-year (waits)
#   run-dma.sh result JOB           exit 1 unless JOB's newest Spark driver pod exited 0
#   run-dma.sh cleanup              save the finished drivers' logs, delete them and their claims
#   run-dma.sh render JOB FROM TO   print the Job that would be applied; needs no cluster
# FROM and TO are days (YYYY-MM-DD), both included. Usually through make, for example
#   make k8s-dma-load FROM=2026-10-01 TO=2026-10-07
# The Jobs live in one-off/ with DMA_FROM / DMA_TO set to a placeholder; this script renders
# the one Job, sets both, and applies it. A finished Job of the same name is replaced; a running
# one is never touched. The cluster-mode Spark jobs (SPARK_JOBS below) wait for the driver and
# fail unless it exited 0: their Job says Complete even when the driver failed.
set -euo pipefail
cd "$(dirname "$0")/../../../.."

NAMESPACE=bd-gr-05
ONE_OFF=infra/k8s/spark/school/one-off

usage() {
  sed -n '3,20p' "$0" | sed 's/^# *//' >&2
  exit 2
}

# The cluster-mode Spark jobs, which this script waits for and checks by their driver.
SPARK_JOBS=(clean-dma visits load-cassandra clean-dma-history eta-data train-eta eta-check score-eta eta-monthly)

# eta-monthly (#117) needs an image built from this commit or later: older ones have no monthly
# stage. And, like every Spark Job on school, 2 GiB free on the node's root disk (the runbook's
# disk rule).
MONTHLY_STAGE_COMMIT=9e01508
NODE=leftover
MIN_FREE_GIB="${MIN_FREE_GIB:-2}"
IMAGE_KUSTOMIZATION=infra/k8s/spark/school/image/kustomization.yaml

is_spark() {
  [[ " ${SPARK_JOBS[*]} " == *" $1 "* ]]
}

# The tag a job's own log lines start with: [<tag>].
log_tag() {
  case "$1" in
    clean-dma-history) echo clean-dma ;;
    eta-data) echo eta ;;
    eta-check) echo train-eta ;;
    *) echo "$1" ;;
  esac
}

# The container that reads DMA_FROM / DMA_TO, and the script ConfigMap each Job mounts.
container_of() {
  case "$1" in
    load-dma) echo load ;;
    clean-dma | visits | clean-dma-history | eta-data) echo submit ;;
    week-count) echo count ;;
    dma-history) echo history ;;
    *) usage ;;
  esac
}
script_of() {
  case "$1" in
    load-dma) echo "load-dma-script load_dma.py" ;;
    week-count) echo "week-count-script week_count.py" ;;
    dma-history) echo "dma-history-script dma_history.py load_dma.py" ;;
  esac
}

check_days() {
  python3 - "$1" "$2" <<'PY'
import sys
from datetime import date

try:
    first, last = (date.fromisoformat(d) for d in sys.argv[1:])
except ValueError as err:
    sys.exit(f"FROM and TO must be days like 2026-10-01: {err}")
if first > last:
    sys.exit(f"FROM ({first}) is after TO ({last})")
PY
}

render() {
  local job="$1" from="$2" to="$3" out
  check_days "$from" "$to"
  # Only the document labelled one-off: <job>, then both variables in its container. Both steps
  # run without a cluster.
  out="$(kubectl kustomize "$ONE_OFF" |
    awk -v want="one-off: $job" 'BEGIN { RS = "\n---\n" } index($0, "\n    " want "\n")' |
    kubectl set env --local -f - -c "$(container_of "$job")" -o yaml \
      "DMA_FROM=$from" "DMA_TO=$to")"
  if [[ "$(grep -c '^kind: Job$' <<<"$out")" -ne 1 ]]; then
    echo "expected exactly one Job labelled one-off=$job in $ONE_OFF" >&2
    exit 1
  fi
  if grep -q set-by-run-dma <<<"$out"; then
    echo "DMA_FROM / DMA_TO were not set in $job" >&2
    exit 1
  fi
  printf '%s\n' "$out"
}

# Our own kubeconfig and namespace, never the default context.
connect() {
  source infra/k8s/cluster/env.sh >/dev/null
}

# A Job's template can't change, so a finished Job of the same name has to go first.
replace_finished() {
  local job="$1" state
  if [[ -z "$(kubectl -n "$NAMESPACE" get job "$job" --ignore-not-found -o name)" ]]; then
    return
  fi
  state="$(kubectl -n "$NAMESPACE" get job "$job" \
    -o jsonpath='{range .status.conditions[?(@.status=="True")]}{.type} {end}')"
  if [[ "$state" != *Complete* && "$state" != *Failed* ]]; then
    echo "Job $job is still running; wait for it, or delete it yourself." >&2
    exit 1
  fi
  echo "Replacing the finished Job $job (${state% })."
  kubectl -n "$NAMESPACE" delete job "$job" --wait
}

run() {
  local job="$1" from="$2" to="$3" rendered cm
  rendered="$(render "$job" "$from" "$to")"
  connect
  if is_spark "$job"; then
    no_driver_left "$job"
  fi
  replace_finished "$job"
  cm="$(script_of "$job")"
  if [[ -n "$cm" ]]; then
    read -r name files <<<"$cm"
    from_files=()
    for file in $files; do from_files+=("--from-file=$file=scripts/$file"); done
    kubectl -n "$NAMESPACE" create configmap "$name" "${from_files[@]}" \
      --dry-run=client -o yaml |
      kubectl label --local -f - -o yaml "one-off=$job" app.kubernetes.io/part-of=port-forecaster |
      kubectl -n "$NAMESPACE" apply -f -
  fi
  kubectl -n "$NAMESPACE" apply -f - <<<"$rendered"
  echo "Started $job for $from to $to."
  if is_spark "$job"; then
    wait_driver "$job"
  else
    echo "Follow it with: kubectl -n $NAMESPACE logs -f job/$job"
  fi
}

# load-cassandra, train-eta, eta-check and score-eta take no days. load-cassandra's pod template
# ConfigMap goes with it, so each is applied from the kustomization by its label.
run_whole() {
  local job="$1"
  connect
  no_driver_left "$job"
  replace_finished "$job"
  kubectl -n "$NAMESPACE" apply -k "$ONE_OFF" -l "one-off=$job"
  echo "Started $job."
  wait_driver "$job"
}

# The ETA tables (#78): a cqlsh Job and its own schema ConfigMap, applied by their label. Not a
# Spark job: it is done when the Job is, and its log lists the tables.
run_schema() {
  local job=eta-schema
  connect
  replace_finished "$job"
  kubectl -n "$NAMESPACE" apply -k "$ONE_OFF" -l "one-off=$job"
  echo "Started $job; waiting for it to finish."
  if ! kubectl -n "$NAMESPACE" wait --for=condition=complete "job/$job" --timeout=900s; then
    kubectl -n "$NAMESPACE" logs "job/$job" | tail -n 20 >&2 || true
    fail "$job did not complete."
  fi
  kubectl -n "$NAMESPACE" logs "job/$job"
  echo "OK: $job complete."
}

# Free root disk on the node, in GiB, from the kubelet's stats summary (as score-eta-cron.sh).
free_gib() {
  kubectl get --raw "/api/v1/nodes/$NODE/proxy/stats/summary" |
    python3 -c 'import json, sys; print("%.2f" % (json.load(sys.stdin)["node"]["fs"]["availableBytes"] / 2**30))'
}

check_disk() {
  local free
  free="$(free_gib)"
  if ! python3 -c "import sys; sys.exit(0 if $free >= $MIN_FREE_GIB else 1)"; then
    echo "Root disk on $NODE: $free GiB free, under $MIN_FREE_GIB GiB. Nothing started." >&2
    exit 1
  fi
  echo "Root disk on $NODE: $free GiB free (at least $MIN_FREE_GIB GiB needed)."
}

# The pinned spark-jobs image (newTag) must contain commit $1: it is built from a commit of main,
# and that commit must have $1 among its ancestors. Checked in this checkout, so fetch first.
check_image_has() {
  local tag
  tag="$(awk '/newTag:/ {print $2}' "$IMAGE_KUSTOMIZATION")"
  if ! git rev-parse --quiet --verify "$tag^{commit}" >/dev/null; then
    echo "The pinned image's commit $tag is not in this checkout: git fetch origin, then retry." >&2
    exit 1
  fi
  if ! git merge-base --is-ancestor "$1" "$tag"; then
    echo "The pinned image spark-jobs:$tag was built before $1, so it lacks that code." \
      "Pin a newer image first. Nothing started." >&2
    exit 1
  fi
  echo "The pinned image spark-jobs:$tag contains $1."
}

no_driver_left() {
  if [[ -n "$(kubectl -n "$NAMESPACE" get pod -l "spark-role=driver,spark-job=$1" -o name)" ]]; then
    echo "A $1 driver pod from an earlier run is still there: make k8s-dma-cleanup first." >&2
    exit 1
  fi
}

# The result of a cluster-mode Spark job is its driver's exit code. The Job only runs
# spark-submit, which ends 0 when the driver fails: on 3 Dec 2026 load-cassandra's driver exited 1
# on its first line and the Job said Complete. So never read success from the Job.
DRIVER_CONTAINER=spark-kubernetes-driver

wait_driver() {
  local job="$1" state
  echo "Waiting for $job (Ctrl-C stops the waiting, not the job; then: make k8s-spark-result JOB=$job)."
  echo "Its log: kubectl -n $NAMESPACE logs -f -l spark-role=driver,spark-job=$job | grep -F '[$(log_tag "$job")]'"
  while :; do
    state="$(kubectl -n "$NAMESPACE" get job "$job" \
      -o jsonpath='{range .status.conditions[?(@.status=="True")]}{.type} {end}' || true)"
    [[ "$state" == *Complete* || "$state" == *Failed* ]] && break
    sleep 10
  done
  result "$job"
}

result() {
  local job="$1" pod code phase
  pod="$(kubectl -n "$NAMESPACE" get pod -l "spark-role=driver,spark-job=$job" \
    --sort-by=.metadata.creationTimestamp -o name | tail -n 1)"
  if [[ -z "$pod" ]]; then
    fail "$job has no driver pod: spark-submit never started one, or it was cleaned up." \
      "See: kubectl -n $NAMESPACE logs job/$job"
  fi
  code="$(kubectl -n "$NAMESPACE" get "$pod" -o jsonpath="{.status.containerStatuses[?(@.name==\"$DRIVER_CONTAINER\")].state.terminated.exitCode}")"
  if [[ -z "$code" ]]; then
    phase="$(kubectl -n "$NAMESPACE" get "$pod" -o jsonpath='{.status.phase}')"
    if [[ "$phase" == Failed ]]; then # evicted or lost: a phase but no exit code
      fail "$job FAILED: driver ${pod#pod/} is Failed without an exit code" \
        "($(kubectl -n "$NAMESPACE" get "$pod" -o jsonpath='{.status.reason}'))."
    fi
    echo "${pod#pod/} has not finished yet ($phase)." >&2
    exit 1
  fi
  kubectl -n "$NAMESPACE" logs "$pod" | grep -F "[$(log_tag "$job")]" || true
  if [[ "$code" != 0 ]]; then
    kubectl -n "$NAMESPACE" logs "$pod" | tail -n 15 >&2
    fail "$job FAILED: driver ${pod#pod/} exited $code (whatever the Job says)." \
      "Its log is above; make k8s-dma-cleanup saves it under data/logs/dma/ and deletes the pod."
  fi
  echo "OK: $job driver ${pod#pod/} exited 0. Next: make k8s-dma-cleanup"
}

fail() {
  {
    echo
    echo "########################################################################"
    printf '#### %s\n' "$@"
    echo "########################################################################"
  } >&2
  exit 1
}

# Spark's own clean-up needs deletecollection, which the spark Role can't have (base/spark/role.yaml).
# The driver pod owns its executor pods, their Services, ConfigMaps and claims, which all carry
# its spark-app-selector label; the pods and claims are deleted here by that label, so no claim is
# left waiting for the garbage collector. The driver's log goes with it, and it is the only record
# of lost tasks and executor OOMs (the load logs in the lake don't have them), so it is saved
# first, under data/ (not in git), with the driver's exit code.
LOG_DIR=data/logs/dma

cleanup() {
  local drivers="spark-role=driver,spark-job in ($(
    IFS=,
    echo "${SPARK_JOBS[*]}"
  ))"
  local finished=(-l "$drivers"
    --field-selector=status.phase!=Running,status.phase!=Pending) pod log code app
  local failed=()
  connect
  for pod in $(kubectl -n "$NAMESPACE" get pod "${finished[@]}" -o name); do
    mkdir -p "$LOG_DIR"
    log="$LOG_DIR/${pod#pod/}.log"
    kubectl -n "$NAMESPACE" logs "$pod" >"$log"
    code="$(kubectl -n "$NAMESPACE" get "$pod" -o jsonpath="{.status.containerStatuses[?(@.name==\"$DRIVER_CONTAINER\")].state.terminated.exitCode}")"
    app="$(kubectl -n "$NAMESPACE" get "$pod" -o jsonpath='{.metadata.labels.spark-app-selector}')"
    echo "Saved $log: exit code ${code:-unknown}, $(grep -c 'Lost task' "$log" || true) lost tasks," \
      "$(grep -c 'Lost task.*OutOfMemoryError' "$log" || true) of them OOM."
    [[ "$code" == 0 ]] || failed+=("${pod#pod/} exited ${code:-unknown}, log in $log")
    if [[ -n "$app" ]]; then
      kubectl -n "$NAMESPACE" delete pod,pvc -l "spark-app-selector=$app" --wait
    else
      kubectl -n "$NAMESPACE" delete "$pod" --wait
    fi
  done
  if [[ -n "$(kubectl -n "$NAMESPACE" get pod -l "$drivers" -o name)" ]]; then
    echo "A driver of ${SPARK_JOBS[*]} is still running; it was left alone." >&2
  fi
  if ((${#failed[@]})); then
    fail "Cleaned up, but these drivers had FAILED:" "${failed[@]}"
  fi
}

case "${1:-}" in
  load-dma | clean-dma | week-count | visits | dma-history | clean-dma-history | eta-data)
    [[ $# -eq 3 ]] || usage
    run "$@"
    ;;
  load-cassandra | train-eta | eta-check | score-eta)
    [[ $# -eq 1 ]] || usage
    run_whole "$1"
    ;;
  eta-schema)
    [[ $# -eq 1 ]] || usage
    run_schema
    ;;
  eta-monthly)
    [[ $# -eq 1 ]] || usage
    connect
    check_disk
    check_image_has "$MONTHLY_STAGE_COMMIT"
    run_whole "$1"
    ;;
  result)
    [[ $# -eq 2 ]] || usage
    connect
    result "$2"
    ;;
  render)
    [[ $# -eq 4 ]] || usage
    container_of "$2" >/dev/null
    render "$2" "$3" "$4"
    ;;
  cleanup)
    [[ $# -eq 1 ]] || usage
    cleanup
    ;;
  *) usage ;;
esac
