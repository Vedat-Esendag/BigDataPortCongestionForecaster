#!/usr/bin/env bash
# Run a DMA one-off Job on the school cluster for a range of days, without editing any YAML.
#   run-dma.sh load-dma   FROM TO   DMA zips -> /lake/landing/dma (refreshes load-dma-script)
#   run-dma.sh clean-dma  FROM TO   landing CSVs -> standardized + quarantine zones
#   run-dma.sh week-count FROM TO   independent count of the cleaned days (week-count-script)
#   run-dma.sh visits     FROM TO   standardized rows -> /lake/curated/visits, whole months (#20)
#   run-dma.sh cleanup              save finished clean-dma / visits driver logs, then delete them
#   run-dma.sh render JOB FROM TO   print the Job that would be applied; needs no cluster
# FROM and TO are days (YYYY-MM-DD), both included. Usually through make, for example
#   make k8s-dma-load FROM=2026-10-01 TO=2026-10-07
# The Jobs live in one-off/ with DMA_FROM / DMA_TO set to a placeholder; this script renders
# the one Job, sets both, and applies it. A finished Job of the same name is replaced; a running
# one is never touched.
set -euo pipefail
cd "$(dirname "$0")/../../../.."

NAMESPACE=bd-gr-05
ONE_OFF=infra/k8s/spark/school/one-off

usage() {
  sed -n '3,10p' "$0" | sed 's/^# *//' >&2
  exit 2
}

# The container that reads DMA_FROM / DMA_TO, and the script ConfigMap each Job mounts.
container_of() {
  case "$1" in
    load-dma) echo load ;;
    clean-dma | visits) echo submit ;;
    week-count) echo count ;;
    *) usage ;;
  esac
}
script_of() {
  case "$1" in
    load-dma) echo "load-dma-script load_dma.py" ;;
    week-count) echo "week-count-script week_count.py" ;;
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
  if [[ "$job" == clean-dma || "$job" == visits ]] &&
    [[ -n "$(kubectl -n "$NAMESPACE" get pod -l "spark-role=driver,spark-job=$job" -o name)" ]]; then
    echo "A $job driver pod from an earlier run is still there: make k8s-dma-cleanup first." >&2
    exit 1
  fi
  replace_finished "$job"
  cm="$(script_of "$job")"
  if [[ -n "$cm" ]]; then
    read -r name file <<<"$cm"
    kubectl -n "$NAMESPACE" create configmap "$name" --from-file="$file=scripts/$file" \
      --dry-run=client -o yaml | kubectl -n "$NAMESPACE" apply -f -
  fi
  kubectl -n "$NAMESPACE" apply -f - <<<"$rendered"
  echo "Started $job for $from to $to. Follow it with:"
  if [[ "$job" == clean-dma ]]; then
    echo "  kubectl -n $NAMESPACE logs -f -l spark-role=driver,spark-job=clean-dma | grep clean-dma"
    echo "and once it has finished: make k8s-dma-cleanup"
  elif [[ "$job" == visits ]]; then
    echo "  kubectl -n $NAMESPACE logs -f -l spark-role=driver,spark-job=visits | grep '\[visits\]'"
    echo "and once it has finished: make k8s-dma-cleanup"
  else
    echo "  kubectl -n $NAMESPACE logs -f job/$job"
  fi
}

# Spark's own clean-up needs deletecollection, which the spark Role can't have (base/spark/role.yaml).
# Deleting the driver pod removes everything it owns: executor pods, their Services, ConfigMaps
# and claims. The driver's log goes with it, and it is the only record of lost tasks and executor
# OOMs (the load logs in the lake don't have them), so it is saved first, under data/ (not in git).
LOG_DIR=data/logs/dma

cleanup() {
  local drivers='spark-role=driver,spark-job in (clean-dma,visits)'
  local finished=(-l "$drivers"
    --field-selector=status.phase!=Running,status.phase!=Pending) pod log
  connect
  for pod in $(kubectl -n "$NAMESPACE" get pod "${finished[@]}" -o name); do
    mkdir -p "$LOG_DIR"
    log="$LOG_DIR/${pod#pod/}.log"
    kubectl -n "$NAMESPACE" logs "$pod" >"$log"
    echo "Saved $log: $(grep -c 'Lost task' "$log" || true) lost tasks," \
      "$(grep -c 'Lost task.*OutOfMemoryError' "$log" || true) of them OOM."
  done
  kubectl -n "$NAMESPACE" delete pod "${finished[@]}"
  if [[ -n "$(kubectl -n "$NAMESPACE" get pod -l "$drivers" -o name)" ]]; then
    echo "A clean-dma or visits driver is still running; it was left alone." >&2
  fi
}

case "${1:-}" in
  load-dma | clean-dma | week-count | visits)
    [[ $# -eq 3 ]] || usage
    run "$@"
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
