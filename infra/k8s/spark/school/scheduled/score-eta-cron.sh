#!/usr/bin/env bash
# The score-eta CronJob on the school cluster (cronjob-score-eta.yaml): the live ETA every 15
# minutes, written to Cassandra for /forecast.
#   score-eta-cron.sh apply     create or update it from this folder, by its label; it stays suspended
#   score-eta-cron.sh resume    let it run: from the next quarter hour
#   score-eta-cron.sh suspend   stop new runs (a run in progress finishes)
#   score-eta-cron.sh status    the CronJob, its last Jobs and the newest run's [score-eta] lines
#   score-eta-cron.sh render    print what apply would send; needs no cluster
# Usually through make: make k8s-score-eta-cron ACTION=apply|resume|suspend|status
#
# apply and resume first check the node's root disk (the runbook's disk rule: Spark Jobs only with
# MIN_FREE_GIB free, default 2) and stop below it. resume also checks that the ETA tables exist
# (make k8s-eta-schema). A failed check changes nothing.
set -euo pipefail
cd "$(dirname "$0")/../../../../.."

NAMESPACE=bd-gr-05
FOLDER=infra/k8s/spark/school/scheduled
SELECTOR=scheduled=score-eta
NODE=leftover
MIN_FREE_GIB="${MIN_FREE_GIB:-2}"

usage() {
  sed -n '4,9p' "$0" | sed 's/^# *//' >&2
  exit 2
}

# Our own kubeconfig and namespace, never the default context.
connect() {
  source infra/k8s/cluster/env.sh >/dev/null
}

render() {
  kubectl kustomize "$FOLDER"
}

# Free root disk on the node, in GiB, from the kubelet's stats summary.
free_gib() {
  kubectl get --raw "/api/v1/nodes/$NODE/proxy/stats/summary" |
    python3 -c 'import json, sys; print("%.2f" % (json.load(sys.stdin)["node"]["fs"]["availableBytes"] / 2**30))'
}

check_disk() {
  local free
  free="$(free_gib)"
  if ! python3 -c "import sys; sys.exit(0 if $free >= $MIN_FREE_GIB else 1)"; then
    echo "Root disk on $NODE: $free GiB free, under $MIN_FREE_GIB GiB. Nothing changed." >&2
    exit 1
  fi
  echo "Root disk on $NODE: $free GiB free (at least $MIN_FREE_GIB GiB needed)."
}

check_tables() {
  local table
  for table in eta_runs_by_port eta_ships_by_run; do
    if ! kubectl -n "$NAMESPACE" exec cassandra-0 -- \
      cqlsh -e "DESCRIBE TABLE portcongestion.$table" >/dev/null 2>&1; then
      echo "Table portcongestion.$table is missing: run make k8s-eta-schema first. Nothing changed." >&2
      exit 1
    fi
  done
  echo "The ETA tables exist."
}

set_suspend() {
  kubectl -n "$NAMESPACE" patch cronjob score-eta --type merge -p "{\"spec\":{\"suspend\":$1}}"
}

status() {
  kubectl -n "$NAMESPACE" get cronjob score-eta \
    -o custom-columns='NAME:.metadata.name,SCHEDULE:.spec.schedule,SUSPEND:.spec.suspend,LAST SCHEDULE:.status.lastScheduleTime,LAST SUCCESS:.status.lastSuccessfulTime,IMAGE:.spec.jobTemplate.spec.template.spec.containers[0].image'
  kubectl -n "$NAMESPACE" get jobs -l "$SELECTOR" --sort-by=.metadata.creationTimestamp
  local newest
  newest="$(kubectl -n "$NAMESPACE" get pods -l "$SELECTOR" --sort-by=.metadata.creationTimestamp -o name | tail -n 1)"
  if [[ -n "$newest" ]]; then
    echo "== $newest"
    kubectl -n "$NAMESPACE" logs "$newest" | grep -F '[score-eta]' || true
  fi
}

[[ $# -eq 1 ]] || usage
case "$1" in
  apply)
    connect
    check_disk
    kubectl -n "$NAMESPACE" apply -k "$FOLDER" -l "$SELECTOR"
    echo "Applied; it is suspended. Start it with: make k8s-score-eta-cron ACTION=resume"
    ;;
  resume)
    connect
    check_disk
    check_tables
    set_suspend false
    echo "Resumed: the first run starts at the next quarter hour."
    ;;
  suspend)
    connect
    set_suspend true
    echo "Suspended: no new runs; a run in progress finishes."
    ;;
  status)
    connect
    status
    ;;
  render)
    render
    ;;
  *) usage ;;
esac
