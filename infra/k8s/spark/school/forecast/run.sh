#!/usr/bin/env bash
# Run the forecast steps on the history box on the school cluster, in one pod (job.yaml).
#   run.sh FROM TO STEP...    STEP is lint, test, eta-data, eta-train, congestion-data,
#                             congestion-train, live (a dry live scoring run of the hour TO,
#                             yyyy-MM-ddTHH:mm) or job:NAME[:ARG] (spark/jobs/NAME.py FROM TO
#                             [ARG]); they run in the order given
# For example, the whole chain on August to November:
#   run.sh 2026-08-01 2026-11-27 eta-data eta-train congestion-data congestion-train
# port:STEP runs a step on the port box instead (source dma, the default folders and models),
# for a like-for-like comparison on the same arrivals and test hours.
# It packs spark/ and config/ from this working tree into the forecast-code ConfigMap, replaces a
# finished forecast-history Job (a running one is never touched), applies the new one and waits.
# Then it prints the FORECAST, [eta], [congestion] and training lines of the log.
set -euo pipefail
cd "$(dirname "$0")/../../../../.."

NAMESPACE=bd-gr-05
JOB=infra/k8s/spark/school/forecast/job.yaml
k="kubectl -n $NAMESPACE"
[[ $# -ge 3 ]] || { sed -n '2,13p' "$0" | sed 's/^# *//' >&2; exit 2; }
FROM=$1 TO=$2
shift 2
STEPS="$*"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
# kubectl on Windows (Git Bash) needs a Windows path
native() { if command -v cygpath >/dev/null; then cygpath -m "$1"; else echo "$1"; fi; }

tar czf "$tmp/code.tgz" --exclude=__pycache__ --exclude=.venv \
  spark/common spark/jobs spark/training spark/streaming spark/batch spark/tests config versions.env \
  ruff.toml spark/pyproject.toml
$k create configmap forecast-code --from-file=code.tgz="$(native "$tmp/code.tgz")" \
  --dry-run=client -o yaml | $k apply -f -

if $k get job forecast-history -o name 2>/dev/null | grep -q .; then
  state=$($k get job forecast-history \
    -o jsonpath='{range .status.conditions[?(@.status=="True")]}{.type} {end}')
  [[ "$state" == *Complete* || "$state" == *Failed* ]] ||
    { echo "forecast-history is still running; not touching it" >&2; exit 1; }
  $k delete job forecast-history --wait=true
fi

# The three env values that say set-by-run, in the order STEPS, FROM, TO.
awk -v s="$STEPS" -v f="$FROM" -v t="$TO" '
  /- name: STEPS/ { v = s } /- name: FROM/ { v = f } /- name: TO$/ { v = t }
  /value: set-by-run/ { sub(/set-by-run/, "\"" v "\"") }
  { print }' "$JOB" >"$tmp/job.yaml"
[[ $(grep -c 'set-by-run' "$tmp/job.yaml") -eq 0 ]] || { echo "placeholders left" >&2; exit 1; }
$k apply -f "$(native "$tmp/job.yaml")"
echo "applied forecast-history $FROM..$TO [$STEPS] at $(date -u +%FT%TZ)"

while :; do
  state=$($k get job forecast-history \
    -o jsonpath='{range .status.conditions[?(@.status=="True")]}{.type} {end}' 2>/dev/null || true)
  [[ "$state" == *Complete* || "$state" == *Failed* ]] && break
  sleep 60
done
echo "STATE $state at $(date -u +%FT%TZ)"
pod=$($k get pod -l one-off=forecast-history -o name | tail -n 1)
$k logs "$pod" | grep -E '^FORECAST |\[eta\]|\[congestion\]|:train_|passed|failed' || true
if [[ "$state" != *Complete* ]]; then $k logs "$pod" | tail -n 80; exit 1; fi
