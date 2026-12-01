#!/usr/bin/env bash
# Deploy only the public Open-Meteo and DMI HTTP source connectors to the school Connect worker.
# The API requests need no secret. Kafka Connect must already be deployed and ready.
set -euo pipefail
cd "$(dirname "$0")/../.."

source infra/k8s/cluster/env.sh >/dev/null
kubectl rollout status deployment/kafka-connect -n bd-gr-05 --timeout=5m

log_file="$(mktemp)"
kubectl port-forward -n bd-gr-05 svc/kafka-connect 18083:8083 >"$log_file" 2>&1 &
port_forward_pid=$!
cleanup() {
  kill "$port_forward_pid" 2>/dev/null || true
  wait "$port_forward_pid" 2>/dev/null || true
  rm -f "$log_file"
}
trap cleanup EXIT

ready=0
for _ in $(seq 1 30); do
  if curl -fsS http://127.0.0.1:18083/connectors >/dev/null 2>&1; then
    ready=1
    break
  fi
  if ! kill -0 "$port_forward_pid" 2>/dev/null; then
    cat "$log_file" >&2
    exit 1
  fi
  sleep 1
done
if [[ "$ready" -ne 1 ]]; then
  cat "$log_file" >&2
  echo "Kafka Connect did not become reachable through port-forward." >&2
  exit 1
fi

CONNECT_URL=http://127.0.0.1:18083 scripts/deploy_connectors.sh --weather-only
