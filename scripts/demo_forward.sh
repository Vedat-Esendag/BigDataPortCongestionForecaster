#!/usr/bin/env bash
# Keep a port-forward to the school cluster open for the demo, and start it again when it drops.
#
# It runs only these kubectl commands: kubectl config get-contexts, kubectl get and
# kubectl port-forward. It changes nothing on the cluster and never switches your kubectl context
# (the context is passed on every call). Stop it with Ctrl+C.
#
# Usage:
#   scripts/demo_forward.sh
#       Case (a): svc/dashboard on http://localhost:8080 (page and API through one forward).
#   TARGET=svc/cassandra LPORT=19042 RPORT=9042 HEALTH=none scripts/demo_forward.sh
#       Case B1: school's Cassandra on local port 19042. Never curl or nc that port.
#
# Needs only kubectl, curl and lsof. Works with the bash 3.2 and BSD tools that macOS ships.
set -u

CONTEXT="${CONTEXT:-bd-gr-05-context}"
NS=bd-gr-05
TARGET="${TARGET:-svc/dashboard}"
LPORT="${LPORT:-8080}"
RPORT="${RPORT:-8080}"
# The health check asks the dashboard's own page, not /api/ready. /api/ready fails whenever
# Cassandra is slow, and restarting the tunnel cannot fix Cassandra. "/" tests only the tunnel and
# the dashboard pod. Use HEALTH=none to never probe (needed for Cassandra, see below).
HEALTH="${HEALTH:-http://127.0.0.1:${LPORT}/}"
LOG="${TMPDIR:-/tmp}/demo-forward.log"

# Every kubectl call goes through k() or the port-forward line below, and both name the context
# and the namespace.
k() { kubectl --context "$CONTEXT" -n "$NS" --request-timeout=10s "$@"; }
say() { echo "$(date +%H:%M:%S) $*"; }

# 1. Checks before starting.
kubectl --context "$CONTEXT" -n "$NS" config get-contexts "$CONTEXT" >/dev/null 2>&1 \
  || { say "no context $CONTEXT in your kubeconfig"; exit 1; }
# A failed "get": say what it means from kubectl's own error text. Only a timeout or a connection
# error points at the VPN.
fail_get() {
  case "$1" in
    *NotFound*|*"not found"*)
      say "$2 is not in namespace $NS (context $CONTEXT)" ;;
    *"Unable to connect"*|*"i/o timeout"*|*"context deadline exceeded"*|*"Client.Timeout"*|*"(Timeout)"*|*"TLS handshake timeout"*|*"connection refused"*|*"no route to host"*|*"network is unreachable"*|*"no such host"*)
      say "the school API server does not answer: is the VPN on?" ;;
    *)
      say "$(printf '%s\n' "$1" | head -n 1)" ;;
  esac
  exit 1
}
need() { out=$(k get "$1" -o name 2>&1) || fail_get "$out" "$1"; }

need "$TARGET"
# The api and dashboard checks apply only to the dashboard case.
if [ "$TARGET" = svc/dashboard ]; then
  for d in api dashboard; do
    # Read the number from stdout only, so a kubectl warning cannot end up in it. If the get fails,
    # need() asks again and says why (missing, or no answer).
    r=$(k get deploy/"$d" -o jsonpath='{.status.readyReplicas}' 2>/dev/null) || need "deploy/$d"
    case "$r" in ''|*[!0-9]*) r=0 ;; esac
    [ "$r" -ge 1 ] || { say "deployment $d has no ready pod"; exit 1; }
  done
fi
if lsof -iTCP:"$LPORT" -sTCP:LISTEN >/dev/null 2>&1; then
  say "local port $LPORT is already in use"
  exit 1
fi

# 2. Forward, watch, restart.
pf=""
trap '[ -n "$pf" ] && kill "$pf" 2>/dev/null; exit 0' INT TERM HUP
say "forwarding $TARGET to 127.0.0.1:$LPORT (log: $LOG). Ctrl+C stops it."
while true; do
  kubectl --context "$CONTEXT" -n "$NS" port-forward --address 127.0.0.1 "$TARGET" "$LPORT:$RPORT" >"$LOG" 2>&1 &
  pf=$!
  sleep 3
  fails=0
  while kill -0 "$pf" 2>/dev/null; do
    if [ "$HEALTH" = none ]; then
      # Never probe: Cassandra resets any connection that is not CQL, and kubectl port-forward
      # gives up on the first reset. Only restart when kubectl itself exits.
      sleep 10
      continue
    fi
    if curl -sf --max-time 5 "$HEALTH" >/dev/null 2>&1; then
      fails=0
    else
      fails=$((fails + 1))
      say "no answer from $HEALTH ($fails of 3)"
    fi
    if [ "$fails" -ge 3 ]; then
      kill "$pf" 2>/dev/null
      break
    fi
    sleep 15
  done
  wait "$pf" 2>/dev/null
  say "port-forward stopped; restarting in 2 s"
  sleep 2
done
