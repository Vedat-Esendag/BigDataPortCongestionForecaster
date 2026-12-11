#!/usr/bin/env bash
# Deploy our stack to the course cluster, and nothing else.
#   infra/k8s/deploy.sh diff [school|spark]     show what would change
#   infra/k8s/deploy.sh apply [school|spark]    apply it
# school (the default) is infra/k8s/overlays/school; spark is infra/k8s/spark/school, the Spark
# settings and the four recorders (never the one-off Jobs). SELECTOR=<label selector> limits the
# diff or apply to the objects with those labels, for example one recorder:
#   SELECTOR=spark-job=kafka-to-lake-ais-position infra/k8s/deploy.sh apply spark
#
# The team token can also change other groups' namespaces and cluster-wide objects, so before
# anything reaches the cluster this checks that every object is namespaced and in bd-gr-05.
set -euo pipefail
cd "$(dirname "$0")/../.."

NAMESPACE=bd-gr-05
action="${1:-diff}"
target="${2:-school}"
selector=()
[[ -n "${SELECTOR:-}" ]] && selector=(-l "$SELECTOR")

case "$target" in
  school) folder=infra/k8s/overlays/school ;;
  spark) folder=infra/k8s/spark/school ;;
  *)
    echo "usage: $0 diff|apply [school|spark]" >&2
    exit 2
    ;;
esac

source infra/k8s/cluster/env.sh >/dev/null

rendered="$(kubectl kustomize "$folder")"

# kind and namespace of every object, one per line
objects="$(kubectl create --dry-run=client -o jsonpath='{.kind}{"\t"}{.metadata.namespace}{"\n"}' -f - <<<"$rendered")"
bad="$(awk -F'\t' -v ns="$NAMESPACE" '$2 != ns' <<<"$objects")"
if [[ -n "$bad" ]]; then
  echo "Refusing to deploy: these objects are cluster-wide or outside $NAMESPACE:" >&2
  echo "$bad" >&2
  exit 1
fi

case "$action" in
  diff)
    # The server checks a RoleBinding against its Role, which a diff never creates. Until the
    # first apply has created the spark Role, leave its RoleBinding out of the diff.
    if ! kubectl get role spark -n "$NAMESPACE" >/dev/null 2>&1; then
      echo "(spark RoleBinding left out of the diff: it is created right after its Role on apply)" >&2
      rendered="$(awk 'BEGIN { RS = "\n---\n"; ORS = "\n---\n" } !/(^|\n)kind: RoleBinding\n/' <<<"$rendered")"
    fi
    kubectl diff -n "$NAMESPACE" ${selector[@]+"${selector[@]}"} -f - <<<"$rendered" || [[ $? -eq 1 ]] # 1 means "there are differences"
    ;;
  apply)
    kubectl apply -n "$NAMESPACE" ${selector[@]+"${selector[@]}"} -f - <<<"$rendered"
    ;;
  *)
    echo "usage: $0 diff|apply [school|spark]" >&2
    exit 2
    ;;
esac
