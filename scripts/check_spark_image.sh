#!/usr/bin/env bash
# The standard check of a pushed Spark image, before its tag goes into
# infra/k8s/spark/school/image/kustomization.yaml:
#   1. the manifest can be fetched with an anonymous token (the school cluster has no pull secret)
#   2. docker pull works with no credentials at all
#   3. inside the image: the Python version, cassandra-driver imports, and every job in
#      spark/jobs answers --help through spark-submit with common.zip, so its imports resolve on
#      the image's Python (3.10), not only on the newer Python the tests run on; the same for
#      spark/training with training.zip; selection.json is there; GIT_SHA names a clean commit
#
# Usage:  scripts/check_spark_image.sh ghcr.io/vedat-esendag/spark-jobs:<tag>
#         (or: make spark-image-check TAG=<tag>)
# Prints one line per job and exits 1 if any check fails. Read-only: it pulls, never pushes.
set -euo pipefail

image="${1:?usage: $0 <registry>/<name>:<tag>}"
ref="${image%:*}"
tag="${image##*:}"
registry="${ref%%/*}"
repo="${ref#*/}"
failed=0

echo "== $image"

# 1. Anonymous manifest fetch (ghcr.io token endpoint, no credentials).
token="$(curl -fsS "https://${registry}/token?scope=repository:${repo}:pull" |
  python3 -c 'import json, sys; print(json.load(sys.stdin)["token"])')"
status="$(curl -sS -o /dev/null -w '%{http_code}' \
  -H "Authorization: Bearer ${token}" \
  -H 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.oci.image.manifest.v1+json' \
  "https://${registry}/v2/${repo}/manifests/${tag}")"
echo "anonymous manifest fetch: HTTP ${status}"
[ "$status" = 200 ] || failed=1

# 2. Pull with an empty Docker config, so no stored login can help. The config folder also holds
# the current Docker context, so keep talking to the same daemon: without DOCKER_HOST, an empty
# config falls back to /var/run/docker.sock, which OrbStack and Docker Desktop contexts don't use.
docker_host="${DOCKER_HOST:-$(docker context inspect --format '{{.Endpoints.docker.Host}}')}"
empty_config="$(mktemp -d)"
trap 'rm -rf "$empty_config"' EXIT
DOCKER_CONFIG="$empty_config" DOCKER_HOST="$docker_host" \
  docker pull -q --platform linux/amd64 "$image" >/dev/null
echo "anonymous pull: ok, digest $(docker image inspect --format '{{index .RepoDigests 0}}' "$image" | sed 's/.*@//')"

# 3. Inside the image.
docker run --rm --platform linux/amd64 --entrypoint bash "$image" -c '
  cd /opt/app/spark
  failed=0
  echo "python: $(python3 --version 2>&1)"
  if v="$(python3 -c "import cassandra.cluster, cassandra.concurrent, cassandra; print(cassandra.__version__)" 2>&1)"; then
    echo "cassandra-driver: $v"
  else
    echo "cassandra-driver: FAIL $v"; failed=1
  fi
  # A job that imports from jobs/ (check_source_order.py) only runs locally through make r1-order,
  # which adds a jobs.zip; it gets the same here, and its line says so.
  python3 -m zipfile -c /tmp/jobs.zip jobs
  for job in jobs/*.py; do
    [ "$job" = jobs/__init__.py ] && continue
    py_files=dist/common.zip note=""
    if grep -qE "^(from|import) jobs[. ]" "$job"; then
      py_files=dist/common.zip,/tmp/jobs.zip note=" (with jobs.zip, as make r1-order)"
    fi
    # A job that runs training code (score_eta.py, #78) gets training.zip, as its school Job does.
    if grep -qE "^(from|import) training[. ]" "$job"; then
      py_files=dist/common.zip,dist/training.zip note=" (with training.zip)"
    fi
    if out="$(/opt/spark/bin/spark-submit --py-files "$py_files" "$job" --help 2>&1)"; then
      echo "ok    $job --help$note"
    else
      echo "FAIL  $job --help$note"; echo "$out" | grep -v WARN | tail -5 | sed "s/^/      /"
      failed=1
    fi
  done
  # The training scripts (#77) run with training.zip next to common.zip, as the school Job does.
  for job in training/*.py; do
    [ "$job" = training/__init__.py ] && continue
    if out="$(/opt/spark/bin/spark-submit --py-files dist/common.zip,dist/training.zip "$job" --help 2>&1)"; then
      echo "ok    $job --help (with training.zip)"
    else
      echo "FAIL  $job --help"; echo "$out" | grep -v WARN | tail -5 | sed "s/^/      /"
      failed=1
    fi
  done
  if [ -s /opt/app/docs/eta/results/selection.json ]; then
    echo "selection.json: ok"
  else
    echo "selection.json: FAIL missing"; failed=1
  fi
  echo "GIT_SHA: ${GIT_SHA:-unset}"
  case "${GIT_SHA:-unknown}" in unknown | *-dirty) echo "GIT_SHA: FAIL not a clean commit"; failed=1 ;; esac
  exit $failed
' || failed=1

if [ "$failed" = 0 ]; then echo "== all checks passed"; else echo "== FAILED"; fi
exit "$failed"
