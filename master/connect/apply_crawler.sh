#!/usr/bin/env bash
# Apply crawler.yaml, then set pod count and processes-per-pod from crawler.env.
set -euo pipefail

dir=$(cd "$(dirname "$0")" && pwd)
cd "$dir"

if [[ ! -f crawler.env ]]; then
  echo "missing $dir/crawler.env" >&2
  exit 1
fi
if [[ ! -f crawler.yaml ]]; then
  echo "missing $dir/crawler.yaml" >&2
  exit 1
fi

set -a
# shellcheck disable=SC1091
source "$dir/crawler.env"
set +a

if ! [[ "${PODS:-}" =~ ^[1-9][0-9]*$ ]]; then
  echo "PODS must be a positive integer" >&2
  exit 1
fi
if ! [[ "${WORKERS:-}" =~ ^[1-9][0-9]*$ ]]; then
  echo "WORKERS must be a positive integer" >&2
  exit 1
fi
total=$((PODS * WORKERS))

echo "Applying crawler: PODS=$PODS WORKERS=$WORKERS (total processes $total)"
kubectl apply -f "$dir/crawler.yaml"
kubectl -n crawl scale deployment/crawler --replicas="$PODS"
kubectl -n crawl set env deployment/crawler WORKERS="$WORKERS"
kubectl -n crawl rollout status deployment/crawler --timeout=300s
echo "Crawler rollout finished: PODS=$PODS WORKERS=$WORKERS"
