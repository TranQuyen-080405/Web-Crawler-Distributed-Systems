#!/usr/bin/env bash
# Send URLs to crawl-urls, wait until the crawler finishes, then write one
# summary JSON on the master: output/kube-crawl-<PODS>x<WORKERS>.json
source "$(dirname -- "${BASH_SOURCE[0]}")/../setup/common.sh"
set -euo pipefail

OUT_DIR="$ROOT/output"
NAMESPACE=crawl
APP=crawler
REMOTE_PAGES=/opt/crawler/outputs/pages
TIMEOUT_SEC=1800
POLL_SEC=5
NO_COLLECT=0

seed_args=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --no-collect) NO_COLLECT=1; shift ;;
    --timeout)
      TIMEOUT_SEC="${2:-}"
      [[ "$TIMEOUT_SEC" =~ ^[1-9][0-9]*$ ]] || { echo "--timeout must be a positive integer" >&2; exit 1; }
      shift 2
      ;;
    --poll)
      POLL_SEC="${2:-}"
      [[ "$POLL_SEC" =~ ^[1-9][0-9]*$ ]] || { echo "--poll must be a positive integer" >&2; exit 1; }
      shift 2
      ;;
    *) seed_args+=("$1"); shift ;;
  esac
done

crawler_pods() {
  kubectl -n "$NAMESPACE" get pods -l "app=$APP" \
    --field-selector=status.phase=Running \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'
}

deployment_pods() {
  kubectl -n "$NAMESPACE" get deploy "$APP" -o jsonpath='{.spec.replicas}'
}

deployment_workers() {
  kubectl -n "$NAMESPACE" get deploy "$APP" \
    -o jsonpath='{range .spec.template.spec.containers[0].env[?(@.name=="WORKERS")]}{.value}{end}'
}

count_new_remote_files() {
  local since="$1" total=0 pod count
  while IFS= read -r pod; do
    [[ -n "$pod" ]] || continue
    count="$(kubectl -n "$NAMESPACE" exec "$pod" -- \
      sh -c "if [ -d '$REMOTE_PAGES' ]; then find '$REMOTE_PAGES' -type f -name '*.json' -newermt '@$since' | wc -l; else echo 0; fi" \
      | tr -d '[:space:]')"
    [[ "$count" =~ ^[0-9]+$ ]] || count=0
    total=$((total + count))
  done < <(crawler_pods)
  echo "$total"
}

crawler_lag_total() {
  kubectl exec -n kafka kafka-0 -- \
    /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 \
    --describe --group crawler 2>/dev/null \
    | awk 'NR > 1 && $6 ~ /^[0-9]+$/ { s += $6 } END { print s+0 }'
}

wait_until_done() {
  local expected="$1" since="$2" started now elapsed files lag
  started="$(date +%s)"
  echo "Waiting for crawl: ${expected} new page file(s), timeout ${TIMEOUT_SEC}s."
  while true; do
    now="$(date +%s)"
    elapsed=$((now - started))
    if (( elapsed > TIMEOUT_SEC )); then
      echo "Timed out after ${TIMEOUT_SEC}s while waiting for crawl." >&2
      exit 1
    fi
    files="$(count_new_remote_files "$since")"
    lag="$(crawler_lag_total)"
    echo "elapsed=${elapsed}s new_files=${files}/${expected} lag=${lag}"
    if (( files >= expected && lag == 0 )); then
      echo "Crawl finished."
      return 0
    fi
    sleep "$POLL_SEC"
  done
}

# Pull this run's page files into $1/<pod>/..., and write $1/pods.jsonl metadata.
collect_staging() {
  local since="$1" stage="$2" pod node tmp_pod count
  mkdir -p "$stage"
  : > "$stage/pods.tsv"

  mapfile -t pods < <(crawler_pods)
  if [[ ${#pods[@]} -eq 0 ]]; then
    echo "No Running crawler pods in namespace $NAMESPACE." >&2
    exit 1
  fi

  for pod in "${pods[@]}"; do
    [[ -n "$pod" ]] || continue
    node="$(kubectl -n "$NAMESPACE" get pod "$pod" -o jsonpath='{.spec.nodeName}')"
    tmp_pod="$stage/$pod"
    mkdir -p "$tmp_pod"
    echo "Collecting new files from pod $pod on $node"
    kubectl -n "$NAMESPACE" exec "$pod" -- \
      sh -c "mkdir -p /tmp/collect-pages && rm -rf /tmp/collect-pages/*; if [ -d '$REMOTE_PAGES' ]; then find '$REMOTE_PAGES' -type f -name '*.json' -newermt '@$since' -exec cp {} /tmp/collect-pages/ \; ; fi; if [ -n \"\$(ls -A /tmp/collect-pages 2>/dev/null)\" ]; then tar -C /tmp -cf - collect-pages; else tar -cf - --files-from /dev/null; fi" \
      | tar -C "$tmp_pod" -xf -
    if [[ -d "$tmp_pod/collect-pages" ]]; then
      count="$(find "$tmp_pod/collect-pages" -type f -name '*.json' | wc -l | tr -d '[:space:]')"
    else
      count=0
      mkdir -p "$tmp_pod/collect-pages"
    fi
    echo "  $count file(s) from $pod"
    printf '%s\t%s\t%s\n' "$pod" "$node" "$count" >> "$stage/pods.tsv"
  done
}

build_summary() {
  local stage="$1" requested="$2" pods_n="$3" workers_n="$4" total_time="$5" out_file="$6"
  "$ROOT/.venv/bin/python" - "$stage" "$requested" "$pods_n" "$workers_n" "$total_time" "$out_file" <<'PY'
import json
import sys
from pathlib import Path

stage = Path(sys.argv[1])
requested = int(sys.argv[2])
pods_n = int(sys.argv[3])
workers_n = int(sys.argv[4])
total_time = float(sys.argv[5])
out_file = Path(sys.argv[6])

items = []
pod_runs = []
succeeded = failed = blocked = other = 0

for line in (stage / "pods.tsv").read_text(encoding="utf-8").splitlines():
    if not line.strip():
        continue
    pod, node, _count = line.split("\t")
    page_dir = stage / pod / "collect-pages"
    pod_items = []
    mtimes = []
    pod_ok = pod_fail = pod_blocked = pod_other = 0
    if page_dir.is_dir():
        for path in sorted(page_dir.glob("*.json")):
            mtimes.append(path.stat().st_mtime)
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                pod_other += 1
                other += 1
                continue
            status = data.get("status")
            code = data.get("status_code")
            item = {
                "url": data.get("url"),
                "status": status,
                "status_code": code,
                "title": data.get("title"),
                "pod": pod,
                "node": node,
            }
            if data.get("error"):
                item["error"] = data["error"]
            pod_items.append(item)
            items.append(item)
            if status == "done" and isinstance(code, int) and 200 <= code < 300:
                pod_ok += 1
                succeeded += 1
            elif status == "failed":
                pod_fail += 1
                failed += 1
            elif status == "blocked":
                pod_blocked += 1
                blocked += 1
            else:
                pod_other += 1
                other += 1
    if mtimes:
        pod_time = round(max(mtimes) - min(mtimes), 4)
    else:
        pod_time = 0.0
    pod_runs.append(
        {
            "pod": pod,
            "node": node,
            "links": len(pod_items),
            "succeeded": pod_ok,
            "failed": pod_fail,
            "blocked": pod_blocked,
            "other": pod_other,
            "time_seconds": pod_time,
        }
    )

total = len(items)
summary = {
    "name": f"kube-crawl-{pods_n}x{workers_n}",
    "pods": pods_n,
    "workers_per_pod": workers_n,
    "requested": requested,
    "total": total,
    "succeeded": succeeded,
    "failed": failed,
    "blocked": blocked,
    "other": other,
    "total_time_seconds": round(total_time, 4),
    "average_time_per_link_seconds": round(total_time / total, 4) if total else 0.0,
    "pod_runs": pod_runs,
    "items": items,
}
out_file.parent.mkdir(parents=True, exist_ok=True)
out_file.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
print(out_file)
print(f"requested={requested} total={total} succeeded={succeeded} failed={failed}")
print(f"total_time_seconds={summary['total_time_seconds']}")
for row in pod_runs:
    print(
        f"pod={row['pod']} node={row['node']} links={row['links']} "
        f"time_seconds={row['time_seconds']}"
    )
PY
}

send_log="$(mktemp)"
stage=""
cleanup() {
  rm -f "$send_log"
  [[ -n "$stage" && -d "$stage" ]] && rm -rf "$stage"
}
trap cleanup EXIT

since=$(( $(date +%s) - 2 ))
set +e
"$ROOT/.venv/bin/python" "$ROOT/logic/seed.py" "${seed_args[@]}" 2>&1 | tee "$send_log"
seed_rc=${PIPESTATUS[0]}
set -e
if [[ "$seed_rc" -ne 0 ]]; then
  exit "$seed_rc"
fi

sent="$(awk '/^Sent [0-9]+ unique URLs$/ { print $2; exit }' "$send_log")"
if [[ -z "$sent" ]]; then
  echo "Could not read how many URLs were sent." >&2
  exit 1
fi
if [[ "$sent" -eq 0 ]]; then
  echo "No new URLs were sent; skip wait and collect."
  exit 0
fi

if [[ "$NO_COLLECT" -eq 1 ]]; then
  echo "Sent $sent URL(s); --no-collect set, not waiting or summarizing."
  exit 0
fi

crawl_started="$(date +%s)"
wait_until_done "$sent" "$since"
crawl_finished="$(date +%s)"
total_time=$((crawl_finished - crawl_started))

pods_n="$(deployment_pods)"
workers_n="$(deployment_workers)"
[[ "$pods_n" =~ ^[1-9][0-9]*$ ]] || pods_n=0
[[ "$workers_n" =~ ^[1-9][0-9]*$ ]] || workers_n=0
out_file="$OUT_DIR/kube-crawl-${pods_n}x${workers_n}.json"

stage="$(mktemp -d "$OUT_DIR/.stage.XXXXXX")"
collect_staging "$since" "$stage"
build_summary "$stage" "$sent" "$pods_n" "$workers_n" "$total_time" "$out_file"
echo "Wrote $out_file"
