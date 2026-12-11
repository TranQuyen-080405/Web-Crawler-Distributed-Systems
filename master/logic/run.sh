#!/usr/bin/env bash
source "$(dirname -- "${BASH_SOURCE[0]}")/../setup/common.sh"
printf 'Scheduler is running: reading %s, sending new URLs to %s (MAX_DEPTH=%s, Kafka %s).\n' \
  "$DISCOVERED_TOPIC" "$CRAWL_TOPIC" "$MAX_DEPTH" "$KAFKA_BOOTSTRAP"
exec "$ROOT/.venv/bin/python" -u -m scheduler.main "$@"