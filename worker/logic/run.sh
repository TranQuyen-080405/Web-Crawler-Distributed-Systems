#!/usr/bin/env bash
source "$(dirname -- "${BASH_SOURCE[0]}")/../setup/common.sh"
printf 'Crawler is running: reading %s, sending found links to %s (Kafka %s).\n' \
  "$CRAWL_TOPIC" "$DISCOVERED_TOPIC" "$KAFKA_BOOTSTRAP"
exec "$ROOT/.venv/bin/python" -u -m crawler.main "$@"