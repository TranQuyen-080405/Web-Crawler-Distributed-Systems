#!/usr/bin/env bash
# Start the crawl monitor on the master.
cd "$(dirname -- "${BASH_SOURCE[0]}")"
PORT=8088

if [[ "${1:-}" == "--restart" ]]; then
  pkill -f "python3.*serve.py" 2>/dev/null || true
  sleep 1
fi

if ss -ltn 2>/dev/null | grep -q ":${PORT} "; then
  echo "Monitor is already running on port ${PORT}." >&2
  echo "Open http://127.0.0.1:${PORT} or http://192.168.56.10:${PORT}" >&2
  pgrep -af 'python3.*serve.py' 2>/dev/null || true
  echo "To replace it: bash run.sh --restart" >&2
  exit 1
fi

echo "Starting crawl monitor on port ${PORT} (http://0.0.0.0:${PORT}) ..."
exec python3 -u serve.py