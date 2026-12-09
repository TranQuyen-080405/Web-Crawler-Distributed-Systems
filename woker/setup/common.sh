#!/usr/bin/env bash
# Shared only within this deployment folder.
set -euo pipefail
ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
set -a
source "$ROOT/config.env"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-$MASTER_IP:30092,$MASTER_IP:30093}"
set +a
export PYTHONPATH="$ROOT/logic/src"

require_root() {
    if [[ $EUID -ne 0 ]]; then
        echo "Run this step with sudo bash." >&2
        exit 1
    fi
}
