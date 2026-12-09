#!/usr/bin/env bash
source "$(dirname -- "${BASH_SOURCE[0]}")/../setup/common.sh"
exec "$ROOT/.venv/bin/python" "$ROOT/logic/seed.py" "$@"
