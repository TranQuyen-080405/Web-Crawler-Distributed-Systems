#!/usr/bin/env bash
source "$(dirname -- "${BASH_SOURCE[0]}")/../setup/common.sh"
require_root
umask 077
kubeadm token create --ttl 2h --print-join-command > "$ROOT/connect/join-command.txt"
if [[ -n "${SUDO_USER:-}" ]]; then
    chown "$SUDO_USER:$(id -gn "$SUDO_USER")" "$ROOT/connect/join-command.txt"
fi
echo "Created connect/join-command.txt (valid for 2 hours)."
echo "Copy this file to worker/connect/ on the worker."
