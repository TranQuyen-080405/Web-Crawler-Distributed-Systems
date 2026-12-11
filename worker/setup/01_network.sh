#!/usr/bin/env bash
source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"
require_root
# Optional: skip this file if the node already has a stable, reachable IP.
ip link show "$NETWORK_INTERFACE" >/dev/null
default_interface="$(ip route show default | awk 'NR == 1 { print $5 }')"
if [[ "$NETWORK_INTERFACE" == "$default_interface" ]]; then
    echo "Use a dedicated lab interface, or configure the main interface manually." >&2
    exit 1
fi
command -v netplan >/dev/null
install -d -m 0755 /etc/netplan
umask 077
cat > /etc/netplan/60-crawler-lab.yaml <<EOF
network:
  version: 2
  ethernets:
    $NETWORK_INTERFACE:
      dhcp4: false
      addresses: [$NODE_IP/$PREFIX_LENGTH]
EOF
netplan generate
netplan apply
ip -br -4 addr show "$NETWORK_INTERFACE"
