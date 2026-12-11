#!/usr/bin/env bash
source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"
require_root
source /etc/os-release
[[ "$ID" == ubuntu ]] || { echo "This setup targets Ubuntu." >&2; exit 1; }
export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y ca-certificates curl gnupg python3 python3-venv python3-yaml \
    sysstat ifstat unzip netcat-openbsd

swapoff -a
sed -i '/^[^#].*[[:space:]]swap[[:space:]]/s/^/#/' /etc/fstab
hostnamectl set-hostname "$NODE_NAME"
cat > /etc/modules-load.d/crawler-k8s.conf <<'EOF'
overlay
br_netfilter
EOF
modprobe overlay
modprobe br_netfilter
cat > /etc/sysctl.d/99-crawler-k8s.conf <<'EOF'
net.bridge.bridge-nf-call-iptables = 1
net.bridge.bridge-nf-call-ip6tables = 1
net.ipv4.ip_forward = 1
EOF
sysctl --system

install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg |
    gpg --batch --yes --dearmor -o /etc/apt/keyrings/docker.gpg
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu $VERSION_CODENAME stable" \
    > /etc/apt/sources.list.d/docker.list
curl -fsSL "https://pkgs.k8s.io/core:/stable:/$KUBERNETES_MINOR/deb/Release.key" |
    gpg --batch --yes --dearmor -o /etc/apt/keyrings/kubernetes-apt-keyring.gpg
echo "deb [signed-by=/etc/apt/keyrings/kubernetes-apt-keyring.gpg] https://pkgs.k8s.io/core:/stable:/$KUBERNETES_MINOR/deb/ /" \
    > /etc/apt/sources.list.d/kubernetes.list
apt-get update
apt-get install -y containerd.io kubelet kubeadm kubectl
install -d /etc/containerd
if [[ ! -f /etc/containerd/config.toml.before-crawler && -f /etc/containerd/config.toml ]]; then
    cp /etc/containerd/config.toml /etc/containerd/config.toml.before-crawler
fi
containerd config default > /etc/containerd/config.toml
sed -i 's/SystemdCgroup = false/SystemdCgroup = true/g' /etc/containerd/config.toml
printf 'KUBELET_EXTRA_ARGS=--node-ip=%s\n' "$NODE_IP" > /etc/default/kubelet
systemctl enable --now containerd
systemctl restart containerd
systemctl enable kubelet
apt-mark hold kubelet kubeadm kubectl

if command -v ufw >/dev/null && ufw status | grep -q '^Status: active'; then
    for peer in "$MASTER_IP" "$WORKER_IP"; do
        ufw allow from "$peer" to any port 6443 proto tcp
        ufw allow from "$peer" to any port 10250 proto tcp
        ufw allow from "$peer" to any port 4789 proto udp
        ufw allow from "$peer" to any port 179 proto tcp
        ufw allow from "$peer" to any port 30092:30093 proto tcp
    done
    ufw allow from "$POD_CIDR"
fi
echo "Environment ready. Continue with connect/."
