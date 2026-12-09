#!/usr/bin/env bash
source "$(dirname -- "${BASH_SOURCE[0]}")/../setup/common.sh"
require_root
if [[ ! -f /etc/kubernetes/admin.conf ]]; then
    kubeadm init --apiserver-advertise-address "$MASTER_IP" \
        --control-plane-endpoint "$MASTER_IP:6443" --node-name "$NODE_NAME" \
        --pod-network-cidr "$POD_CIDR" --service-cidr "$SERVICE_CIDR" \
        --cri-socket unix:///run/containerd/containerd.sock
fi
export KUBECONFIG=/etc/kubernetes/admin.conf
login_user="${SUDO_USER:-root}"
login_home="$(getent passwd "$login_user" | cut -d: -f6)"
install -d -m 0700 -o "$login_user" -g "$(id -gn "$login_user")" "$login_home/.kube"
install -m 0600 -o "$login_user" -g "$(id -gn "$login_user")" \
    /etc/kubernetes/admin.conf "$login_home/.kube/config"
if kubectl get node "$NODE_NAME" -o jsonpath='{.spec.taints}' |
    grep -q node-role.kubernetes.io/control-plane; then
    kubectl taint nodes "$NODE_NAME" node-role.kubernetes.io/control-plane:NoSchedule-
fi

temp_dir="$(mktemp -d)"
trap 'rm -f "$temp_dir/calico.yaml"; rmdir "$temp_dir"' EXIT
curl -fsSL "https://raw.githubusercontent.com/projectcalico/calico/$CALICO_VERSION/manifests/calico.yaml" \
    -o "$temp_dir/calico.yaml"
# Configure before applying, so Calico never creates a conflicting default pool.
python3 - "$temp_dir/calico.yaml" "$POD_CIDR" "$MASTER_IP" <<'PY'
import pathlib
import sys
import yaml

path = pathlib.Path(sys.argv[1])
documents = list(yaml.safe_load_all(path.read_text()))
for document in documents:
    if document.get("kind") == "DaemonSet" and document["metadata"]["name"] == "calico-node":
        for container in document["spec"]["template"]["spec"]["containers"]:
            if container["name"] == "calico-node":
                updates = {
                    "CALICO_IPV4POOL_CIDR": sys.argv[2],
                    "CALICO_IPV4POOL_IPIP": "Never",
                    "CALICO_IPV4POOL_VXLAN": "Always",
                    "IP_AUTODETECTION_METHOD": "can-reach=" + sys.argv[3],
                }
                env = container.setdefault("env", [])
                env[:] = [item for item in env if item["name"] not in updates]
                env.extend({"name": key, "value": value} for key, value in updates.items())
path.write_text(yaml.safe_dump_all(documents))
PY
kubectl apply -f "$temp_dir/calico.yaml"
kubectl rollout status daemonset/calico-node -n kube-system --timeout=300s
bash "$ROOT/connect/02_join_command.sh"
kubectl get nodes -o wide
