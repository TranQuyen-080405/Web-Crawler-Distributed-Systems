# Worker package

This package runs on each worker. The worker joins the master's cluster, runs crawler pods scheduled by the master, and hosts one Kafka broker. It also has a one-machine crawler that uses many threads, for comparison. Run every command below in the package directory, for example `~/BTL/worker`.

```text
worker/
├── download.sh        download only this package from GitHub
├── config.env         IPs, network card, versions, Kafka topics
├── setup/             01 network, 02 Kubernetes host, 03 Python venv
├── connect/           join the cluster, check Kafka
└── logic/             crawler, one-machine thread run, sample 500 URLs
```

The shared setup order is in the [root README](../README.md). The master steps are in the `master/` package.

## 1. What this machine needs

- Ubuntu 24.04 (Server or Desktop), a user with sudo, and Internet access.
- At least 2 CPU, 4 GB RAM, and 20 GB free disk. A node that runs a Kafka broker needs another 10 GiB for the PVC.
- One network card that can reach the master: a lab card on the same network (for example `enp0s8`), or another network with a route to the master (see section 8).
- Reach the master on TCP 6443 and the other nodes on TCP 10250, 179, and UDP 4789.
- The file `connect/join-command.txt` from the master.

## 2. Download

```bash
curl -fsSL https://raw.githubusercontent.com/TranQuyen-080405/Distributed-Web-Crawler/main/worker/download.sh | bash
cd ~/BTL/worker
```

The script downloads only `worker/` into `~/BTL/worker`. Choose another path with `DEST=/path bash download.sh`. A later download keeps `config.env`, `logic/config.json`, and `connect/join-command.txt`.

## 3. Edit config.env

```bash
nano config.env
```

| Variable | Meaning |
|----------|---------|
| `NODE_NAME` | Hostname of this machine in the cluster. It must differ from every other machine, for example `worker`. |
| `NODE_IP` | IP of this machine that the other nodes use. |
| `MASTER_IP` | Master IP. Same value as on the master. |
| `WORKER_IP` | IP of the worker on the lab network. Used to open the firewall. |
| `NETWORK_INTERFACE` | Lab network card, for example `enp0s8`. |
| `PREFIX_LENGTH` | Prefix length of the lab network. `24` means /24. |
| `POD_CIDR`, `SERVICE_CIDR` | Same as the master. Must not overlap the LAN or a VPN. |
| `KUBERNETES_MINOR` | Kubernetes minor version. Must match the master. |
| `CALICO_VERSION`, `LOCAL_PATH_VERSION` | Same as the master. |
| `KAFKA_BOOTSTRAP` | Empty means `MASTER_IP:30092,MASTER_IP:30093`. |
| `CRAWL_TOPIC`, `DISCOVERED_TOPIC` | Names of the two topics. Same as the master. |
| `USER_AGENT`, `MAX_DEPTH`, `REQUEST_TIMEOUT` | Used by `logic/run.sh` on this machine. Crawler pods take these values from `crawler.yaml` on the master. |

In a new terminal, load the variables before a manual command:

```bash
set -a; source ./config.env; KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-$MASTER_IP:30092,$MASTER_IP:30093}"; set +a
```

## 4. Setup

```bash
sudo bash setup/01_network.sh     # pin NODE_IP on the lab card and save it in netplan
sudo bash setup/02_environment.sh # disable swap, set the hostname, install containerd, set kubelet --node-ip
sudo reboot
```

After login:

```bash
cd ~/BTL/worker
bash setup/03_python.sh           # create .venv and install logic/requirements.txt; do not use sudo
ip -br -4 addr
swapon --show                     # empty output is correct
```

Skip `01_network.sh` if the machine already has a stable IP, for example a worker on Wi-Fi. Add the master to `/etc/hosts` (IP first):

```text
192.168.56.10 master
```

## 5. Connect: join the cluster and check Kafka

Copy `join-command.txt` from the master into `connect/`, then:

```bash
sudo bash connect/01_join_cluster.sh
```

The script checks that the file is `kubeadm join <MASTER_IP>:6443 ...` and joins with `NODE_NAME`. Ask the master to label this node as a worker, then check `kubectl get nodes -o wide` on the master. The node should be `Ready`.

After the master has created Kafka:

```bash
bash connect/02_check_kafka.sh
```

The command prints the brokers and the partition count of the two topics. If it fails, see section 9.

## 6. Run

### 6.1 Crawler inside Kubernetes

Nothing needs to be started on the worker. The master runs `connect/apply_crawler.sh`. Crawler pods land on nodes with the worker label, load their code from a ConfigMap, and wait for URLs in Kafka. Page files for the URLs handled on this node are here:

```bash
ls /var/lib/crawler-pages/pages | wc -l
ls -t /var/lib/crawler-pages/pages | head
```

The master collects those files into one summary with `logic/send_urls.sh`.

### 6.2 Many threads in one process

This run does not use Kafka or Kubernetes. One Python process opens many threads and fetches the 500 URLs in `logic/inputs/path.json`:

```bash
bash logic/run_local.sh --workers 50
ls logic/outputs/
```

The result is `logic/outputs/<threads>_worker.json`. It uses the same fields as `master/output/kube-crawl-<pods>x<workers>.json`: `status`, `status_code`, `title`, and `pod_runs`. Each URL is fetched once. There is no retry. Settings are in `logic/config.json`:

| Key | Meaning |
|-----|---------|
| `workers` | Thread count. `--workers` overrides this value. |
| `input` | URL list. The path is relative to `logic/`. |
| `output` | Directory for the result file. |
| `limit` | `null` uses the whole list. A number uses the first N URLs. |
| `retries` | Not used by `run_local.sh`. The crawler pod does not retry either. |

`logic/run.sh` runs one Kafka consumer on this machine, outside a pod, using the variables in `config.env`. It is only for a manual test. The main path does not need it.

## 7. Checks and restoring the lab IP

```bash
ip -br -4 addr
ping -c 2 "$MASTER_IP"
sudo systemctl is-active containerd kubelet
sudo crictl ps | grep -E 'crawler|kafka|calico'
```

The lab IP is stored in `/etc/netplan/60-crawler-lab.yaml`. If the lab card has no IP after boot:

```bash
sudo netplan apply
ip -br -4 addr show enp0s8
```

The node returns to `Ready` on the master after about one minute.

## 8. A worker on another network

Example: worker 2 uses Wi-Fi `wlo1` at 192.168.1.21, the master is on host-only 192.168.56.10, and the VM host at 192.168.1.55 forwards packets between the two networks.

1. In `config.env`: `NODE_NAME=ubuntu26`, `NODE_IP=192.168.1.21`. Do not run `setup/01_network.sh`.
2. Add a route to the lab network and save it on the Wi-Fi connection so it survives reboot:

   ```bash
   nmcli -t -f NAME,DEVICE connection show --active
   sudo nmcli connection modify "<Wi-Fi connection name>" +ipv4.routes "192.168.56.0/24 192.168.1.55"
   sudo ip route replace 192.168.56.0/24 via 192.168.1.55 dev wlo1
   ip route get 192.168.56.10
   ```

3. In `/etc/hosts`: `192.168.56.10 master`.
4. `setup/02_environment.sh` writes `--node-ip=$NODE_IP` for kubelet. Check `cat /etc/default/kubelet`.
5. Join as in section 5. On the master, add the reverse route and set Calico `can-reach` as in the master README section "A worker on another network".

If this machine uses DHCP and the IP changes, the node becomes `NotReady`. Give the machine a fixed IP on the router, or update `NODE_IP`, `/etc/default/kubelet`, and join again.

## 9. Common errors

| Symptom | What to do |
|---------|------------|
| `Copy join-command.txt from the master` | `connect/` has no join file yet. Copy it from the master. |
| `Expected the kubeadm join command` | The file has the wrong form, or `MASTER_IP` does not match the IP in the join command. |
| Join fails because the token expired | On the master, run `sudo bash connect/02_join_command.sh` and copy the file again. |
| `This node already has kubelet.conf` | This machine has already joined. Check `kubectl get nodes` on the master. |
| Node is `NotReady` after boot | `sudo netplan apply`, then check the IP and the route to the master. |
| Cannot reach Service IP `10.96.0.1` | Add route `10.96.0.0/12 via <MASTER_IP>` under the lab card in netplan, then `sudo netplan apply`. |
| `02_check_kafka.sh` times out | `nc -zvw 3 "$MASTER_IP" 30092`. Check the firewall and the Kafka pods on the master. |
| `run_local.sh` says `.venv` is missing | Run `bash setup/03_python.sh`. |
| A script reports `$'\r'` | The file was saved with CRLF. Run `sed -i 's/\r$//' <file>`. |
