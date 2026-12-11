# Master package

This package runs on the master. The master holds the Kubernetes control plane, one Kafka broker, the crawler Deployment (pods run on the workers), the scheduler, the URL sender, and the monitor. Run every command below in the package directory, for example `~/BTL/master`, unless the step says to run it on a worker.

```text
master/
├── download.sh        download only this package from GitHub
├── config.env         IPs, network card, versions, Kafka topics
├── setup/             01 network, 02 Kubernetes host, 03 Python venv
├── connect/           create the cluster, Kafka, and the crawler Deployment
├── logic/             scheduler, seed.py, send_urls.sh, input URL files
└── monitor/           status page for the three machines, port 8088
```

The shared setup order is in the [root README](../README.md). The worker steps are in the `worker/` package.

## 1. What this machine needs

- Ubuntu Server 24.04, a user with sudo, and Internet access for packages and images.
- At least 2 CPU, 4 GB RAM, and 30 GB free disk. Kafka uses a 10 GiB PVC on each node that runs a broker.
- A separate lab network card (for example `enp0s8`, host-only 192.168.56.0/24). Do not use the card that owns the default route.
- Cluster machines must reach each other on TCP 6443, 10250, 179, 30092–30094 and UDP 4789.
- The master writes `connect/join-command.txt`. Copy that file to `worker/connect/` on each worker.

## 2. Download

```bash
curl -fsSL https://raw.githubusercontent.com/TranQuyen-080405/Distributed-Web-Crawler/main/master/download.sh | bash
cd ~/BTL/master
```

The script downloads only `master/` into `~/BTL/master`. Choose another path with `DEST=/path bash download.sh`. A later download keeps `config.env` and `connect/crawler.env`.

## 3. Edit config.env

```bash
nano config.env
```

| Variable | Meaning |
|----------|---------|
| `NODE_NAME` | Hostname of this machine in the cluster, for example `master`. |
| `NODE_IP` | IP of this machine on the lab card. On the master this equals `MASTER_IP`. |
| `MASTER_IP` | Master IP. Every machine uses the same value. |
| `WORKER_IP` | IP of the worker on the lab network. Used to open the firewall. |
| `NETWORK_INTERFACE` | Lab network card, for example `enp0s8`. |
| `PREFIX_LENGTH` | Prefix length of the lab network. `24` means /24. |
| `POD_CIDR` | Pod IP range. Must not overlap the LAN or a VPN. |
| `SERVICE_CIDR` | Service IP range. Must not overlap the LAN or a VPN. |
| `KUBERNETES_MINOR` | Kubernetes minor version to install, for example `v1.34`. |
| `CALICO_VERSION` | Calico CNI version. |
| `LOCAL_PATH_VERSION` | local-path-provisioner version for the Kafka PVCs. |
| `KAFKA_BOOTSTRAP` | Empty means `MASTER_IP:30092,MASTER_IP:30093`. |
| `CRAWL_TOPIC` | Topic that holds URLs to crawl. |
| `DISCOVERED_TOPIC` | Topic that holds links found on a page. |
| `USER_AGENT` | User-Agent used when fetching a page. |
| `MAX_DEPTH` | `0` crawls only the URLs that were sent. Above 0, the scheduler puts new links back on the queue. |
| `REQUEST_TIMEOUT` | Timeout of one request, in seconds. |

Scripts read `config.env` by themselves. In a new terminal, load the variables before a manual command:

```bash
set -a; source ./config.env; KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-$MASTER_IP:30092,$MASTER_IP:30093}"; set +a
```

## 4. Setup

```bash
sudo bash setup/01_network.sh     # pin NODE_IP on the lab card and save it in netplan
sudo bash setup/02_environment.sh # disable swap, set the hostname, install containerd, kubelet, kubeadm, kubectl
sudo reboot
```

After login:

```bash
cd ~/BTL/master
bash setup/03_python.sh           # create .venv and install logic/requirements.txt; do not use sudo
ip -br -4 addr show enp0s8
swapon --show                     # empty output is correct
.venv/bin/python -c "import confluent_kafka; print('ok')"
```

Skip `01_network.sh` if the lab card already has a fixed IP. The script refuses to run on the card that owns the default route.

Add host names on the master (`/etc/hosts`, IP first):

```text
192.168.56.10 master
192.168.56.11 worker
```

## 5. Connect: cluster, Kafka, crawler

### 5.1 Create the cluster

```bash
sudo bash connect/01_init_cluster.sh
kubectl get nodes -o wide
```

The script runs `kubeadm init` when no cluster exists, copies the kubeconfig for the user, removes the control-plane taint, installs Calico, and writes `connect/join-command.txt` (valid for 2 hours). Copy that file to the worker:

```bash
scp connect/join-command.txt worker@192.168.56.11:~/BTL/worker/connect/
```

When it expires, create a new one with `sudo bash connect/02_join_command.sh`.

After the worker runs `connect/01_join_cluster.sh`, label each worker node. The crawler Deployment schedules pods only on nodes with this label:

```bash
kubectl label node worker node-role.kubernetes.io/worker=worker --overwrite
kubectl label node ubuntu26 node-role.kubernetes.io/worker=worker --overwrite
kubectl get nodes -o wide          # every node Ready, INTERNAL-IP is the lab IP
```

### 5.2 Create Kafka

```bash
bash connect/03_kafka.sh
bash connect/04_check_kafka.sh
kubectl -n kafka get pods,pvc,svc -o wide
```

`03_kafka.sh` installs local-path-provisioner, creates a StatefulSet of 3 brokers (`kafka.yaml`, NodePort 30092–30094), and creates two topics with 2 partitions each. A crawler process receives work only when it owns a partition. To run more processes, raise the partition count of `crawl-urls`. The count can go up, not down:

```bash
kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --alter --topic crawl-urls --partitions 500
```

### 5.3 Start the crawler

Pod count and processes per pod are in `connect/crawler.env`:

| Variable | Meaning |
|----------|---------|
| `PODS` | Number of crawler pods. |
| `WORKERS` | Number of crawler processes inside each pod. Total processes are `PODS × WORKERS`. |

```bash
nano connect/crawler.env
bash connect/apply_crawler.sh
kubectl -n crawl get pods -o wide
```

`apply_crawler.sh` applies `crawler.yaml` (the crawler source ConfigMap and the Deployment), sets the pod count and `WORKERS`, then waits for the rollout (300 seconds). After that, the pods wait for URLs in Kafka. There is no autoscaler. To change the counts, edit `crawler.env` and run the script again. Keep `PODS × WORKERS` at or below the partition count. Extra processes stay idle.

`crawler.yaml` can also pin every pod with `nodeSelector: kubernetes.io/hostname`. The current file pins `ubuntu26`. Remove that field to place pods on every labeled worker.

Each pod writes one file per URL, `sha256(url).json`, under `/var/lib/crawler-pages/pages/` on the node that runs the pod.

## 6. Run

### 6.1 Send URLs and collect the result

```bash
bash logic/send_urls.sh --input logic/inputs/check10.json   # try 10 URLs
bash logic/send_urls.sh --input logic/inputs/path.json      # the 500 URL batch
bash logic/send_urls.sh https://books.toscrape.com/          # one URL
```

One command publishes the URLs to `crawl-urls`, waits until the new page files cover the URLs that were sent and the lag of group `crawler` is 0, copies the files back to the master, and writes `output/kube-crawl-<PODS>x<WORKERS>.json`. The file stores the requested count, crawled count, successes, failures, blocked pages, total time, average time per URL, per-pod time and counts, and each result.

| Option | Meaning |
|--------|---------|
| `--input FILE` | JSON file of URLs. |
| `--timeout SECONDS` | Maximum wait. Default 1800. |
| `--poll SECONDS` | Check interval. Default 5. |
| `--no-collect` | Send URLs only. Do not wait and do not write the summary. |

### 6.2 Scheduler (only when MAX_DEPTH > 0)

The scheduler reads `discovered-links`, filters by `MAX_DEPTH`, and puts new links on `crawl-urls`. With `MAX_DEPTH=0` it stays off. Run one copy:

```bash
nohup bash logic/run.sh >> scheduler.log 2>&1 &
pgrep -af 'scheduler.main'
```

After editing `config.env`, stop it (`pkill -f scheduler.main`) and start it again.

### 6.3 Monitor

The monitor reads the master with local commands and the two workers over SSH. It needs `sshpass` and the worker SSH password in `monitor/.sshpass`. That file is not committed. Worker addresses are in `monitor/serve.py`: `worker@192.168.56.11` and `tinnl@192.168.1.21`. Change them there for other machines.

```bash
sudo apt-get install -y sshpass
printf '%s\n' 'WORKER_PASSWORD' > monitor/.sshpass && chmod 600 monitor/.sshpass
nohup bash monitor/run.sh > monitor/monitor.log 2>&1 &
curl -s http://127.0.0.1:8088/api/status | head -c 300
```

Open `http://<MASTER_IP>:8088` in a browser. Stop it with `pkill -f 'python3 serve.py'`.

## 7. Checks

```bash
kubectl get nodes -o wide
kubectl get pods -A -o wide
kubectl -n crawl get pods -o wide
kubectl -n crawl logs deploy/crawler --tail=50
kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group crawler
kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic crawl-urls | head -3
ls -lt output/
```

`LAG` is the number of messages not yet consumed on that partition. An empty partition shows `-`.

## 8. Restore the lab IP after boot

The lab IP is stored in `/etc/netplan/60-crawler-lab.yaml`. If the lab card has no IP after boot:

```bash
sudo netplan apply
ip -br -4 addr show enp0s8
kubectl get nodes
```

The node returns to `Ready` after about one minute.

## 9. A worker on another network

Example: worker 2 is on Wi-Fi at 192.168.1.21, the master is on host-only 192.168.56.10, and the VM host at 192.168.1.55 forwards packets between the two networks. On the master, add a route to that worker under the lab card in netplan:

```yaml
      routes:
        - to: 192.168.1.21/32
          via: 192.168.56.1
```

```bash
sudo netplan apply
ping -c 2 -I 192.168.56.10 192.168.1.21
```

Calico must pick an IP that every node can reach. For a node on another network, use `can-reach`:

```bash
kubectl -n kube-system set env daemonset/calico-node IP_AUTODETECTION_METHOD=can-reach=192.168.56.10
kubectl -n kube-system rollout status daemonset/calico-node
kubectl get nodes -o custom-columns=NAME:.metadata.name,IP:.metadata.annotations.projectcalico\\.org/IPv4Address
```

Each node annotation must be that node's lab IP, not the NAT address `10.0.2.15` or a Tailscale address. The worker-side steps are in the worker package README.

## 10. Common errors

| Symptom | What to do |
|---------|------------|
| Node is `NotReady` after boot | Run `sudo netplan apply` on that node, then `kubectl get nodes`. |
| `kubectl` says connection refused | `sudo systemctl status kubelet containerd`. Check `~/.kube/config` and `MASTER_IP:6443`. |
| Worker join fails because the token expired | `sudo bash connect/02_join_command.sh`, then copy `join-command.txt` again. |
| Crawler pod stays `Pending` | The node has no label `node-role.kubernetes.io/worker`. Add it as in section 5.1. |
| New pods have no network, Calico is 0/1 | Calico picked the wrong IP. See section 9 and check each node annotation. |
| Kafka or its PVC stays `Pending` | `kubectl describe pvc -n kafka`. Check local-path and free disk. Do not delete the PVC. |
| `send_urls.sh` times out and lag is still high | Check that crawler pods are `Running`, check the partition count, and read `kubectl -n crawl logs`. Raise `--timeout`. |
| More processes are not faster | The process count is above the partition count. Extra processes own no partition. |
| `apply_crawler.sh` times out at 300s | Each new pod runs `pip install` during the rollout. Wait and read `kubectl -n crawl get pods`. |
| Monitor says `missing monitor/.sshpass` | Create the file as in section 6.3, mode 600. |
| A script reports `$'\r'` | The file was saved with CRLF. Run `sed -i 's/\r$//' <file>`. |
