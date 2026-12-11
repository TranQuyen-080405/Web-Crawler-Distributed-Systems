# Gói master

Gói này chạy trên máy master. Máy master giữ control plane Kubernetes, một
broker Kafka, Deployment crawler (pod chạy trên các máy worker), scheduler,
lệnh gửi URL và trang monitor. Mọi lệnh dưới đây chạy trong
thư mục gói, ví dụ `~/BTL/master`, trừ chỗ ghi rõ chạy trên worker.

```text
master/
├── download.sh        tải riêng gói này từ GitHub
├── config.env         IP, card mạng, phiên bản, topic Kafka
├── setup/             01 mạng, 02 môi trường Kubernetes, 03 Python venv
├── connect/           tạo cluster, Kafka, Deployment crawler
├── logic/             scheduler, seed.py, send_urls.sh, file URL đầu vào
└── monitor/           trang theo dõi ba máy, cổng 8088
```

Thứ tự phối hợp với worker nằm trong [README gốc](../README.md). Hướng dẫn
cho máy worker nằm trong gói `worker/`.

## 1. Máy này cần gì

- Ubuntu Server 24.04, user có sudo, có Internet để cài package và kéo image.
- Tối thiểu 2 CPU, 4 GB RAM, 30 GB đĩa trống. Kafka dùng PVC 10 GiB trên mỗi node có broker.
- Một card mạng lab riêng (ví dụ `enp0s8`, host-only 192.168.56.0/24), không phải card giữ default route.
- Các máy trong cluster gọi được nhau qua các cổng TCP 6443, 10250, 179, 30092–30094 và UDP 4789.
- Máy master tạo ra file `connect/join-command.txt`; file này phải chép sang `worker/connect/` trên từng worker.

## 2. Tải gói

```bash
curl -fsSL https://raw.githubusercontent.com/TranQuyen-080405/Distributed-Web-Crawler/main/master/download.sh | bash
cd ~/BTL/master
```

Script chỉ tải thư mục `master/` về `~/BTL/master`. Đổi chỗ đặt bằng
`DEST=/đường/dẫn bash download.sh`. Khi chạy lại để cập nhật, script giữ nguyên
`config.env`, `connect/crawler.env` và kết quả khảo sát đã có.

## 3. Sửa config.env

```bash
nano config.env
```

| Biến | Ý nghĩa |
|------|---------|
| `NODE_NAME` | Hostname của máy này trong cluster, ví dụ `master`. |
| `NODE_IP` | IP của máy này trên card lab. Trên master bằng `MASTER_IP`. |
| `MASTER_IP` | IP master. Mọi máy dùng cùng giá trị. |
| `WORKER_IP` | IP worker cùng mạng lab. Dùng để mở firewall. |
| `NETWORK_INTERFACE` | Card mạng lab, ví dụ `enp0s8`. |
| `PREFIX_LENGTH` | Độ dài prefix của mạng lab, `24` là /24. |
| `POD_CIDR` | Dải IP cho pod. Không được trùng LAN hoặc VPN. |
| `SERVICE_CIDR` | Dải IP cho Service. Không được trùng LAN hoặc VPN. |
| `KUBERNETES_MINOR` | Nhánh Kubernetes cần cài, ví dụ `v1.34`. |
| `CALICO_VERSION` | Phiên bản Calico CNI. |
| `LOCAL_PATH_VERSION` | Phiên bản local-path-provisioner cho PVC Kafka. |
| `KAFKA_BOOTSTRAP` | Để trống thì dùng `MASTER_IP:30092,MASTER_IP:30093`. |
| `CRAWL_TOPIC` | Topic chứa URL cần crawl. |
| `DISCOVERED_TOPIC` | Topic chứa link crawler tìm thấy. |
| `USER_AGENT` | User-Agent khi tải trang. |
| `MAX_DEPTH` | `0` chỉ crawl URL gửi vào. Lớn hơn 0 thì scheduler đưa link mới vào lại hàng đợi. |
| `REQUEST_TIMEOUT` | Thời gian chờ mỗi request, giây. |

Các script tự đọc `config.env`. Khi gõ lệnh tay trong terminal mới, nạp biến trước:

```bash
set -a; source ./config.env; KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-$MASTER_IP:30092,$MASTER_IP:30093}"; set +a
```

## 4. Setup

```bash
sudo bash setup/01_network.sh     # gán NODE_IP cố định cho card lab, lưu vào netplan
sudo bash setup/02_environment.sh # tắt swap, hostname, containerd, kubelet, kubeadm, kubectl
sudo reboot
```

Sau khi đăng nhập lại:

```bash
cd ~/BTL/master
bash setup/03_python.sh           # tạo .venv, cài logic/requirements.txt, không dùng sudo
ip -br -4 addr show enp0s8
swapon --show                     # không in dòng nào là đúng
.venv/bin/python -c "import confluent_kafka; print('ok')"
```

Bỏ `01_network.sh` nếu card lab đã có IP cố định. Script này từ chối chạy
trên card đang giữ default route.

Thêm tên các máy vào `/etc/hosts` trên master (IP trước, tên sau):

```text
192.168.56.10 master
192.168.56.11 worker
```

## 5. Connect: cluster, Kafka, crawler

### 5.1 Tạo cluster

```bash
sudo bash connect/01_init_cluster.sh
kubectl get nodes -o wide
```

Script chạy `kubeadm init` nếu chưa có cluster, chép kubeconfig cho user,
bỏ taint control-plane, cài Calico và tạo `connect/join-command.txt` (hạn 2 giờ).
Chép file đó sang worker:

```bash
scp connect/join-command.txt worker@192.168.56.11:~/BTL/worker/connect/
```

Hết hạn thì tạo lại bằng `sudo bash connect/02_join_command.sh`.

Sau khi worker chạy `connect/01_join_cluster.sh`, gắn nhãn worker cho từng node.
Deployment crawler chỉ xếp pod lên node có nhãn này:

```bash
kubectl label node worker node-role.kubernetes.io/worker=worker --overwrite
kubectl label node ubuntu26 node-role.kubernetes.io/worker=worker --overwrite   # mỗi worker một lệnh
kubectl get nodes -o wide          # mọi node Ready, INTERNAL-IP đúng IP lab
```

### 5.2 Tạo Kafka

```bash
bash connect/03_kafka.sh
bash connect/04_check_kafka.sh
kubectl -n kafka get pods,pvc,svc -o wide
```

`03_kafka.sh` cài local-path-provisioner, tạo StatefulSet 3 broker
(`kafka.yaml`, NodePort 30092–30094) và hai topic, mỗi topic 2 partition.
Mỗi process crawler cần một partition riêng thì mới nhận việc. Muốn chạy
nhiều process hơn, tăng partition của `crawl-urls` (chỉ tăng được, không giảm được):

```bash
kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --alter --topic crawl-urls --partitions 500
```

### 5.3 Bật crawler

Số pod và số process mỗi pod nằm trong `connect/crawler.env`:

| Biến | Ý nghĩa |
|------|---------|
| `PODS` | Số pod crawler. Kubernetes rải pod lên các node có nhãn worker. |
| `WORKERS` | Số process crawler trong mỗi pod. Tổng process là `PODS × WORKERS`. |

```bash
nano connect/crawler.env
bash connect/apply_crawler.sh
kubectl -n crawl get pods -o wide
```

`apply_crawler.sh` áp dụng `crawler.yaml` (ConfigMap mã nguồn crawler và
Deployment), đặt số pod và `WORKERS`, rồi chờ rollout. Sau lệnh này các pod đã
chờ sẵn URL trong Kafka, không cần chạy gì thêm. Không có autoscale: muốn đổi
số pod hoặc process thì sửa `crawler.env` và chạy lại lệnh này.
Script hiện vẫn chặn `PODS × WORKERS > 10`. Topic `crawl-urls` cần ít nhất 10 partition. Sau khi tăng partition, cấu hình
lớn hơn được đặt bằng `kubectl -n crawl scale deployment/crawler --replicas=N`
và `kubectl -n crawl set env deployment/crawler WORKERS=M`.

Mỗi pod ghi kết quả vào `/var/lib/crawler-pages/pages/` trên node đang chạy,
mỗi URL một file `sha256(url).json`.

## 6. Chạy

### 6.1 Gửi URL và lấy kết quả

```bash
bash logic/send_urls.sh --input logic/inputs/check10.json   # thử 10 URL
bash logic/send_urls.sh --input logic/inputs/path.json      # lô 500 URL
bash logic/send_urls.sh https://books.toscrape.com/          # gửi URL lẻ
```

Một lệnh làm hết: gửi URL vào `crawl-urls`, chờ đến khi số file mới trong các
pod đủ số URL đã gửi và lag của group `crawler` bằng 0, gom file về master và
ghi một file tổng `output/kube-crawl-<PODS>x<WORKERS>.json`. File này có số URL
yêu cầu, số đã crawl, số thành công, lỗi, bị chặn, tổng thời gian, thời gian
trung bình mỗi link, thời gian và số link của từng pod, và từng kết quả.

| Tùy chọn | Ý nghĩa |
|----------|---------|
| `--input FILE` | File JSON danh sách URL. |
| `--timeout GIÂY` | Thời gian chờ tối đa, mặc định 1800. |
| `--poll GIÂY` | Chu kỳ kiểm tra, mặc định 5. |
| `--no-collect` | Chỉ gửi URL, không chờ và không gom kết quả. |

### 6.2 Scheduler (chỉ cần khi MAX_DEPTH > 0)

Scheduler đọc `discovered-links`, lọc theo `MAX_DEPTH` và đưa link mới vào
`crawl-urls`. Với `MAX_DEPTH=0` không cần bật. Chỉ chạy một bản:

```bash
nohup bash logic/run.sh >> scheduler.log 2>&1 &
pgrep -af 'scheduler.main'
```

Sửa `config.env` thì dừng (`pkill -f scheduler.main`) và chạy lại.

### 6.3 Monitor

Trang monitor đọc trạng thái master qua lệnh cục bộ và hai worker qua SSH.
Cần `sshpass` và mật khẩu SSH của worker trong `monitor/.sshpass` (file này
không đưa lên git). Địa chỉ worker nằm trong `monitor/serve.py`, hàm gọi
`worker@192.168.56.11` và `tinnl@192.168.1.21`; sửa ở đó nếu máy khác.

```bash
sudo apt-get install -y sshpass
printf '%s\n' 'MẬT_KHẨU_WORKER' > monitor/.sshpass && chmod 600 monitor/.sshpass
nohup bash monitor/run.sh > monitor/monitor.log 2>&1 &
curl -s http://127.0.0.1:8088/api/status | head -c 300
```

Mở `http://<MASTER_IP>:8088` trên trình duyệt. Dừng bằng `pkill -f 'python3 serve.py'`.

## 7. Lệnh kiểm tra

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

Cột `LAG` là số message chưa xử lý của từng partition. Partition rỗng hiện `-`.

## 8. Bật lại IP sau khi khởi động máy

IP lab được lưu trong `/etc/netplan/60-crawler-lab.yaml`. Nếu khởi động xong
mà card lab không có IP:

```bash
sudo netplan apply
ip -br -4 addr show enp0s8
kubectl get nodes
```

Node trở lại `Ready` sau khoảng một phút.

## 9. Worker ở mạng khác

Ví dụ worker 2 ở Wi-Fi 192.168.1.21, master ở host-only 192.168.56.10, máy
host chạy VM là 192.168.1.55 và chuyển tiếp gói giữa hai mạng. Trên master
thêm route tới worker đó vào netplan, dưới card lab:

```yaml
      routes:
        - to: 192.168.1.21/32
          via: 192.168.56.1
```

```bash
sudo netplan apply
ping -c 2 -I 192.168.56.10 192.168.1.21
```

Calico phải chọn IP mà mọi node thấy được. Với node ở mạng khác, dùng `can-reach`:

```bash
kubectl -n kube-system set env daemonset/calico-node IP_AUTODETECTION_METHOD=can-reach=192.168.56.10
kubectl -n kube-system rollout status daemonset/calico-node
kubectl get nodes -o custom-columns=NAME:.metadata.name,IP:.metadata.annotations.projectcalico\\.org/IPv4Address
```

Annotation của mỗi node phải là IP lab của node đó, không phải IP NAT `10.0.2.15`
hay Tailscale. Phần cấu hình trên chính worker nằm trong README của gói worker.

## 10. Lỗi thường gặp

| Triệu chứng | Cách xử lý |
|-------------|------------|
| Node `NotReady` sau khi bật máy | `sudo netplan apply` trên node đó, rồi kiểm tra lại `kubectl get nodes`. |
| `kubectl` báo connection refused | `sudo systemctl status kubelet containerd`; kiểm tra `~/.kube/config` và `MASTER_IP:6443`. |
| Worker join lỗi token | `sudo bash connect/02_join_command.sh`, chép lại `join-command.txt`. |
| Pod crawler `Pending` | Node chưa có nhãn `node-role.kubernetes.io/worker`. Gắn nhãn như mục 5.1. |
| Pod mới không có mạng, Calico 0/1 | Calico chọn sai IP. Xem mục 9, kiểm tra annotation từng node. |
| Kafka `Pending` hoặc PVC `Pending` | `kubectl describe pvc -n kafka`; kiểm tra local-path và đĩa trống. Không xóa PVC. |
| `send_urls.sh` hết giờ, lag còn lớn | Kiểm tra pod crawler `Running`, số partition và `kubectl -n crawl logs`. Tăng `--timeout`. |
| Nhiều process mà không nhanh hơn | Số process vượt số partition; process thừa không nhận partition nào. |
| `apply_crawler.sh` báo vượt 10 process | Tăng partition topic `crawl-urls` lên ≥10, hoặc dùng `kubectl scale` / `set env` như mục 5.3. |
| Monitor báo `missing monitor/.sshpass` | Tạo file như mục 6.3, quyền 600. |
| Script báo `$'\r'` | File bị đổi sang CRLF. Chạy `sed -i 's/\r$//' <file>`. |
