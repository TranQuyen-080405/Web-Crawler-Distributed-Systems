# Gói worker

Gói này chạy trên mỗi máy worker. Máy worker join vào cluster của master,
chạy pod crawler do master xếp lịch và giữ một broker Kafka. Gói cũng có bản
crawler chạy nhiều thread trên một máy để so sánh. Mọi lệnh dưới đây chạy
trong thư mục gói, ví dụ `~/BTL/worker`.

```text
worker/
├── download.sh        tải riêng gói này từ GitHub
├── config.env         IP, card mạng, phiên bản, topic Kafka
├── setup/             01 mạng, 02 môi trường Kubernetes, 03 Python venv
├── connect/           join cluster, kiểm tra Kafka
└── logic/             crawler, bản chạy thread một máy, 500 URL mẫu
```

Thứ tự phối hợp với master nằm trong [README gốc](../README.md). Hướng dẫn
cho máy master nằm trong gói `master/`.

## 1. Máy này cần gì

- Ubuntu 24.04 (Server hoặc Desktop), user có sudo, có Internet.
- Tối thiểu 2 CPU, 4 GB RAM, 20 GB đĩa trống. Node có broker Kafka cần thêm 10 GiB cho PVC.
- Một card mạng gọi được master: card lab cùng mạng (ví dụ `enp0s8`) hoặc mạng khác có route tới master (xem mục 8).
- Gọi được master ở TCP 6443 và các node khác ở TCP 10250, 179, UDP 4789.
- File `connect/join-command.txt` nhận từ master.

## 2. Tải gói

```bash
curl -fsSL https://raw.githubusercontent.com/TranQuyen-080405/Distributed-Web-Crawler/main/worker/download.sh | bash
cd ~/BTL/worker
```

Script chỉ tải thư mục `worker/` về `~/BTL/worker`. Đổi chỗ đặt bằng
`DEST=/đường/dẫn bash download.sh`. Khi chạy lại để cập nhật, script giữ nguyên
`config.env`, `logic/config.json` và `connect/join-command.txt`.

## 3. Sửa config.env

```bash
nano config.env
```

| Biến | Ý nghĩa |
|------|---------|
| `NODE_NAME` | Hostname của máy này trong cluster, khác mọi máy khác, ví dụ `worker`. |
| `NODE_IP` | IP của máy này mà các node khác gọi tới. |
| `MASTER_IP` | IP master, giống trên master. |
| `WORKER_IP` | IP worker cùng mạng lab, dùng để mở firewall. |
| `NETWORK_INTERFACE` | Card mạng lab, ví dụ `enp0s8`. |
| `PREFIX_LENGTH` | Độ dài prefix của mạng lab, `24` là /24. |
| `POD_CIDR`, `SERVICE_CIDR` | Giống master. Không được trùng LAN hoặc VPN. |
| `KUBERNETES_MINOR` | Nhánh Kubernetes, phải giống master. |
| `CALICO_VERSION`, `LOCAL_PATH_VERSION` | Giống master. |
| `KAFKA_BOOTSTRAP` | Để trống thì dùng `MASTER_IP:30092,MASTER_IP:30093`. |
| `CRAWL_TOPIC`, `DISCOVERED_TOPIC` | Tên hai topic, giống master. |
| `USER_AGENT`, `MAX_DEPTH`, `REQUEST_TIMEOUT` | Dùng cho `logic/run.sh` chạy trực tiếp trên máy. Pod crawler lấy giá trị từ `crawler.yaml` trên master. |

Khi gõ lệnh tay trong terminal mới, nạp biến trước:

```bash
set -a; source ./config.env; KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-$MASTER_IP:30092,$MASTER_IP:30093}"; set +a
```

## 4. Setup

```bash
sudo bash setup/01_network.sh     # gán NODE_IP cố định cho card lab, lưu vào netplan
sudo bash setup/02_environment.sh # tắt swap, hostname, containerd, kubelet --node-ip
sudo reboot
```

Sau khi đăng nhập lại:

```bash
cd ~/BTL/worker
bash setup/03_python.sh           # tạo .venv, cài logic/requirements.txt, không dùng sudo
ip -br -4 addr
swapon --show                     # không in dòng nào là đúng
```

Bỏ `01_network.sh` nếu máy đã có IP ổn định, ví dụ worker ở mạng Wi-Fi.
Thêm master vào `/etc/hosts` (IP trước, tên sau):

```text
192.168.56.10 master
```

## 5. Connect: join cluster và kiểm tra Kafka

Chép `join-command.txt` từ master vào `connect/`, rồi:

```bash
sudo bash connect/01_join_cluster.sh
```

Script kiểm tra file đúng dạng `kubeadm join <MASTER_IP>:6443 ...` và join
với `NODE_NAME`. Báo master gắn nhãn worker cho node này, rồi trên master
kiểm tra `kubectl get nodes -o wide` thấy node `Ready`.

Sau khi master đã tạo Kafka:

```bash
bash connect/02_check_kafka.sh
```

Lệnh in ra các broker và số partition của hai topic. Báo lỗi thì xem mục 9.

## 6. Chạy

### 6.1 Crawler trong Kubernetes

Không cần chạy gì trên worker. Master chạy `connect/apply_crawler.sh`, pod
crawler tự lên trên các node có nhãn worker, lấy mã nguồn từ ConfigMap và chờ
URL trong Kafka. Kết quả từng URL nằm trên máy đang chạy pod:

```bash
ls /var/lib/crawler-pages/pages | wc -l
ls -t /var/lib/crawler-pages/pages | head
```

Master gom kết quả về một file bằng `logic/send_urls.sh`.

### 6.2 Crawler nhiều thread trên một máy

Bản này không dùng Kafka hay Kubernetes. Một process Python mở nhiều thread
tải 500 URL trong `logic/inputs/path.json`:

```bash
bash logic/run_local.sh --workers 50
ls logic/outputs/
```

Kết quả nằm ở `logic/outputs/<số thread>_worker.json`. Cấu hình trong `logic/config.json`:

| Khóa | Ý nghĩa |
|------|---------|
| `workers` | Số thread, `--workers` ghi đè giá trị này. |
| `input` | File danh sách URL, đường dẫn tính từ `logic/`. |
| `output` | Thư mục ghi kết quả. |
| `limit` | `null` là lấy hết, hoặc chỉ lấy N URL đầu. |
| `retries` | Số lần thử lại khi lỗi. |

`logic/run.sh` chạy một consumer Kafka trực tiếp trên máy (không qua pod),
dùng biến trong `config.env`. Chỉ dùng để thử, không cần cho luồng chính.

## 7. Lệnh kiểm tra và bật lại IP

```bash
ip -br -4 addr
ping -c 2 "$MASTER_IP"
sudo systemctl is-active containerd kubelet
sudo crictl ps | grep -E 'crawler|kafka|calico'
```

IP lab được lưu trong `/etc/netplan/60-crawler-lab.yaml`. Nếu khởi động xong
mà card lab không có IP:

```bash
sudo netplan apply
ip -br -4 addr show enp0s8
```

Node trở lại `Ready` trên master sau khoảng một phút.

## 8. Worker ở mạng khác

Ví dụ worker 2 ở Wi-Fi `wlo1` với IP 192.168.1.21, master ở host-only
192.168.56.10, máy host chạy VM là 192.168.1.55 và chuyển tiếp gói giữa hai mạng.

1. `config.env`: `NODE_NAME=ubuntu26`, `NODE_IP=192.168.1.21`. Không chạy `setup/01_network.sh`.
2. Route tới mạng lab, lưu vào kết nối Wi-Fi để còn sau khi khởi động lại:

   ```bash
   nmcli -t -f NAME,DEVICE connection show --active
   sudo nmcli connection modify "<tên kết nối Wi-Fi>" +ipv4.routes "192.168.56.0/24 192.168.1.55"
   sudo ip route replace 192.168.56.0/24 via 192.168.1.55 dev wlo1
   ip route get 192.168.56.10
   ```

3. `/etc/hosts`: `192.168.56.10 master`.
4. `setup/02_environment.sh` ghi `--node-ip=$NODE_IP` cho kubelet. Kiểm tra `cat /etc/default/kubelet`.
5. Join như mục 5. Trên master thêm route ngược và đặt Calico `can-reach` theo
   mục "Worker ở mạng khác" trong README của gói master.

Máy dùng IP DHCP: nếu IP đổi, node sẽ `NotReady`. Đặt IP cố định cho máy trên
router hoặc sửa `NODE_IP`, `/etc/default/kubelet` và join lại.

## 9. Lỗi thường gặp

| Triệu chứng | Cách xử lý |
|-------------|------------|
| `Copy join-command.txt from the master` | Chưa có file trong `connect/`. Chép từ master. |
| `Expected the kubeadm join command` | File sai dạng hoặc `MASTER_IP` khác IP trong lệnh join. |
| Join lỗi token hết hạn | Master chạy `sudo bash connect/02_join_command.sh`, chép lại file. |
| `This node already has kubelet.conf` | Máy đã join. Kiểm tra trên master bằng `kubectl get nodes`. |
| Node `NotReady` sau khi bật máy | `sudo netplan apply`, kiểm tra IP và route tới master. |
| Không vào được Service IP `10.96.0.1` | Thêm route `10.96.0.0/12 via <MASTER_IP>` dưới card lab trong netplan, rồi `sudo netplan apply`. |
| `02_check_kafka.sh` timeout | `nc -zvw 3 "$MASTER_IP" 30092`; kiểm tra firewall và pod Kafka trên master. |
| `run_local.sh` báo thiếu `.venv` | Chạy `bash setup/03_python.sh`. |
| Script báo `$'\r'` | File bị đổi sang CRLF. Chạy `sed -i 's/\r$//' <file>`. |
