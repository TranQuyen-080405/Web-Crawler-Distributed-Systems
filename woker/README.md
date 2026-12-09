# Hướng dẫn từng bước — máy worker (woker)

Dựa theo Distributed_System__Lab_1.pdf: worker trang 4–5, kiểm tra Kubernetes
trang 5, Kafka/consumer trang 6–9, reset trang 10. File này đủ dùng khi chỉ chép
gói woker/ sang máy worker. Thực hiện theo thứ tự, kiểm tra đạt trước khi đi tiếp.
Mọi lệnh chạy trên **worker**, trừ khi ghi rõ thực hiện trên master.

Kubernetes quản lý Kafka; crawler Python chạy trên host.
Không chạy kubeadm init trên worker, không tự cài một CNI khác.
Gói dùng Kafka NodePort nên không cần chép IP Kafka Pod vào /etc/hosts.
Tên khóa runtime được đối chiếu với [hướng dẫn Kubernetes](https://kubernetes.io/docs/setup/production-environment/container-runtimes/).

**Cách dùng:** từ bước chạy ứng dụng, mỗi máy cần hai terminal: một terminal giữ
chương trình chạy, một terminal để gõ lệnh kiểm tra. Mở terminal mới thì vào lại
thư mục gói và nạp config ở bước W1. Các lệnh trong khối code chạy lần lượt;
nếu một lệnh lỗi, dừng khối đó và xử lý trước khi chạy các lệnh sau.

Các từ dùng trong hướng dẫn:
- **Node** là một máy trong cluster; **Pod** là nơi Kubernetes chạy container.
- **CNI** nối mạng giữa các Pod; **kubeconfig** chứa thông tin để kubectl truy cập cluster.
- **Broker** là tiến trình Kafka; **topic** chứa message và được chia thành các **partition**.
- **Consumer group** là nhóm tiến trình nhận message; **lag** là số message chưa được commit.
- **HTTP 2xx** là mã phản hồi HTTP từ 200 đến 299.

## 1. Cài môi trường và cấu hình (setup)

### W0. Chuẩn bị máy và chép đủ gói

Dùng Ubuntu Server 24.04 LTS, người dùng có quyền sudo, Internet và đĩa trống cho workload.
Mỗi broker Kafka dùng PVC 10 GiB trên node được xếp chạy. Ví dụ gói đặt ở ~/woker:

~~~bash
cd "$HOME/woker"
pwd
ls config.env setup connect logic
cat /etc/os-release
free -h
df -h /
~~~

Cài công cụ cần dùng ngay từ bước kế tiếp; lúc này máy phải có Internet
qua card NAT/Bridged hoặc LAN đã được cấu hình:

~~~bash
sudo apt-get update
sudo apt-get install -y nano curl iputils-ping
~~~

Nếu apt lỗi mạng, xử lý E1 trước rồi quay lại đây.

**Đạt:** đủ file của cả gói, đúng Ubuntu, máy còn RAM/đĩa khả dụng.
**Chưa đạt:** chỉ chép logic/ hoặc thiếu setup/connect/input: chép lại toàn bộ woker/.

### W1. Chỉnh config và nạp biến

Mở `config.env` bằng `nano config.env`. Hai máy dùng cùng MASTER_IP, WORKER_IP,
KUBERNETES_MINOR, POD_CIDR, SERVICE_CIDR và tên topic.
Mỗi máy có NODE_NAME và NODE_IP riêng, không được trùng máy còn lại.
Không để Pod CIDR hoặc Service CIDR trùng mạng LAN/VPN của máy.

Thông số có sẵn: Kubernetes v1.34, Calico v3.31.0, local-path v0.0.32;
Pod CIDR 172.16.0.0/16; Service CIDR 10.96.0.0/12.
NETWORK_INTERFACE là card mạng lab; PREFIX_LENGTH=24 tương ứng /24.
KAFKA_BOOTSTRAP để trống sẽ dùng MASTER_IP:30092,MASTER_IP:30093.

**Mỗi terminal mới**, chuyển vào đúng thư mục vai trò và nạp biến để chạy các
lệnh kiểm tra trong tài liệu:

~~~bash
set -a
source ./config.env
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-$MASTER_IP:30092,$MASTER_IP:30093}"
set +a
~~~

Các script tự nạp config.env; các lệnh gõ trực tiếp cần đoạn trên.
Sửa cấu hình Kafka hoặc MAX_DEPTH thì nạp lại biến và khởi động lại Python.
Sửa IP, card mạng hoặc CIDR còn cần cập nhật cấu hình hệ điều hành/cluster;
chỉ sửa config.env rồi chạy lại Python sẽ không áp dụng các thay đổi mạng.

`config.env` cấu hình node và luồng Kafka. `logic/config.json` chỉ cấu hình
benchmark local trên worker; đổi workers trong JSON không tăng consumer Kafka.
Ví dụ máy worker dùng NODE_NAME=worker, NODE_IP=192.168.56.11 và
WORKER_IP=192.168.56.11; MASTER_IP=192.168.56.10 là địa chỉ master.
Nếu thêm node khác, đặt hostname/IP riêng và cập nhật cấu hình mạng tương ứng.
Lần thử crawler đầu tiên dùng MAX_DEPTH=0 giống master; muốn khám phá link tiếp
thì đổi MAX_DEPTH trên master và khởi động lại scheduler.

**Đạt:** NODE_NAME khác master, NODE_IP đúng máy này; IP và topic khớp master.
**Chưa đạt:** trùng hostname/IP hoặc bootstrap sai: sửa trước W2.

### W2. Cấu hình mạng, hostname mapping và Internet

~~~bash
# Chỉ chạy nếu cần gán IP cho card lab riêng.
sudo bash setup/01_network.sh
ip -br -4 addr
ip route
ping -c 3 "$MASTER_IP"
ping -c 3 "$WORKER_IP"
curl -I --connect-timeout 10 https://pkgs.k8s.io
~~~

Đây là bước phối hợp đầu tiên: hai máy cùng hoàn tất cấu hình IP rồi mới thử ping
qua lại. Nếu máy đã có IP ổn định, bỏ lệnh setup/01_network.sh và chỉ kiểm tra.
Script ghi IP vào Netplan để giữ sau reboot; không dùng nó cho card đang giữ
default route. Với hai laptop chạy VM, Host-only riêng của từng laptop không
tự nối với nhau: dùng Bridged/LAN/VPN có route giữa hai VM.

Trên **cả hai máy**, mở `sudo nano /etc/hosts` và đặt đúng IP/tên, ví dụ:

~~~text
192.168.56.10 master
192.168.56.11 worker
~~~

Thay tên nếu đổi NODE_NAME; sửa các dòng cũ trùng tên, đặc biệt dòng trỏ master
về 127.x hoặc IP NAT. Cú pháp đúng là **IP trước, hostname sau**.

~~~bash
getent ahostsv4 master
getent ahostsv4 worker
~~~

**Đạt:** mỗi máy có đúng NODE_IP; hai địa chỉ node liên lạc được; phân giải tên
ra đúng IP; curl nhận phản hồi HTTP, kể cả redirect.
**Chưa đạt:** IP thiếu/trùng, route sai, tên trả IP khác, lỗi DNS/Internet.
Nếu ICMP bị chặn, ping thất bại chưa đủ kết luận; kiểm tra TCP sau khi API/Kafka
được khởi tạo. Xử lý ở E1.

### W3. Cài môi trường và kiểm tra từng thành phần

~~~bash
sudo bash setup/02_environment.sh
~~~

Script thực hiện các phần cài đặt trong PDF: tắt swap hiện tại và trong fstab,
đặt hostname, nạp overlay/br_netfilter, bật ba sysctl mạng, thêm GPG key/repository
Docker và Kubernetes, cài containerd/kubelet/kubeadm/kubectl, bật service,
đặt SystemdCgroup=true và kubelet --node-ip. Nó cũng cài Python, sysstat, ifstat,
unzip và nc. Phiên bản kubelet/kubeadm/kubectl được apt-mark hold.

Nếu UFW đang bật, thêm quyền chuyển tiếp lưu lượng Pod trước khi tạo/join cluster:

~~~bash
if command -v ufw >/dev/null && sudo env LC_ALL=C ufw status | grep -q '^Status: active'; then
  sudo ufw route allow from "$POD_CIDR"
  sudo ufw route allow to "$POD_CIDR"
  sudo ufw reload
fi
~~~

PDF tắt firewall toàn bộ cho lab. Script hiện tại mở các cổng cần dùng nếu UFW
đang active: TCP 6443, 10250, 179, 30092–30093; UDP 4789 và nguồn Pod CIDR.
Nếu mạng Pod/NodePort vẫn bị chặn, xem E3; không bỏ qua bước kiểm tra firewall.

~~~bash
hostnamectl --static
swapon --show
lsmod | grep -E 'overlay|br_netfilter'
sysctl net.bridge.bridge-nf-call-iptables net.ipv4.ip_forward net.bridge.bridge-nf-call-ip6tables
ls -l /etc/apt/keyrings/docker.gpg /etc/apt/keyrings/kubernetes-apt-keyring.gpg
apt-cache policy containerd.io kubeadm
containerd --version
kubeadm version -o short
kubelet --version
kubectl version --client
sudo systemctl is-active containerd
sudo systemctl is-enabled containerd kubelet
sudo containerd config dump | grep -E 'SystemdCgroup|sandbox_image|sandbox ='
kubeadm config images list | grep '/pause:'
cat /etc/default/kubelet
if command -v getenforce >/dev/null; then getenforce; else echo "SELinux not installed"; fi
if command -v ufw >/dev/null; then sudo ufw status verbose; else echo "UFW not installed"; fi
~~~

**Đạt:** hostname đúng NODE_NAME; swapon không có dòng thiết bị; hai module có mặt;
ba sysctl bằng 1; key/repository có mặt; công cụ Kubernetes cùng nhánh v1.34;
containerd active, service enabled; SystemdCgroup=true; --node-ip đúng.
SELinux không cài/Disabled/Permissive; firewall cho phép lưu lượng cần thiết.
Đối chiếu pause image với kubeadm; nếu khác xem E2.

**Chưa đạt:** script dừng, containerd failed, swap còn bật, thiếu module,
SystemdCgroup=false hoặc SELinux Enforcing. Xem E2/E3.
Kubelet chưa active trước init/join có thể do chưa có cấu hình cluster; kiểm tra
lại sau init/join, không reset cluster chỉ vì trạng thái này.

### W4. Reboot theo lab

~~~bash
sudo reboot
~~~

Đăng nhập lại bằng người dùng thường, vào lại thư mục vai trò, nạp biến như bước cấu hình.

~~~bash
ip -br -4 addr
swapon --show
sudo systemctl is-active containerd
~~~

**Đạt:** IP vẫn đúng, swap vẫn tắt, containerd active.
**Chưa đạt:** IP mất sau reboot hoặc swap bật lại: xem E1/E2, sửa trước khi init/join.

### W5. Cài môi trường Python

Chọn **một** trong hai cách dưới đây trước khi tạo venv. Các lệnh tạo/cài venv
chạy bằng **người dùng thường**, không sudo.

**Cách A — dùng python3 của Ubuntu (phù hợp project hiện tại):**

~~~bash
bash setup/03_python.sh
.venv/bin/python --version
.venv/bin/python -m pip check
.venv/bin/python -c "import confluent_kafka; print('Kafka Python OK')"
~~~

Script tạo .venv ngay trong gói và cài logic/requirements.txt.
Không cần activate vì các script chạy thẳng .venv/bin/python.

**Cách B — dùng đúng Python 3.10 theo khuyến nghị trong PDF:** bỏ Cách A và chạy
khối dưới. Nếu đã có venv bằng Python khác, xem E4 trước khi tạo lại.

~~~bash
sudo apt-get install -y software-properties-common
sudo add-apt-repository ppa:deadsnakes/ppa -y
sudo apt-get update
sudo apt-get install -y python3.10 python3.10-venv
python3.10 -m venv .venv
.venv/bin/python -m pip install --upgrade pip
.venv/bin/python -m pip install -r logic/requirements.txt
.venv/bin/python -m pip check
~~~

**Đạt:** Python >=3.10 (hoặc đúng 3.10 nếu chọn nhánh lab), pip check báo
No broken requirements found, import Kafka thành công.
**Chưa đạt:** thiếu venv, lỗi quyền, thiếu module hoặc không tải được package: xem E4.
Kiểm tra thêm thư viện crawler:

~~~bash
.venv/bin/python -c "import requests, bs4, pqdm, tqdm; print('Crawler Python OK')"
~~~

**Đạt bổ sung:** in Crawler Python OK. **Chưa đạt:** quay lại E4 để cài đúng requirements.

## 2. Kết nối cluster và kiểm tra Kubernetes (connect)

### W6. Nhận join command và tham gia cluster

Nếu node đã Ready trong đúng cluster, xác nhận với master rồi sang W7.
Nếu chưa join, dừng ở đây cho tới khi master hoàn tất bước tạo control plane/CNI và sinh
join-command.txt. Chép file mới vào woker/connect/ bằng USB hoặc SCP.
Nếu chọn SCP và worker chưa có SSH server, trên worker chạy:

~~~bash
sudo apt-get install -y openssh-server
sudo systemctl enable --now ssh
if command -v ufw >/dev/null && sudo env LC_ALL=C ufw status | grep -q '^Status: active'; then
  sudo ufw allow from "$MASTER_IP" to any port 22 proto tcp
fi
~~~

Báo master tên user đăng nhập và đường dẫn thư mục woker thực tế để chép file.


~~~bash
test -s connect/join-command.txt && echo "Join command exists"
nc -zvw 3 "$MASTER_IP" 6443
sudo bash connect/01_join_cluster.sh
sudo systemctl is-active kubelet
~~~

File phải chứa lệnh kubeadm join của đúng MASTER_IP:6443 và còn hạn hai giờ.
Script đọc các tham số, kiểm tra endpoint, rồi join bằng NODE_NAME hiện tại.

Nhờ người thao tác trên **master** chạy:

~~~bash
kubectl get nodes -o wide
kubectl get pods -n kube-system -o wide
kubectl get daemonset calico-node -n kube-system
~~~

**Đạt:** cổng API kết nối được; kubeadm báo node đã join; kubelet active;
trên master, worker Ready với đúng INTERNAL-IP và Calico ready=2 cho hai node.
**Chưa đạt:** token hết hạn, timeout, x509, tên node trùng hoặc NotReady: xem E5/E6.
Worker không có admin kubeconfig mặc định; kubectl không chạy được trên worker
không tự có nghĩa join thất bại. Kiểm tra node từ master.

Nếu script báo đã có kubelet.conf, chỉ bỏ qua join khi master xác nhận đúng node
này đã Ready trong đúng cluster; không coi thông báo đó là bằng chứng đã kết nối.

### W7. Kiểm tra Nginx qua hai node như PDF

Chờ master tạo ứng dụng Nginx ở M8 và gửi số NodePort thực tế.
Trong terminal thao tác trên worker đã nạp config:

~~~bash
read -r -p "Nhap NodePort Nginx do master cung cap: " NGINX_PORT
if command -v ufw >/dev/null && sudo env LC_ALL=C ufw status | grep -q '^Status: active'; then
  sudo ufw allow from "$MASTER_IP" to any port "$NGINX_PORT" proto tcp
  sudo ufw allow from "$WORKER_IP" to any port "$NGINX_PORT" proto tcp
fi
~~~

Báo master: **“Worker đã mở cổng, có thể kiểm tra Nginx.”** Sau đó chạy:

~~~bash
curl --fail --max-time 10 "http://$MASTER_IP:$NGINX_PORT"
curl --fail --max-time 10 "http://$WORKER_IP:$NGINX_PORT"
~~~

Master kiểm tra mỗi node có một Pod và chạy thử HTTP trực tiếp giữa hai Pod ở M8.

**Đạt:** cả hai URL trên worker trả Welcome to nginx!, phía master cũng truy cập
được và kiểm tra Pod-to-Pod báo PASS.
**Chưa đạt:** timeout/refused, Pod chưa Ready hoặc kiểm tra liên Pod lỗi: xem E7/E3.
Không lấy cố định cổng 30553 hoặc IP trong hình PDF. Báo master kết quả trước khi
master dọn web-app. Sau bước này, chờ master triển khai Kafka rồi sang W8.

## 3. Kết nối và kiểm tra Kafka (connect)

### W8. Kiểm tra broker rồi nhận 10 message như PDF

Đợi master báo M9 đã đạt. Các lệnh nc dưới đây kiểm tra NodePort mặc định của gói;
nếu chủ động dùng KAFKA_BOOTSTRAP khác, thay bằng đúng host:port đã cấu hình.

~~~bash
nc -zvw 3 "$MASTER_IP" 30092
nc -zvw 3 "$MASTER_IP" 30093
bash connect/02_check_kafka.sh
~~~

**Đạt kết nối:** thấy hai broker qua địa chỉ node và hai topic, mỗi topic hai partition.
**Chưa đạt:** TCP lỗi, metadata timeout hoặc thiếu topic: xem E8.
Bản này không cần FQDN/Pod IP trong hosts. Nếu dùng cluster Kafka cũ theo PDF,
đọc E8 để chọn đúng một cách kết nối hoàn chỉnh.

Nhận tên topic vừa được master tạo ở M10. Trong terminal đã nạp cấu hình W1,
dán riêng tên đó vào dòng hỏi bên dưới; không tự đặt lại tên và không dán cả lệnh export:

~~~bash
read -r -p "Dan ten topic moi do master cung cap: " LAB_TOPIC
export LAB_TOPIC
.venv/bin/python - <<'PY'
import os
import time
from confluent_kafka import Consumer

topic = os.environ["LAB_TOPIC"]
consumer = Consumer({
    "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
    "group.id": "lab-check-" + topic,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
consumer.subscribe([topic])
expected = {f"Hello Kafka {index}" for index in range(10)}
received = set()
deadline = time.monotonic() + 180
try:
    print("Waiting for the master's 10 messages...", flush=True)
    while received != expected and time.monotonic() < deadline:
        message = consumer.poll(1)
        if message is None:
            continue
        if message.error():
            raise RuntimeError(str(message.error()))
        value = message.value().decode()
        print(f"Received {value} from {message.topic()}[{message.partition()}] offset={message.offset()}")
        if value in expected:
            received.add(value)
        consumer.commit(message=message, asynchronous=False)
    if received != expected:
        raise SystemExit(f"FAIL: received {len(received)}/10; missing={sorted(expected - received)}")
finally:
    consumer.close()
print("PASS: received 10/10 messages")
PY
~~~

Báo master bắt đầu producer 10 message trong lúc consumer đang chờ.
Consumer chờ tối đa 180 giây. Nếu hết thời gian, master tạo topic mới và hai phía làm lại.

**Đạt toàn bước:** worker báo PASS received 10/10 đúng topic vừa dùng và master
báo delivered 10/10. Phân bố 2–8 hay 5–5 giữa partition đều có thể bình thường.
**Chưa đạt:** chỉ thấy message cũ/thiếu message, lỗi group hoặc timeout: xem E8/E9.
Không dùng topic crawl-urls cho chuỗi Hello Kafka vì crawler cần message JSON.

## 4. Chạy chương trình và kiểm tra kết quả (logic)

### W9. Chạy Kafka crawler, kiểm tra một URL từ master

Trên worker, terminal chạy chương trình:

~~~bash
cd "$HOME/woker"
bash logic/run.sh
~~~

Giữ terminal này mở. Trong **terminal kiểm tra** khác, vào woker và nạp config theo W1.
Trước khi master gửi URL thử, ghi mốc thời gian trên worker:

~~~bash
pgrep -af 'python.*-m crawler.main'
export CRAWL_CHECK_STARTED_AT="$(.venv/bin/python -c 'import time; print(time.time())')"
echo "Worker san sang nhan URL thu."
~~~

Báo master **“Sẵn sàng nhận URL thử”**. Master kiểm tra group và gửi URL ở M11.
Sau đó dùng **chính terminal kiểm tra vừa ghi mốc** để đọc kết quả:

~~~bash
.venv/bin/python - <<'PY'
import json
import os
from hashlib import sha256
from pathlib import Path
from datetime import datetime

started = float(os.environ.get("CRAWL_CHECK_STARTED_AT", "0"))
if started <= 0:
    raise SystemExit("CHUA DAT: prepare the time marker before asking the master to send.")
url = "https://books.toscrape.com/catalogue/a-light-in-the-attic_1000/index.html"
path = Path("logic/outputs/pages") / (sha256(url.encode()).hexdigest() + ".json")
if not path.exists():
    raise SystemExit("CHUA DAT: no result file yet; wait briefly, then check Kafka/process.")
try:
    modified = path.stat().st_mtime
    data = json.loads(path.read_text(encoding="utf-8"))
except (OSError, json.JSONDecodeError):
    raise SystemExit("CHUA DAT: result may still be writing; check again shortly.")
if modified < started:
    raise SystemExit("CHUA DAT: this file predates the test; wait for a new result.")
print("File:", path)
print("Updated:", datetime.fromtimestamp(modified).isoformat())
print("URL:", data.get("url"))
print("Status:", data.get("status"), "HTTP:", data.get("status_code"))
print("Title:", data.get("title"))
if data.get("url") != url or data.get("status") != "done" or not 200 <= data.get("status_code", 0) < 300:
    raise SystemExit("CHUA DAT: inspect the result and the HTTP/network error.")
print("PASS: a new result exists with the expected URL and HTTP 2xx.")
PY
~~~

Nếu còn chờ, chỉ chạy lại khối đọc kết quả, **không tạo lại mốc thời gian**
sau khi master đã gửi. Nếu đóng terminal kiểm tra, ghi mốc mới và nhờ master gửi lại.

**Đạt:** process còn chạy; file mới hơn mốc vừa ghi, đúng URL, status=done và HTTP 2xx;
master thấy group crawler có member.
**Chưa đạt:** chưa có file khi còn xử lý thì chờ và kiểm tra lại; nếu tiến trình thoát,
lag bị kẹt, blocked/failed hoặc HTTP ngoài 2xx thì xem E9.
Trong code hiện tại, status=done riêng lẻ chưa đủ vì có thể đi cùng HTTP lỗi.
Báo master W9 đạt trước khi chuyển sang lô 500 URL.

### W10. Nhận lô 500 URL và kiểm tra đủ kết quả

Giữ MAX_DEPTH=0; phối hợp với master M12 theo hai phần sau.

**A. Chuẩn bị trước khi master gửi.** Báo master chưa gửi thêm URL.
Để hai chương trình chạy đến khi master xác nhận không còn message tồn đọng ở
cả hai group. Sau đó Ctrl+C ở terminal crawler; master cũng dừng scheduler.
Trong terminal kiểm tra trên worker:

~~~bash
sha256sum logic/inputs/path.json
if [ -d logic/outputs/pages ]; then
  BACKUP_DIR="logic/outputs/pages-before-$(date +%Y%m%d-%H%M%S)-$RANDOM"
  mv -- logic/outputs/pages "$BACKUP_DIR"
  echo "Da luu ket qua cu tai $BACKUP_DIR"
fi
~~~

So mã SHA-256 với master. Nếu khác, thống nhất và chép cùng file đầu vào sang hai
máy trước khi chạy. Kết quả cũ được giữ lại và không bị tính nhầm cho lô mới.

Chạy lại `bash logic/run.sh` trong terminal chương trình; master chạy lại scheduler
và kiểm tra hai group Stable. Báo master **“Sẵn sàng nhận lô 500 URL”**.
Giữ terminal crawler chạy; master lúc này mới gửi lô ở M12-B.

**B. Kiểm tra lô mới.** Trong terminal kiểm tra, lặp lại đoạn dưới trong lúc xử lý:

~~~bash
PYTHONPATH="$PWD/logic/src" .venv/bin/python - <<'PY'
import json
from hashlib import sha256
from pathlib import Path
from common.url_utils import normalize_url

raw = json.loads(Path("logic/inputs/path.json").read_text(encoding="utf-8"))
if not isinstance(raw, list) or not all(isinstance(url, str) for url in raw):
    raise SystemExit("CHUA DAT: input must be a JSON array of URL strings.")
urls = {normalize_url(url) for url in raw}
if None in urls or len(raw) != 500 or len(urls) != 500:
    raise SystemExit("CHUA DAT: this test needs 500 valid, distinct input URLs.")
ok, problems = 0, []
for url in sorted(urls):
    path = Path("logic/outputs/pages") / (sha256(url.encode()).hexdigest() + ".json")
    if not path.exists():
        problems.append((url, "missing"))
        continue
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        problems.append((url, "writing/incomplete JSON"))
        continue
    if data.get("url") == url and data.get("status") == "done" and 200 <= data.get("status_code", 0) < 300:
        ok += 1
    else:
        problems.append((url, data.get("status"), data.get("status_code"), data.get("error")))
print(f"Successful: {ok}/{len(urls)}")
for problem in problems[:5]:
    print(problem)
if problems:
    raise SystemExit("CHUA DAT: wait if still processing; otherwise inspect the listed errors.")
print("PASS: all 500 input URLs have successful result files.")
PY
~~~

**Đạt:** Successful: 500/500 trong thư mục pages mới và master xác nhận không còn
message tồn đọng. Partition rỗng có LOG-END-OFFSET=0 và dấu - ở cột lag vẫn hợp lệ.
**Chưa đạt:** còn missing trong lúc đang chạy thì chờ; khi queue đã hết mà file
thiếu/lỗi, hoặc lag không giảm thì xem E9/E10.
Chỉ đếm file hoặc chỉ xem lag không đủ vì URL lỗi vẫn có thể đã commit.

Theo dõi tài nguyên ở terminal riêng; mỗi lệnh chạy liên tục, Ctrl+C để dừng:

~~~bash
pidstat -u -r -d -C python 1
~~~

~~~bash
ip route get 1.1.1.1
# Thay enp0s3 bằng card Internet thực tế.
ifstat -i enp0s3 1
~~~

Các URL cùng hostname được đưa về cùng partition, nên consumer thứ hai có thể
nhàn rỗi. Hai partition cho tối đa hai consumer được gán partition trong group.
Luồng này xử lý một URL/lượt/consumer; workers trong config.json không áp dụng.

### W11. Benchmark local riêng, không cần Kafka

Đây là nhánh chạy độc lập với Kafka. Dừng crawler Kafka và các lệnh theo dõi nếu
muốn đo thời gian local trong điều kiện ít tải nền; ghi lại trạng thái Kafka/cluster
khi dùng số liệu so sánh.

Chỉnh `logic/config.json` cho lần kiểm tra ngắn:

~~~json
{
  "workers": 2,
  "input": "inputs/path.json",
  "output": "outputs",
  "limit": 2,
  "retries": 2
}
~~~

~~~bash
.venv/bin/python -m json.tool logic/config.json
bash logic/run_local.sh --workers 2
.venv/bin/python -m json.tool logic/outputs/2_worker.json
~~~

**Đạt:** terminal có progress và tóm tắt; JSON total=2, succeeded=2, failed=0,
có title/price_gbp/stock và hai trường timing. Đây là kết quả book crawler local,
khác file page text/status của Kafka.
**Chưa đạt:** config không hợp lệ, file không tạo, requests/parser lỗi: xem E4/E10.

Sau khi đạt, đổi limit=null để chạy đủ 500 URL, chọn workers mong muốn.
Nếu chạy trên Windows, dùng bản mã nguồn của gói woker trên máy Windows,
mở PowerShell ngay trong thư mục đó và tạo venv Windows riêng.
File run.bat vẫn chạy năm nhóm đã cân bằng:

~~~powershell
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r logic\requirements.txt
.\logic\run.bat
~~~

**Đạt khi chạy đủ:** total=500 và kiểm tra succeeded/failed cùng thời gian thực tế;
nếu có URL lỗi thì xử lý nguyên nhân trước khi dùng số liệu so sánh.
Nếu cần container local và máy đã có Docker CLI/daemon, trong logic/:

~~~bash
docker build -t crawler-local .
docker run --rm -v "$PWD/outputs:/app/outputs" crawler-local
~~~

Setup Kubernetes dùng containerd, không tự cài Docker CLI; Docker là nhánh tùy chọn.

### W12. Dừng ứng dụng

Dừng gửi URL mới trên master, chờ các kiểm tra cần thiết, rồi Ctrl+C ở terminal
crawler; báo master dừng scheduler. Không đóng terminal bằng reset node.

~~~bash
pgrep -af 'python.*-m crawler.main'
~~~

**Đạt:** không còn crawler process của lần chạy; file kết quả vẫn có.
**Chưa đạt:** còn process khác đang chạy: xác định PID/terminal đúng, dừng bằng Ctrl+C.
Kafka và node vẫn chạy sau khi ứng dụng dừng.

## 5. Xử lý lỗi / các bước chưa đạt

### E1. Sai IP / Host-only không thông / IP mất sau reboot

So ip -br -4 addr, ip route và config.env trên hai máy.
VM trên hai laptop không nối với nhau chỉ nhờ trùng subnet Host-only.
Chọn Bridged/LAN/VPN có route, tránh IP NAT 10.0.2.15 trùng giữa VM.
Sửa các entry master/worker trong /etc/hosts; dùng đúng IP trước tên sau.
Nếu mất IP, xem sudo netplan get và /etc/netplan/60-crawler-lab.yaml rồi
sudo netplan generate, sudo netplan apply. Script mạng không dùng cho default NIC.

### E2. Swap / runtime / cgroup / repo / kubelet lỗi

~~~bash
swapon --show
sudo journalctl -u containerd -n 100 --no-pager
sudo journalctl -u kubelet -n 100 --no-pager
sudo containerd config dump | grep -E 'SystemdCgroup|sandbox_image|sandbox =|disabled_plugins'
kubeadm config images list | grep '/pause:'
cat /etc/default/kubelet
~~~

- Swap còn: sudo swapoff -a, sửa dòng swap thật trong fstab và kiểm tra sau reboot.
- Lỗi apt/GPG/DNS: kiểm tra Internet, timedatectl, key/repo và cùng nhánh Kubernetes v1.34.
- Đặt đúng SystemdCgroup=true; CRI không được nằm trong disabled_plugins.
- Pause image phải khớp kubeadm: containerd 1.x dùng sandbox_image; 2.x/config v3 dùng sandbox trong plugins.'io.containerd.cri.v1.images'.pinned_images.
- Kubelet phải có --node-ip đúng; sửa /etc/default/kubelet nếu node chọn nhầm NAT.
Sau sửa, sudo systemctl restart containerd; sau join, restart kubelet và kiểm tra
lại trên master. Kubelet chưa có cấu hình trước join có thể chưa active.
Tham chiếu: [cấu hình runtime](https://kubernetes.io/docs/setup/production-environment/container-runtimes/).

### E3. SELinux / firewall chặn Pod hoặc NodePort

Nếu SELinux Enforcing: sudo setenforce 0, sửa SELINUX=disabled trong
/etc/selinux/config theo lab và reboot. Không cài SELinux thì không cần bước này.
Nếu UFW active, ngoài port mà setup đã mở, cho phép forward Pod CIDR:

~~~bash
sudo ufw route allow from "$POD_CIDR"
sudo ufw route allow to "$POD_CIDR"
sudo ufw reload
~~~

Với Nginx, mở NodePort thực tế từ hai IP đang kiểm tra:

~~~bash
sudo ufw allow from "$MASTER_IP" to any port "$NGINX_PORT" proto tcp
sudo ufw allow from "$WORKER_IP" to any port "$NGINX_PORT" proto tcp
~~~

Phối hợp cấu hình cả master. Có thể dùng cách tắt UFW như PDF trong mạng lab
cô lập: sudo ufw disable; sudo systemctl disable ufw.service.
Chọn một phương án; kiểm tra lại Nginx và Kafka end-to-end để kết luận.

### E4. Venv/module/quyền truy cập hoặc CRLF

Nếu đổi phiên bản Python: dừng chương trình, chuyển venv cũ sang tên backup,
rồi làm lại đúng một cách ở W5:

~~~bash
if [ -d .venv ]; then
  mv -- .venv ".venv-before-python-change-$(date +%Y%m%d-%H%M%S)-$RANDOM"
fi
~~~

Nếu chỉ sai quyền do đã chạy sudo, từ đúng thư mục gói:

~~~bash
sudo chown -R "$(id -un):$(id -gn)" .venv
.venv/bin/python -m pip install -r logic/requirements.txt
~~~

Dùng .venv/bin/python -m pip check và cài lại logic/requirements.txt bằng chính
Python đó. Không dùng sudo để tạo/cài venv. Nếu venv cũ thuộc root, sửa ownership
về user sử dụng gói. Thiếu venv: cài python3-venv; cần đúng 3.10 thì chọn nhánh W5.
Module common không tìm được: chép đủ gói và dùng script logic/run.sh/run_local.sh.
Lỗi $'\r'/bad interpreter: đổi .sh và config.env sang LF rồi gọi bằng bash.

### E5. Join timeout / token hết hạn / endpoint hoặc tên node sai

~~~bash
nc -zvw 3 "$MASTER_IP" 6443
hostnamectl --static
cat /etc/default/kubelet
sudo journalctl -u kubelet -n 100 --no-pager
~~~

Token hết hạn: master chạy sudo bash connect/02_join_command.sh; chép file mới,
không dùng token.txt của lab cũ. File phải là một dòng kubeadm join đúng endpoint;
không thêm sudo hoặc xuống dòng thủ công vào nội dung.
Node đã tồn tại: master kiểm tra node đó có đúng là máy này không.
Nếu đúng và Ready, bỏ join; nếu là node cũ cần thay, xem E11.
Lỗi chứng chỉ/IP master đổi: phối hợp master xử lý cluster cũ, không bỏ xác thực TLS.

### E6. Join xong nhưng NotReady / Calico restart

Nhờ master xem describe node, Pod hệ thống và log calico-node/install-cni trên
worker. Kiểm tra IP thật, Pod CIDR, module/sysctl và cổng UDP 4789/TCP 179.
API phải tới được MASTER_IP:6443. Không dùng route tạm tới Service CIDR để che
việc control plane quảng bá nhầm IP NAT. Sửa cấu hình runtime/node IP thực sự,
rồi xem lại node Ready/Calico ready=2; tăng timeout đơn thuần không sửa lỗi mạng.

### E7. Nginx không truy cập được hoặc hai Pod cùng node

Lấy lại NodePort thực tế từ master, thử cả hai IP node.
Master xem describe pod/events, kiểm tra image pull, taint, tài nguyên và endpoint.
Nếu hai Pod cùng một node, master áp dụng pod anti-affinity trong phần lỗi Nginx
của hướng dẫn master rồi kiểm tra một Pod mỗi node.
Curl timeout dù Pod Ready: kiểm tra firewall E3 cả hai máy trước khi kết luận CNI đạt.

### E8. Kafka metadata timeout / broker không thấy / không nhận đủ 10 message

~~~bash
nc -zvw 3 "$MASTER_IP" 30092
nc -zvw 3 "$MASTER_IP" 30093
bash connect/02_check_kafka.sh
~~~

Hai lệnh nc ở trên dùng endpoint NodePort mặc định. Nếu chủ động dùng Kafka khác,
thay bằng host:port trong KAFKA_BOOTSTRAP; script check vẫn đọc config.env.
Master kiểm tra kafka-0/kafka-1, PVC Bound, leader/ISR và log broker.
Client host phải nhận metadata là IP node:30092/30093.
Nếu metadata chỉ trả DNS Pod, đang trỏ listener/cluster cũ: thống nhất một cách kết nối.
Với cách PDF cũ, master cung cấp IP Pod thật; cả hai máy cần hosts dạng:

~~~text
<POD_IP_0> kafka-0 kafka-0.kafka-service.kafka.svc.cluster.local
<POD_IP_1> kafka-1 kafka-1.kafka-service.kafka.svc.cluster.local
~~~

Đây chỉ là mẫu của phương án cũ; không chép nguyên placeholder. Phải có route tới
Pod và sửa hosts khi IP Pod đổi. Bản NodePort của project không cần các dòng đó.
Nếu chỉ thiếu message: so LAB_TOPIC, dùng tên topic mới, kiểm tra producer đã gửi
trong 180 giây và consumer đang chờ. TCP thành công riêng lẻ chưa chứng minh Kafka đạt.

### E9. Crawler chờ mãi / không có file / blocked, failed hoặc HTTP lỗi

Nhờ master kiểm tra group crawler có member và partition, task topic có dữ liệu,
scheduler chạy đúng config và cả hai group dùng đúng topic.
Cùng group/hostname có thể làm một consumer nhàn rỗi; không phải node hỏng.
Group có offset cũ và hết task sẽ chờ; gửi lại một URL mới/URL thử từ master.
Không reset offset hoặc xóa topic đang chạy để thử sửa.

Kiểm tra curl -I URL thực tế và robots.txt. Worker hiện có thể ghi status=done
cho HTTP ngoài 2xx, nên luôn xét status_code; failed cần đọc error.
Nếu trang bị chặn, đừng bỏ robots.txt chỉ để làm test qua.
File cũ có thể còn; so mtime, đúng URL và các kết quả mới. Trong lúc ghi file,
JSON chưa hoàn chỉnh có thể cần kiểm tra lại sau vài giây.

### E10. Local benchmark lỗi / hiểu nhầm số workers hoặc thời gian

Chạy .venv/bin/python -m json.tool logic/config.json; workers/limit dương,
limit có thể null, retries không âm. Các đường dẫn trong JSON tính từ logic/.
File Kafka nằm ở logic/outputs/pages/, còn local là logic/outputs/N_worker.json.
Kafka hiện không dùng workers/retries của file JSON; benchmark local mới dùng chúng.
Với local HTTP/parse lỗi, đọc errors và attempts trong JSON; kiểm tra trang có đúng
book detail, có title/price/stock. Timing là thời gian toàn lô, không phải latency HTTP.
Nếu Docker không có, dùng run_local.sh; Docker không cần để hoàn thành luồng host.

### E11. Thay worker cũ / reset lab khi cấu hình IP cũ không còn phù hợp

Chỉ dùng khi chủ động bỏ membership cũ. Dừng crawler, sao lưu kết quả cần giữ.
Nếu node có broker/PV local, phối hợp master bảo toàn dữ liệu Kafka trước;
thao tác này làm gián đoạn workload trên worker.

Trên worker:

~~~bash
sudo kubeadm reset -f --cri-socket unix:///run/containerd/containerd.sock
~~~

Trên master, khi đã xác nhận bỏ đúng node worker cũ:

~~~bash
kubectl delete node worker
~~~

Dùng đúng tên node thật. Sau reset thành công, CNI config cũ có thể còn; chuyển
/etc/cni/net.d sang tên backup trước reboot nếu dựng lại lab:

~~~bash
if [ -d /etc/cni/net.d ]; then
  sudo mv /etc/cni/net.d "/etc/cni/net.d.before-reset-$(date +%Y%m%d-%H%M%S)"
fi
~~~

Không xóa thẳng /var/lib/kubelet khi volume còn mount. Trước khi reboot, sửa
config.env và áp dụng địa chỉ thật theo W2. Nạp lại biến như W1, rồi cập nhật IP kubelet:
~~~bash
printf 'KUBELET_EXTRA_ARGS=--node-ip=%s\n' "$NODE_IP" | sudo tee /etc/default/kubelet
sudo reboot
~~~
Đăng nhập lại, kiểm tra IP/swap/containerd như W2–W4, lấy join command mới rồi làm W6.
Nếu master cũng đổi IP/control plane, master phải dựng lại cluster trước khi worker join.
