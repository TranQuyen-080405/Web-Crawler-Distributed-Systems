# Hướng dẫn từng bước — máy master (mater)

Dựa theo Distributed_System__Lab_1.pdf: Kubernetes trang 1–5, Kafka trang 6–9,
reset trang 10. Hướng dẫn này dùng các script đã đóng gói cho project.
Đọc theo thứ tự; chỉ chuyển bước khi đạt. Mọi lệnh trong file này chạy trên
**master**, trừ phần ghi rõ chuyển sang worker.

Kubernetes quản lý Kafka; scheduler/producer Python chạy trên host.
Bản này dùng IP API cố định, Calico v3.31.0 và Kafka NodePort. Vì vậy không chạy
thêm manifest Calico cũ hoặc chép IP Kafka Pod vào /etc/hosts theo bản PDF.
Các thay đổi cú pháp được đối chiếu với [containerd/Kubernetes](https://kubernetes.io/docs/setup/production-environment/container-runtimes/).

**Cách dùng:** từ bước chạy ứng dụng, mỗi máy cần hai terminal: một terminal giữ
chương trình chạy, một terminal để gõ lệnh kiểm tra. Mở terminal mới thì vào lại
thư mục gói và nạp config ở bước M1. Các lệnh trong khối code chạy lần lượt;
nếu một lệnh lỗi, dừng khối đó và xử lý trước khi chạy các lệnh sau.

Các từ dùng trong hướng dẫn:
- **Node** là một máy trong cluster; **Pod** là nơi Kubernetes chạy container.
- **CNI** nối mạng giữa các Pod; **kubeconfig** chứa thông tin để kubectl truy cập cluster.
- **Broker** là tiến trình Kafka; **topic** chứa message và được chia thành các **partition**.
- **Consumer group** là nhóm tiến trình nhận message; **lag** là số message chưa được commit.
- **HTTP 2xx** là mã phản hồi HTTP từ 200 đến 299.

## 1. Cài môi trường và cấu hình (setup)

### M0. Chuẩn bị hai máy và thư mục

Chuẩn bị hai máy/VM Ubuntu Server 24.04 LTS, người dùng có quyền sudo và Internet.
Master nên có tài nguyên cao hơn vì vừa chạy control plane vừa có thể chạy Pod.
Dự trù đĩa cho PVC Kafka 10 GiB mỗi broker, ngoài hệ điều hành và image.

Chép nguyên mater/ sang master, nguyên woker/ sang worker. Ví dụ master đặt ở ~/mater:

~~~bash
cd "$HOME/mater"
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

**Đạt:** đúng thư mục, đủ bốn thành phần, Ubuntu 24.04, tài nguyên còn khả dụng.
**Chưa đạt:** thiếu file/sai OS/hết đĩa: sửa trước, không chạy script trên Windows.

### M1. Chỉnh config và nạp biến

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
Ví dụ máy master dùng NODE_NAME=master, NODE_IP=192.168.56.10 và
MASTER_IP=192.168.56.10; WORKER_IP=192.168.56.11 là địa chỉ máy còn lại.
Cho lần kiểm tra crawler đầu tiên, đặt MAX_DEPTH=0 trên hai máy để giới hạn ở URL gửi vào.
MAX_DEPTH=2 dùng khi muốn crawl tiếp các liên kết được tìm thấy.

**Đạt:** các IP là IP thật, không trùng; cấu hình chung khớp bên worker.
**Chưa đạt:** còn IP ví dụ không dùng được hoặc NODE_IP sai: sửa trước M2.

### M2. Cấu hình mạng, hostname mapping và Internet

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

### M3. Cài môi trường và kiểm tra từng thành phần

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

### M4. Reboot theo lab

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

### M5. Cài môi trường Python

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

## 2. Kết nối cluster và kiểm tra Kubernetes (connect)

### M6. Tạo control plane, kubeconfig, CNI và lệnh join

Bước này dành cho cluster lab mới dùng kubeadm + Calico. Nếu cluster đã có đúng
IP và các node Ready, giữ cấu hình đang hoạt động rồi sang M7 để xác nhận.
Script vẫn áp dụng Calico khi admin.conf đã tồn tại, nên không chạy M6 trên
cluster dùng CNI khác chỉ để kiểm tra trạng thái.

~~~bash
sudo bash connect/01_init_cluster.sh
kubectl cluster-info
kubectl get nodes -o wide
kubectl get pods -n kube-system -o wide
test -s connect/join-command.txt && echo "Join command exists"
~~~

Script gọi kubeadm init với MASTER_IP:6443, lưu kubeconfig cho user gọi sudo,
bỏ taint NoSchedule để master chạy ứng dụng, cài Calico với đúng Pod CIDR/card mạng,
rồi tạo lệnh join có hạn hai giờ. Nếu admin.conf đã tồn tại, script không init lại.

**Đạt:** API truy cập được, master Ready; Calico và CoreDNS sẵn sàng;
có join-command.txt. Các Pod mới tạo có thể cần vài phút.
**Chưa đạt:** connection refused/x509, master NotReady, Calico lỗi hoặc script timeout:
xem E5/E6. Không tiếp tục khi lỗi kéo dài.

### M7. Cho worker join và xác nhận cả hai node

Nếu worker đã Ready trong đúng cluster, bỏ phần chép file/join và chỉ chạy các
lệnh xác nhận ở cuối bước này. Nếu control plane đã có nhưng worker chưa join,
tạo lệnh mới bằng `sudo bash connect/02_join_command.sh` trước khi chép.
Nếu vừa làm M6 thành công, dùng file đã được tạo.

Chép file join qua USB/SCP vào woker/connect/ của worker.
Nếu worker đã cài SSH và đường dẫn đúng, ví dụ:

~~~bash
# Thay worker_user bằng user thật trên worker.
scp connect/join-command.txt worker_user@"$WORKER_IP":~/woker/connect/join-command.txt
~~~

Trên worker làm W6 theo README của gói woker. Sau đó quay lại master:

~~~bash
kubectl get nodes -o wide
kubectl get pods -A -o wide
kubectl get daemonset calico-node -n kube-system
kubectl label node worker node-role.kubernetes.io/worker=worker --overwrite
~~~

Lệnh label dùng tên worker mặc định; thay nếu NODE_NAME bên kia khác.
Label chỉ giúp hiển thị vai trò, không làm node Ready.

**Đạt:** master và worker đều Ready, INTERNAL-IP đúng IP đã cấu hình;
Calico desired/ready=2; CoreDNS và các Pod hệ thống Running/Ready.
Job đã hoàn tất có thể có trạng thái Completed.
**Chưa đạt:** thiếu node/NotReady hoặc IP NAT sai: xem E1/E6.
Worker hiện ROLES=<none> nhưng Ready vẫn đạt trước bước gắn label.

### M8. Kiểm tra Kubernetes bằng Nginx như PDF

Dùng terminal thao tác trên master. Tạo ứng dụng kiểm tra và Service:

~~~bash
kubectl create deployment web-app --image=nginx --replicas=2
kubectl expose deployment web-app --type=NodePort --port=80
~~~

Nếu web-app đã tồn tại từ lần thử trước, bỏ hai lệnh create/expose.
Cấu hình để hai Pod bắt buộc nằm trên hai node khác nhau:

~~~bash
kubectl patch deployment web-app --type=merge -p '{
  "spec": {
    "strategy": {"type": "RollingUpdate", "rollingUpdate": {"maxUnavailable": 1, "maxSurge": 0}},
    "template": {"spec": {"affinity": {"podAntiAffinity": {
      "requiredDuringSchedulingIgnoredDuringExecution": [{
        "labelSelector": {"matchLabels": {"app": "web-app"}},
        "topologyKey": "kubernetes.io/hostname"
      }]
    }}}}
  }
}'
kubectl rollout status deployment/web-app --timeout=180s
kubectl get pods -l app=web-app -o wide
kubectl get svc web-app
NGINX_PORT="$(kubectl get svc web-app -o jsonpath='{.spec.ports[0].nodePort}')"
echo "Nginx NodePort: $NGINX_PORT"
~~~

Gửi số NGINX_PORT này cho worker làm W7. Nếu UFW active, mở cổng kiểm tra trên master:

~~~bash
if command -v ufw >/dev/null && sudo env LC_ALL=C ufw status | grep -q '^Status: active'; then
  sudo ufw allow from "$MASTER_IP" to any port "$NGINX_PORT" proto tcp
  sudo ufw allow from "$WORKER_IP" to any port "$NGINX_PORT" proto tcp
fi
~~~

**Chờ worker hoàn tất mở cổng ở W7**, rồi cả hai máy thử hai địa chỉ:

~~~bash
curl --fail --max-time 10 "http://$MASTER_IP:$NGINX_PORT"
curl --fail --max-time 10 "http://$WORKER_IP:$NGINX_PORT"
~~~

Kiểm tra thêm đường mạng trực tiếp giữa hai Pod. Đoạn dưới tự lấy hai Pod;
chỉ chạy sau khi thấy đúng hai Pod Ready, mỗi Pod trên một node:

~~~bash
POD_A="$(kubectl get pods -l app=web-app -o jsonpath='{.items[0].metadata.name}')"
POD_B="$(kubectl get pods -l app=web-app -o jsonpath='{.items[1].metadata.name}')"
NODE_A="$(kubectl get pod "$POD_A" -o jsonpath='{.spec.nodeName}')"
NODE_B="$(kubectl get pod "$POD_B" -o jsonpath='{.spec.nodeName}')"
IP_A="$(kubectl get pod "$POD_A" -o jsonpath='{.status.podIP}')"
IP_B="$(kubectl get pod "$POD_B" -o jsonpath='{.status.podIP}')"
if [ -n "$NODE_A" ] && [ -n "$NODE_B" ] && [ "$NODE_A" != "$NODE_B" ] &&
   kubectl exec "$POD_A" -- curl --fail --max-time 10 "http://$IP_B" &&
   kubectl exec "$POD_B" -- curl --fail --max-time 10 "http://$IP_A"; then
  echo "PASS: Pod-to-Pod HTTP works in both directions across two nodes."
else
  echo "CHUA DAT: check Pod placement, CNI and firewall (E7/E3)."
fi
~~~

**Đạt:** Deployment 2/2; hai Pod Ready trên hai node; cả master và worker truy cập
được hai NodePort; kiểm tra Pod-to-Pod báo PASS. Các phản hồi có Welcome to nginx!.
**Chưa đạt:** rollout không xong, curl lỗi hoặc không có PASS: xem E7/E3.
Chỉ có hai Pod Ready hoặc một lần curl NodePort thành công chưa đủ kiểm tra CNI.

Sau khi worker xác nhận W7 đạt, có thể dọn ứng dụng thử:

~~~bash
kubectl delete deployment web-app
kubectl delete service web-app
~~~

## 3. Kết nối và kiểm tra Kafka (connect)

### M9. Tạo storage, namespace, broker và topic

Trước khi chạy, báo worker chờ ở W8. Chỉ báo Kafka sẵn sàng sau khi các kiểm tra
bên dưới đạt.

~~~bash
bash connect/03_kafka.sh
kubectl get storageclass local-path
kubectl get namespace kafka
kubectl get configmap kafka-config -n kafka
kubectl get statefulset kafka -n kafka
kubectl get pods,pvc,svc -n kafka -o wide
kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic "$CRAWL_TOPIC"
kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic "$DISCOVERED_TOPIC"
bash connect/04_check_kafka.sh
~~~

Script cài Local Path Provisioner, tạo namespace kafka, ConfigMap base.properties,
headless Service cho DNS nội bộ, StatefulSet hai broker/controller, PVC 10 GiB
mỗi broker và hai Service NodePort. Sau khi broker sẵn sàng, script tạo hai topic.

Headless Service giữ tên broker ổn định; StatefulSet giữ ID và volume.
Hai client ngoài Pod dùng MASTER_IP:30092 và MASTER_IP:30093. Broker quảng bá
chính hai địa chỉ này, nên không cần host mapping cho IP Pod.

**Đạt:** StatefulSet 2/2; kafka-0/kafka-1 Running, READY=1/1; hai PVC Bound;
headless Service có CLUSTER-IP=None; NodePort đúng 30092/30093.
Mỗi topic có hai partition, replication factor 2, Leader hợp lệ và hai broker trong
ISR (danh sách các bản sao đang đồng bộ).
Script check thấy hai broker qua địa chỉ node và đủ hai topic.
**Chưa đạt:** PVC Pending, broker CrashLoopBackOff, thiếu leader/ISR/topic,
metadata timeout hoặc quảng bá DNS nội bộ cho client host: xem E8/E9.

### M10. Thử producer → consumer với 10 message như PDF

Tạo tên topic riêng cho lần kiểm tra này, rồi gửi đúng tên vừa in ra cho worker W8:

~~~bash
export LAB_TOPIC="lab-check-$(date +%Y%m%d%H%M%S)-$RANDOM"
printf 'Topic can gui cho worker: %s\n' "$LAB_TOPIC"
kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic "$LAB_TOPIC" --partitions 2 --replication-factor 2
~~~

Cho worker bắt đầu consumer W8, rồi trên master chạy:

~~~bash
.venv/bin/python - <<'PY'
import os
from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"]})
topic = os.environ["LAB_TOPIC"]
errors, delivered = [], set()

def report(error, message):
    if error:
        errors.append(str(error))
        print("Delivery failed:", error)
    else:
        delivered.add(message.value().decode())
        print(f"Delivered: {message.value().decode()} [{message.partition()}]")

for index in range(10):
    producer.produce(topic, f"Hello Kafka {index}".encode(), callback=report)
    producer.poll(0)
pending = producer.flush(30)
if pending or errors or len(delivered) != 10:
    raise SystemExit(f"FAIL: pending={pending}, errors={errors}, delivered={len(delivered)}")
print("PASS: delivered 10/10 messages")
PY
~~~

**Đạt:** master báo delivered 10/10 và worker báo received 10/10 cùng topic.
Message không cần chia đều 5–5 giữa hai partition; partition ID không phải broker ID.
**Chưa đạt:** chỉ producer thành công, consumer thiếu message/timeout, hoặc callback
báo lỗi: xem E9. Không gửi Hello Kafka vào topic crawl-urls của ứng dụng.

## 4. Chạy chương trình (logic)

### M11. Chạy scheduler, worker và kiểm tra một URL

Bảo đảm MAX_DEPTH=0 trong config.env khi thử. Trên master, terminal chạy chương trình:

~~~bash
cd "$HOME/mater"
bash logic/run.sh
~~~

Giữ terminal này mở. Worker làm W9 để chạy crawler và ghi mốc thời gian kiểm tra.

Trong terminal thao tác khác trên master, vào mater và nạp config theo M1:

~~~bash
pgrep -af 'python.*-m scheduler.main'
kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group scheduler --state
kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group crawler --state
~~~

Chờ hai group có STATE=Stable và ít nhất một member. Nếu đang tái phân chia
partition, đợi vài giây rồi chạy lại lệnh kiểm tra.
**Chỉ sau khi worker báo “Sẵn sàng nhận URL thử” ở W9**, gửi:

~~~bash
bash logic/send_urls.sh \
  https://books.toscrape.com/catalogue/a-light-in-the-attic_1000/index.html
~~~

Producer gửi URL ban đầu vào crawl-urls. Crawler nhận URL, lưu kết quả và gửi link
mới vào discovered-links; scheduler lọc theo MAX_DEPTH rồi đưa URL hợp lệ trở lại
crawl-urls.

**Đạt:** scheduler/crawler còn chạy, hai group Stable; producer báo Sent 1 unique URLs;
worker xác nhận file cập nhật sau mốc W9, đúng URL và HTTP 2xx.
**Chưa đạt:** thiếu member, tiến trình thoát, không có kết quả mới hoặc HTTP lỗi:
xem E10. Chờ worker xác nhận W9 đạt trước khi chuyển sang lô 500 URL.

### M12. Gửi 500 URL, theo dõi và dừng

Thực hiện theo ba chặng để không gửi dữ liệu khi worker đang lưu kết quả cũ.

**A. Hoàn tất lần thử trước và chuẩn bị worker.** Chưa gửi thêm URL; trong terminal
thao tác, kiểm tra:

~~~bash
kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group crawler
kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group scheduler
sha256sum logic/inputs/path.json
~~~

Chờ các partition có dữ liệu đều LAG=0. Partition rỗng với LOG-END-OFFSET=0
có thể hiện CURRENT-OFFSET/LAG là dấu -; trường hợp này không phải đang tồn đọng.

Sau đó hai bên Ctrl+C ở terminal crawler/scheduler. Worker làm W10-A để lưu kết quả
cũ, so mã SHA-256 của file đầu vào và chạy lại crawler.
Master chạy lại scheduler bằng `bash logic/run.sh` trong terminal chương trình.
Kiểm tra hai group Stable như M11.
**Chờ worker báo “Sẵn sàng nhận lô 500 URL”; không gửi trong lúc worker đang backup.**

**B. Gửi lô mới**, dùng terminal thao tác đã nạp config:

~~~bash
bash logic/send_urls.sh --input logic/inputs/path.json
~~~

**C. Theo dõi.** Lặp lại hai lệnh consumer-groups ở chặng A; worker chạy W10-B.

**Đạt:** producer báo 500 URL; worker xác nhận Successful: 500/500 trong thư mục
kết quả mới; các partition có dữ liệu của hai group không còn lag.
**Chưa đạt:** producer gửi ít hơn 500, input hai máy khác nhau, lag không giảm,
hoặc worker còn URL thiếu/lỗi: xem E10.
Lag=0 riêng lẻ chưa chứng minh crawl thành công vì task lỗi cũng có thể đã commit.
Giữ MAX_DEPTH=0 cho bài thử này; theo link tiếp sẽ làm tăng phạm vi URL.

Theo dõi tài nguyên ở terminal riêng; mỗi lệnh chạy liên tục, Ctrl+C để dừng:

~~~bash
pidstat -u -r -d -C python 1
~~~

~~~bash
ip route get 1.1.1.1
# Thay enp0s3 bằng card Internet vừa xác định, có thể khác card lab.
ifstat -i enp0s3 1
~~~

Khi đã thu kết quả, ngừng gửi URL, chờ xử lý xong rồi Ctrl+C crawler và scheduler.
Kafka/cluster vẫn chạy. Luồng Kafka hiện xử lý một URL/lượt/consumer và phân vùng
theo hostname; không dùng thời gian đó thay cho benchmark local nhiều thread.

Mở rộng Kafka cần cập nhật ID/quorum, listener, NodePort, storage và client;
không chỉ tăng replicas trong manifest hai broker. Hai controller hiện tại cần
cả hai hoạt động để giữ quorum.

## 5. Xử lý lỗi / các bước chưa đạt

### E1. Sai IP, mất Internet hoặc hostname không phân giải

Đối chiếu config.env, ip -br -4 addr, ip route và getent ahostsv4 trên cả hai máy.
Sửa đúng NETWORK_INTERFACE; không dùng 10.0.2.15 NAT trùng của hai VM làm địa chỉ node.
Nếu mất IP sau reboot, kiểm tra sudo netplan get và file 60-crawler-lab.yaml;
chạy sudo netplan generate rồi sudo netplan apply sau khi sửa.
Không thêm route Service CIDR tùy ý để che lỗi API chọn sai IP.

### E2. Swap, GPG/repository, containerd, kubelet hoặc pause image lỗi

~~~bash
sudo journalctl -u containerd -n 100 --no-pager
sudo journalctl -u kubelet -n 100 --no-pager
apt-mark showhold
sudo apt-get update
sudo containerd config dump | grep -E 'SystemdCgroup|sandbox_image|sandbox =|disabled_plugins'
~~~

- Swap còn bật: sudo swapoff -a, sửa đúng dòng swap trong /etc/fstab rồi kiểm tra sau reboot.
- Lỗi apt/DNS/GPG: sửa mạng/ngày giờ bằng timedatectl, đối chiếu repository theo VERSION_CODENAME và nhánh v1.34; không bỏ kiểm tra chữ ký.
- Cgroup sai: sửa /etc/containerd/config.toml, khóa đúng là **SystemdCgroup=true**, không phải SystemCgroup.
- CRI bị tắt: bỏ cri khỏi disabled_plugins; socket phải là /run/containerd/containerd.sock.
- Pause image lệch: lấy tên từ kubeadm config images list. Containerd 1.x dùng sandbox_image trong plugin io.containerd.grpc.v1.cri; 2.x/config v3 dùng sandbox dưới plugins.'io.containerd.cri.v1.images'.pinned_images.
Sau khi sửa runtime, sudo systemctl restart containerd; sau init/join có thể restart kubelet.
Kiểm tra lại M3; không chạy lại toàn bộ setup chỉ để sửa một khóa.
Tham chiếu: [cấu hình runtime](https://kubernetes.io/docs/setup/production-environment/container-runtimes/).

### E3. SELinux hoặc firewall chặn mạng

Nếu getenforce báo Enforcing: sudo setenforce 0 và sửa SELINUX=disabled trong
/etc/selinux/config theo lab; reboot rồi kiểm tra. Ubuntu không cài SELinux thì bỏ qua.

Nếu UFW active và Pod/NodePort bị chặn, sau khi nạp config:

~~~bash
sudo ufw route allow from "$POD_CIDR"
sudo ufw route allow to "$POD_CIDR"
sudo ufw reload
~~~

Với Nginx, mở thêm TCP NodePort thực tế cho IP máy kiểm tra:

~~~bash
sudo ufw allow from "$MASTER_IP" to any port "$NGINX_PORT" proto tcp
sudo ufw allow from "$WORKER_IP" to any port "$NGINX_PORT" proto tcp
~~~

Làm phần firewall tương ứng trên cả hai node. Nếu dùng đúng phương án đơn giản
của PDF trên mạng lab cô lập, thay bằng sudo ufw disable và
sudo systemctl disable ufw.service. Không cần thực hiện cả hai phương án.
Đạt lại khi kiểm tra hai NodePort/Nginx và test Kafka 10 message đều qua.

### E4. Lỗi venv / thiếu thư viện / Permission denied

Nếu đổi phiên bản Python: dừng chương trình, chuyển venv cũ sang tên backup,
rồi làm lại đúng một cách ở M5:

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

Chạy Python bằng user thường. Kiểm tra which python3, .venv/bin/python --version
và .venv/bin/python -m pip check. Cài lại requirements bằng đúng Python trong .venv.
Nếu .venv do lần sudo trước tạo ra, sửa ownership về user dùng gói trước khi cài.
Nếu báo $'\r' hoặc bad interpreter, chuyển file .sh/config.env về LF; gọi bằng bash
như hướng dẫn không cần chmod +x.

### E5. kubectl connection refused / x509 / sai kubeconfig

~~~bash
echo "$KUBECONFIG"
kubectl config view --minify
sudo env KUBECONFIG=/etc/kubernetes/admin.conf kubectl get nodes
~~~

Nếu lệnh sudo đúng nhưng người dùng thường lỗi, trong tài khoản sử dụng gói chạy:

~~~bash
unset KUBECONFIG
mkdir -p "$HOME/.kube"
sudo install -m 0600 -o "$(id -un)" -g "$(id -gn)" \
  /etc/kubernetes/admin.conf "$HOME/.kube/config"
kubectl get nodes
~~~


Nếu cả hai cùng lỗi, kiểm tra containerd/kubelet và MASTER_IP:6443.
Chứng chỉ chỉ hợp lệ cho IP/tên được cấp; đổi IP control plane của lab cũ có thể cần E12.

### E6. Worker không join / node NotReady / Calico lỗi

Token quá hai giờ: sudo bash connect/02_join_command.sh; chép file mới rồi join lại.
Kiểm tra nc -zvw 3 "$MASTER_IP" 6443 trên worker và Internal-IP trên master.

~~~bash
kubectl describe node worker
kubectl get pods -n kube-system -o wide
kubectl logs -n kube-system -l k8s-app=calico-node -c install-cni --tail=80
kubectl logs -n kube-system -l k8s-app=calico-node -c calico-node --tail=80
~~~

NetworkPluginNotReady: kiểm tra CNI, Pod CIDR không trùng LAN, sysctl, route và
UDP 4789/TCP 179 hai chiều. Nếu kubelet chọn sai IP, sửa /etc/default/kubelet
theo NODE_IP rồi restart kubelet. CNI không sửa được bằng cách chỉ tăng timeout.
Đạt lại khi cả hai node Ready và Calico ready=2.

### E7. Nginx Pending / ImagePullBackOff / timeout / lỗi liên Pod

Xem kubectl describe pod -l app=web-app và kubectl get events --sort-by=.lastTimestamp.
ImagePullBackOff: sửa DNS/Internet/image pull trên node lỗi.
Pending: xem thiếu tài nguyên, taint hoặc node NotReady.
Hai Pod cùng node: chạy lại khối anti-affinity ở M8, rồi chờ rollout hoàn tất;
hai node đều phải Ready và cho phép chạy Pod.
Nếu curl NodePort lỗi nhưng Pod-to-Pod đạt, kiểm tra Service/endpoints và cổng UFW.
Nếu Pod-to-Pod lỗi, kiểm tra CNI, Pod CIDR và firewall E3 trên cả hai node.
Nếu curl không có trong container do dùng image Nginx khác, đó là thiếu công cụ,
chưa thể kết luận lỗi mạng; dùng lại image nginx mặc định trong bài kiểm tra.


### E8. Kafka Pending / PVC Pending / CrashLoopBackOff

~~~bash
kubectl describe pod kafka-0 -n kafka
kubectl describe pvc datadir-kafka-0 -n kafka
kubectl logs -n local-path-storage deployment/local-path-provisioner --tail=80
kubectl logs -n kafka kafka-0 --tail=100
kubectl logs -n kafka kafka-1 --tail=100
kubectl get events -n kafka --sort-by=.lastTimestamp
~~~

WaitForFirstConsumer trước khi lên lịch Pod có thể là bình thường.
Pending kéo dài: kiểm tra storageclass local-path, dung lượng đĩa, taint và node
mà local PV đã gắn. Pod có thể không chuyển được sang node khác vì volume là local.
CrashLoop: đọc log để phân biệt config, quyền ghi volume, cluster ID/quorum hoặc mạng.
Giữ cả hai broker/controller hoạt động; không xóa PVC để thử sửa mù.
Sau khi sửa, chạy lại M9 để tạo đủ topic nếu script trước đó dừng giữa chừng.

### E9. Không kết nối Kafka / metadata timeout / thiếu message

~~~bash
nc -zvw 3 "$MASTER_IP" 30092
nc -zvw 3 "$MASTER_IP" 30093
bash connect/04_check_kafka.sh
kubectl get endpointslice -n kafka -l kubernetes.io/service-name=kafka-external-0
~~~

Hai lệnh nc ở trên dùng endpoint NodePort mặc định. Nếu chủ động dùng Kafka khác,
thay bằng host:port trong KAFKA_BOOTSTRAP; script check vẫn đọc config.env.

TCP thông nhưng metadata lỗi thường cần kiểm tra advertised.listeners:
client host phải nhận MASTER_IP:30092/30093. Nếu đang trỏ cụm theo PDF cũ, chọn
một cách hoàn chỉnh: dùng manifest NodePort của gói; hoặc giữ cụm cũ và ánh xạ
IP Pod → kafka-0/kafka-1 cùng FQDN trên **cả hai máy**, đặt bootstrap tương ứng.
Cách cũ phải cập nhật hosts sau khi Pod đổi IP; không trộn endpoint hai cách.
Kiểm tra LAB_TOPIC giống nhau, consumer đang chạy và topic mới cho mỗi test.
Đạt lại khi cả hai broker thấy được và worker nhận đủ 10 message vừa gửi.

### E10. Crawler im lặng / không có kết quả / HTTP lỗi

Kiểm tra process, hai consumer group, đúng topic, PYTHONPATH và Kafka trước.
Không chạy thẳng file Python mà quên môi trường; dùng logic/run.sh.
Trên worker kiểm tra Internet bằng curl -I URL đang thử và robots.txt;
blocked, failed hoặc done nhưng HTTP ngoài 2xx đều chưa đạt crawl thành công.
Kafka consumer hiện không áp dụng retry/thread count của local config.json.
Các URL cùng hostname vào một partition; thêm consumer thứ hai có thể vẫn nhàn rỗi.
Nếu đổi MAX_DEPTH/config.env, dừng và chạy lại Python. File tồn tại từ lần trước
không chứng minh lần hiện tại thành công; đối chiếu mtime và lag/kết quả mới.

### E11. Dọn Kafka để dựng lại từ đầu (mất dữ liệu nếu xóa PVC)

Chỉ dùng khi chủ động bỏ Kafka lab cũ; sao lưu dữ liệu cần giữ trước.

~~~bash
kubectl delete statefulset kafka -n kafka
kubectl wait --for=delete pod -l app=kafka -n kafka --timeout=180s
kubectl delete service kafka-service kafka-external-0 kafka-external-1 -n kafka
kubectl delete configmap kafka-config -n kafka
kubectl get pvc -n kafka
# Chỉ chạy khi không cần giữ message; local-path có thể xóa dữ liệu trên đĩa.
kubectl delete pvc datadir-kafka-0 datadir-kafka-1 -n kafka
~~~

Sau đó chạy lại M9 và M10. Nếu chỉ dọn topic kiểm tra, chỉ xóa LAB_TOPIC bằng
kafka-topics.sh --delete, không xóa topic project/PVC.

### E12. Reset cluster lab khi IP/topology cũ không còn dùng được

Đây là dựng lại, không phải bước sửa lỗi thường ngày. Dừng ứng dụng và sao lưu
kết quả/cấu hình/Kafka cần giữ. Reset worker trước, rồi master nếu bỏ toàn cluster:

~~~bash
sudo kubeadm reset -f --cri-socket unix:///run/containerd/containerd.sock
~~~

Kiểm tra thông báo reset. CNI config và kubeconfig cũ có thể còn; khi chắc chắn
đã bỏ cluster và kubeconfig hiện tại chỉ phục vụ lab này, lưu cấu hình cũ trước reboot:

~~~bash
if [ -d /etc/cni/net.d ]; then
  sudo mv /etc/cni/net.d "/etc/cni/net.d.before-reset-$(date +%Y%m%d-%H%M%S)"
fi
if [ -d "$HOME/.kube" ]; then
  mv "$HOME/.kube" "$HOME/.kube.before-reset-$(date +%Y%m%d-%H%M%S)"
fi
~~~

Không xóa /var/lib/kubelet khi volume vẫn còn mount. Nếu reset bị kẹt,
kiểm tra containerd và log trước khi dọn thủ công.

Trước khi reboot, sửa IP trong config.env của hai gói và áp dụng địa chỉ thật
trên hệ điều hành theo M2/W2. Nạp lại biến như M1 trên master, rồi cập nhật IP kubelet:
~~~bash
printf 'KUBELET_EXTRA_ARGS=--node-ip=%s\n' "$NODE_IP" | sudo tee /etc/default/kubelet
sudo reboot
~~~
Đăng nhập lại, kiểm tra IP/swap/containerd như M2–M4, rồi dựng lại từ M6.
Đổi IP control plane cần cấu hình API/chứng chỉ mới; chỉ sửa kubeconfig là chưa đủ.
