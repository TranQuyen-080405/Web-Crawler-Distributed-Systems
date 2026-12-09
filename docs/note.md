1. Bài toán
Crawl một lượng link web lớn trên mạng về bằng nhiều worker crawl
Khi scale up số lượng worker lên hàng nghìn, chục nghìn thì tài của mỗi một máy sẽ tăng lên, đồng thời việc sử dụng duy nhất một thiết bị phần cừng cũng là điểm nghẻn cho việc gửi request (tất cả nghìn worker cùng gửi request từ một máy làm cho bằng thông bị chia nhỏ ra cho từng request). Làm cho tốc độ crawl giảm rõ rết.
---------
số liệu thực tế nhóm chạy program với các config sau:
1. Setup lock: mỗi link crawl tốn một giây, dù có scale lên thì thời gian cho 500 link vẫn là 500s
2. Setup không lock: chạy program từ 1-500 node, 500 worker khi chạy hết thì tốn 92s còn với 400 worker khi chạy 5 lượt mỗi lần [...] thì chỉ tốn 21s, lần lượt 

Từ đây có thể thấy được điểm nghẽn dễ nhìn thấy ở đây của việc sử dụng nhiều worker crawl không phải là hiệu năng phần cừng (một woker crawl không tốn quá nhiều hiệu năng phần cứng) mà chính là băng thông của một thiết bị độc lập.
Từ lập luận trên có thể đặt ra giả định rằng nếu scale up số lượng máy tính (phần cứng thật) để chạy program này, thì số lượng băng thông để gửi request sẽ tăng lên đang kể, được mô hình hóa bằng công thức sau [...]

Từ giả định đó, Mục đích của nhóm cho project này chính là thử nghiệm chạy hàng loạt worker (số lượng: n) trên một phần cứng duy nhất và trên 2 phần cứng để xem sự khác nhau của mức độ tải của 2 project, đồng thời cũng dựng nên một dockerfile scripts để có thể setup hệ thống này nhanh chóng dễ dàng.


Lý thuyết triển khai:

1. Crawl web logic and worker scale logic

2. Kubernate, docker setup (k3d)

3. scale up worker container

------
Đề tài khảo sát ảnh hưởng của số lượng worker đồng thời và số máy vật lý đến hiệu năng crawl web. Trong thử nghiệm ban đầu trên một máy, cấu hình có lock xử lý 500 URL trong khoảng 500 giây. Khi bỏ lock, cấu hình 500 worker hoàn thành lô thử nghiệm trong 92 giây.

Nhóm đặt giả thuyết rằng ở mức đồng thời cao, tải mạng trên một máy có thể giới hạn thông lượng crawl. Phân bổ worker lên hai máy có thể cải thiện thông lượng nếu cả hai máy còn băng thông khả dụng và đường truyền chung đáp ứng được lưu lượng tăng thêm.

Để kiểm chứng, nhóm chạy cùng danh sách URL với cùng tổng số worker trên hai cấu hình: toàn bộ worker trên một máy vật lý và worker phân bổ trên hai máy vật lý. Nhóm so sánh thời gian hoàn thành, số URL thành công mỗi giây, tỷ lệ lỗi và mức sử dụng mạng, CPU, RAM. Nhóm cũng đóng gói crawler bằng Docker và xây dựng script để lặp lại quá trình triển khai.
----------

----------
Mục lý thuyết	Nên giải thích gì
1. Logic crawler và phân chia URL	Một worker xử lý một URL như thế nào, hệ thống giới hạn bao nhiêu tác vụ đồng thời, và ai quyết định URL nào về Pod nào. Với demo POST /run của bạn, gửi mỗi URL thành một request để Service có thể phân phối các kết nối đến nhiều Pod. Nếu gửi cả 500 URL trong một request, một Pod sẽ nhận request đó.
2. Đóng gói và triển khai	Docker đóng gói chương trình thành image. Kubernetes tạo Pod từ image và xếp Pod lên node. Dùng k3d trên Windows để demo nhiều node trên một máy. Khi đo trên hai máy vật lý, bố trí để crawler thực sự chạy trên cả hai máy, chẳng hạn dùng K3s.
3. Mở rộng và đo hiệu năng	Phân biệt ba thao tác tăng số tác vụ đồng thời trong một Pod, tăng số Pod, và thêm node. Khi so sánh một máy với hai máy, giữ nguyên tổng mức đồng thời. Ví dụ, chạy hai Pod có mức đồng thời tối đa 200 mỗi Pod trong cả hai lần thử, rồi đổi từ cả hai Pod trên một máy sang mỗi máy một Pod.



------------
1. Chia URL trong code hiện có
Ngay sau khi đọc danh sách urls, thêm đoạn này trước khi đưa URL vào các worker. Kubernetes cấp JOB_COMPLETION_INDEX là 0 hoặc 1. Với 500 URL, mỗi Pod lấy 250 URL. Số worker bên trong từng Pod vẫn do code của bạn cấu hình. Kubernetes
import osindex = int(os.environ["JOB_COMPLETION_INDEX"])urls = urls[index::2]print(f"Phần {index}: {len(urls)} URL", flush=True)


2. Gửi code và chạy trên cluster
Từ thư mục có main.py và crawler_input_500.json, chạy lệnh dưới đây. ConfigMap đưa hai file nhỏ vào cluster để cả hai Pod đọc được. Ví dụ giả sử crawler chạy được với Python 3.12 và thư viện chuẩn. Kubernetes
kubectl create configmap crawler-src --from-file=main.py --from-file=crawler_input_500.json

Tạo crawler-job.yaml với nội dung sau. parallelism: 2 cho phép hai Pod chạy đồng thời. topologySpreadConstraints dàn chúng theo node. Kubernetes
apiVersion: batch/v1
kind: Job
metadata:
  name: crawler
spec:
  completionMode: Indexed
  completions: 2
  parallelism: 2
  template:
    metadata:
      labels:
        app: crawler
    spec:
      restartPolicy: Never
      topologySpreadConstraints:
        - maxSkew: 1
          topologyKey: kubernetes.io/hostname
          whenUnsatisfiable: DoNotSchedule
          labelSelector:
            matchLabels:
              app: crawler
      containers:
        - name: crawler
          image: python:3.12-slim
          workingDir: /app
          command: ["python", "-u", "main.py"]
          volumeMounts:
            - name: source
              mountPath: /app
      volumes:
        - name: source
          configMap:
            name: crawler-src

kubectl apply -f crawler-job.yaml
kubectl get pods -l app=crawler -o wide
kubectl logs -l app=crawler --prefix

Cách đọc kết quả: Cột NODE hiện hai VM khác nhau thì Kubernetes đã xếp crawler lên cả hai máy. Log hiện Phần 0: 250 URL và Phần 1: 250 URL thì code đã chia đầu vào cho hai Pod. Xem trạng thái Completed và log crawl thành công để xác nhận cả hai phần đã chạy xong.