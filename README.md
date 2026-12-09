# Distributed Web Crawler

Hai gói triển khai độc lập trên Ubuntu 24.04:

- [mater/](mater/README.md): mang sang máy master; setup Kubernetes/Kafka, chạy scheduler và gửi URL.
- [woker/](woker/README.md): mang sang máy worker; join cluster, kết nối Kafka và chạy crawler.

Giữ tên thư mục `mater` và `woker` theo yêu cầu. Mỗi gói có `config.env` và
ba phần `setup/`, `connect/`, `logic/`; không import mã nguồn từ gói còn lại.
Cần Internet để cài packages/images và mạng cho hai máy giao tiếp.

## Thứ tự triển khai

Hướng dẫn đầy đủ được viết theo [Distributed System — Lab 1](docs/Distributed_System__Lab_1.pdf).
Mỗi README có lệnh, kết quả **Đạt / Chưa đạt** ở từng bước và phần xử lý lỗi ở cuối.
Đi theo thứ tự phối hợp dưới đây; chỉ chuyển bước khi kiểm tra đã đạt:

1. Cả hai máy: cấu hình IP, hostname, môi trường, reboot và Python — master M0–M5, worker W0–W5.
2. Master: tạo control plane, kubeconfig, CNI và join command — M6.
3. Worker: nhận join command và join; master xác nhận hai node Ready — W6, M7.
4. Master tạo Nginx hai replicas; cả hai máy thử NodePort và kiểm tra Pod trên hai node — M8, W7.
5. Master tạo storage, namespace, hai Kafka broker/PVC và topic; hai máy kiểm tra endpoint — M9, W8.
6. Master gửi, worker nhận đủ 10 message qua topic kiểm tra riêng — M10, W8.
7. Chạy scheduler và crawler; gửi một URL, kiểm tra file mới và HTTP 2xx — M11, W9.
8. Chờ hai bên chuẩn bị thư mục kết quả mới, so file đầu vào và xác nhận sẵn sàng; sau đó gửi 500 URL, kiểm tra kết quả và consumer lag — M12, W10.
9. Nếu cần benchmark local nhiều thread: theo W11; theo dõi tài nguyên và dừng ứng dụng đúng cách ở M12, W12.

Mọi lệnh chạy trong thư mục vai trò trên đúng máy. README mỗi gói đủ dùng khi
chép riêng sang máy khác. Không cần chép repository hoặc PDF theo để làm các bước.
Nếu cluster/Kafka đã có, xác nhận đúng IP, node, topic và listener trước khi bỏ qua
các bước tạo; vẫn thực hiện kiểm tra Nginx, Kafka và crawler.

## Chạy thí nghiệm local

Crawler một máy vẫn nằm trong `woker/logic/`, dùng `config.json` và 500 URL đi kèm.
Xem phần Local benchmark trong [README worker](woker/README.md).

Từ repository dùng môi trường phát triển:

```powershell
uv sync
uv run python woker/logic/src/main.py --workers 200
uv run pytest
uv run ruff check mater/logic woker/logic tests
```

Trên Windows, file batch đã chuyển thành `woker/logic/run.bat`;
tạo môi trường `woker/.venv` theo README worker trước khi chạy.

## Tài liệu và dữ liệu giữ lại

- `latex/`: mã báo cáo.
- `docs/`: ghi chú dự án.
- `outputs/`: số liệu thí nghiệm đã có, giữ để viết báo cáo.
- `tests/`, `pyproject.toml`, `uv.lock`, `requirements.txt`: kiểm tra và phát triển tại repository.

Các lần chạy mới ghi vào `woker/logic/outputs/`.
Các script cài môi trường chỉ dùng trên máy Ubuntu đích; không cần chạy chúng
để sửa mã nguồn hoặc chạy unit tests.
