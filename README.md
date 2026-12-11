# Distributed Web Crawler

Crawler phân tán chạy trên Kubernetes và Kafka. Repo có hai gói triển khai
độc lập; mỗi máy chỉ cần tải gói của vai trò mình:

- [master/](master/README.md): control plane Kubernetes, Kafka, Deployment crawler, gửi URL, gom kết quả, monitor, khảo sát.
- [worker/](worker/README.md): join cluster, chạy pod crawler, bản crawler nhiều thread trên một máy.

```text
            ┌──────────────────────────────┐
            │ master 192.168.56.10         │
            │ control plane, kafka-1       │
            │ send_urls.sh, monitor :8088  │
            └──────┬────────────────┬──────┘
          host-only│                │route qua máy host
   ┌───────────────┴──────┐  ┌──────┴────────────────┐
   │ worker 192.168.56.11 │  │ ubuntu26 192.168.1.21 │
   │ kafka-0, pod crawler │  │ kafka-2, pod crawler  │
   └──────────────────────┘  └───────────────────────┘
```

## Tải gói

Trên máy master:

```bash
curl -fsSL https://raw.githubusercontent.com/TranQuyen-080405/Distributed-Web-Crawler/main/master/download.sh | bash
```

Trên mỗi máy worker:

```bash
curl -fsSL https://raw.githubusercontent.com/TranQuyen-080405/Distributed-Web-Crawler/main/worker/download.sh | bash
```

## Thứ tự phối hợp

| Bước | Master | Worker |
|------|--------|--------|
| 1 | Sửa `config.env`, chạy `setup/01..02`, reboot, `setup/03` | Sửa `config.env`, chạy `setup/01..02`, reboot, `setup/03` |
| 2 | `connect/01_init_cluster.sh`, gửi `join-command.txt` cho worker | Chờ file join |
| 3 | Chờ worker join | `connect/01_join_cluster.sh` |
| 4 | Gắn nhãn worker, kiểm tra các node `Ready` | |
| 5 | `connect/03_kafka.sh`, `connect/04_check_kafka.sh` | `connect/02_check_kafka.sh` |
| 6 | Sửa `connect/crawler.env`, chạy `connect/apply_crawler.sh` | Pod crawler tự chạy |
| 7 | `logic/send_urls.sh --input ...`, đọc `output/kube-crawl-PxW.json` | Có thể chạy `logic/run_local.sh` để so sánh |

Chi tiết từng bước, lệnh kiểm tra, cách bật lại IP và lỗi thường gặp nằm
trong README của từng gói. Worker ở mạng khác master có mục riêng trong cả hai README.

## Phần còn lại của repo

- `latex/`: mã nguồn báo cáo.
- `docs/`: ghi chú dự án và đề bài lab.
- `outputs/`: số liệu đo bằng crawler nhiều thread trên một máy, dùng cho báo cáo.
- `tests/`, `pyproject.toml`, `uv.lock`, `requirements.txt`: kiểm tra mã nguồn trên máy phát triển.

```powershell
uv sync
uv run pytest
uv run ruff check master/logic worker/logic tests
```
