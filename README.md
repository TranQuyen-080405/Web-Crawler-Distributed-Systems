# Distributed Web Crawler

A distributed crawler on Kubernetes and Kafka. The repo has two packages.
Each machine downloads only the package for its role:

- [master/](master/README.md): Kubernetes control plane, Kafka, the crawler Deployment, URL sending, result collection, and the monitor.
- [worker/](worker/README.md): join the cluster, run crawler pods, and run the one-machine thread crawler.

```text
            ┌──────────────────────────────┐
            │ master 192.168.56.10         │
            │ control plane, kafka-1       │
            │ send_urls.sh, monitor :8088  │
            └──────┬────────────────┬──────┘
          host-only│                │route via the host
   ┌───────────────┴──────┐  ┌──────┴────────────────┐
   │ worker 192.168.56.11 │  │ ubuntu26 192.168.1.21 │
   │ kafka-0, crawler pod │  │ kafka-2, crawler pod  │
   └──────────────────────┘  └───────────────────────┘
```

## Download a package

On the master:

```bash
curl -fsSL https://raw.githubusercontent.com/TranQuyen-080405/Distributed-Web-Crawler/main/master/download.sh | bash
```

On each worker:

```bash
curl -fsSL https://raw.githubusercontent.com/TranQuyen-080405/Distributed-Web-Crawler/main/worker/download.sh | bash
```

## Setup order

| Step | Master | Worker |
|------|--------|--------|
| 1 | Edit `config.env`, run `setup/01..02`, reboot, run `setup/03` | Edit `config.env`, run `setup/01..02`, reboot, run `setup/03` |
| 2 | `connect/01_init_cluster.sh`, send `join-command.txt` to the worker | Wait for the join file |
| 3 | Wait for the worker to join | `connect/01_join_cluster.sh` |
| 4 | Label the worker nodes and check that every node is `Ready` | |
| 5 | `connect/03_kafka.sh`, `connect/04_check_kafka.sh` | `connect/02_check_kafka.sh` |
| 6 | Edit `connect/crawler.env`, run `connect/apply_crawler.sh` | Crawler pods start by themselves |
| 7 | `logic/send_urls.sh --input ...`, read `output/kube-crawl-PxW.json` | Optional: `logic/run_local.sh` for the thread comparison |

Each package README has the commands, the checks, how to restore the lab IP, and common errors. A worker on a different network from the master has its own section in both READMEs.

## Rest of the repo

- `latex/`: report source.
- `docs/`: project notes and the lab brief.
- `outputs/`: result JSON for the report. Thread series `1` to `500`, lab threads `thread_1` to `thread_8`, and Kubernetes `kube-crawl-2x1` to `kube-crawl-2x4`.
- `tests/`, `pyproject.toml`, `uv.lock`, `requirements.txt`: checks for the source on a development machine.

```powershell
uv sync
uv run pytest
uv run ruff check master/logic worker/logic tests
```
