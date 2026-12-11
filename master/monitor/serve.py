"""Simple crawl monitor for master, worker 1, and worker 2. Runs on the master. Open http://192.168.56.10:8088 or http://127.0.0.1:8088."""

import json
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent
HOST = "0.0.0.0"
PORT = 8088
REFRESH_SEC = 2
_lock = threading.Lock()
_collect_lock = threading.Lock()
_cache = {"at": 0.0, "data": None}

COMMON_PY = r"""
import json, os, subprocess
from pathlib import Path

def machine():
    load = [float(part) for part in open("/proc/loadavg").read().split()[:3]]
    cpus = os.cpu_count() or 1
    info = {}
    for line in open("/proc/meminfo"):
        key, value = line.split(":", 1)
        info[key] = int(value.strip().split()[0])
    used = info["MemTotal"] - info["MemAvailable"]
    return {
        "load": load,
        "cpu_pct": round(100.0 * load[0] / cpus, 1),
        "ram_used_pct": round(100 * used / info["MemTotal"], 1),
        "ram_used_mb": round(used / 1024),
        "ram_total_mb": round(info["MemTotal"] / 1024),
    }

def proc(needle, in_pod=False):
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        try:
            cgroup = open(f"/proc/{pid}/cgroup", encoding="utf-8", errors="replace").read()
            container = "kubepods" in cgroup or "containerd" in cgroup
            if container != in_pod:
                continue
            cmd = open(f"/proc/{pid}/cmdline", "rb").read().replace(b"\0", b" ").decode()
            fields = subprocess.check_output(["ps", "-p", pid, "-o", "pcpu=,rss="], text=True).split()
        except (OSError, subprocess.CalledProcessError):
            continue
        if needle in cmd and "python" in cmd:
            return {"running": True, "cpu": float(fields[0]), "rss_mb": round(int(fields[1]) / 1024, 1)}
    return {"running": False, "cpu": 0.0, "rss_mb": 0.0}

def page_stats(directory):
    pages = Path(directory)
    empty = {"count": None, "ok": None, "fail": None, "files": [], "error": "missing"}
    try:
        if not pages.is_dir():
            return empty
        ok = fail = 0
        files = []
        for path in pages.glob("*.json"):
            if not path.is_file():
                continue
            stamp = path.stat().st_mtime
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                fail += 1
                files.append({"t": stamp, "ok": False})
                continue
            code = data.get("status_code") or 0
            good = data.get("status") == "done" and 200 <= code < 300
            if good:
                ok += 1
            else:
                fail += 1
            files.append({"t": stamp, "ok": good})
    except OSError:
        empty["error"] = "unreadable"
        return empty
    return {
        "count": ok + fail,
        "ok": ok,
        "fail": fail,
        "files": files,
        "error": None,
    }
"""

NODE_PY = COMMON_PY + r"""
print(json.dumps({
    "machine": machine(),
    "crawler": proc("crawler.main"),
    "pod_crawler": proc("crawler.main", True),
    "pages": page_stats("/var/lib/crawler-pages/pages"),
}))
"""

MASTER_PY = COMMON_PY + r"""
def pods():
    raw = subprocess.check_output(["kubectl", "get", "pods", "-n", "kafka", "-o", "json"], text=True)
    rows = []
    for item in json.loads(raw)["items"]:
        statuses = item["status"].get("containerStatuses") or []
        ready = sum(1 for status in statuses if status.get("ready"))
        rows.append({
            "name": item["metadata"]["name"],
            "node": item["spec"].get("nodeName") or "—",
            "ready": f"{ready}/{len(statuses) or 1}",
            "status": item["status"].get("phase") or "—",
            "restarts": sum(status.get("restartCount", 0) for status in statuses),
        })
    return rows

def crawler_pods():
    try:
        raw = subprocess.check_output(
            ["kubectl", "get", "pods", "-n", "crawl", "-l", "app=crawler", "-o", "json"],
            text=True,
            stderr=subprocess.STDOUT,
        )
        payload = json.loads(raw)
    except (OSError, subprocess.CalledProcessError, json.JSONDecodeError):
        return None
    rows = []
    for item in payload.get("items") or []:
        meta = item.get("metadata") or {}
        spec = item.get("spec") or {}
        status = item.get("status") or {}
        started = None
        for container in status.get("containerStatuses") or []:
            running = (container.get("state") or {}).get("running") or {}
            text = running.get("startedAt")
            if isinstance(text, str) and text:
                started = text
                break
        if started is None:
            text = status.get("startTime")
            if isinstance(text, str) and text:
                started = text
        rows.append({
            "name": meta.get("name") or "",
            "node": spec.get("nodeName") or "",
            "phase": status.get("phase") or "",
            "started_at": started,
        })
    return rows

def parse_cpu(text):
    raw = (text or "").strip()
    if raw.endswith("m"):
        try:
            return round(float(raw[:-1]) / 10.0, 1)
        except ValueError:
            return None
    try:
        return round(float(raw) * 100.0, 1)
    except ValueError:
        return None

def parse_mem(text):
    raw = (text or "").strip()
    for suffix, factor in (("Ki", 1 / 1024), ("Mi", 1), ("Gi", 1024), ("Ti", 1024 * 1024)):
        if raw.endswith(suffix):
            try:
                return round(float(raw[: -len(suffix)]) * factor, 1)
            except ValueError:
                return None
    return None

def crawler_usage():
    try:
        raw = subprocess.check_output(
            ["kubectl", "top", "pods", "-n", "crawl", "-l", "app=crawler", "--no-headers"],
            text=True,
            stderr=subprocess.DEVNULL,
            timeout=8,
        )
    except (OSError, subprocess.CalledProcessError):
        return {}
    usage = {}
    for line in raw.splitlines():
        parts = line.split()
        if len(parts) < 3:
            continue
        cpu = parse_cpu(parts[1])
        memory = parse_mem(parts[2])
        if cpu is None and memory is None:
            continue
        usage[parts[0]] = {"cpu": cpu, "rss_mb": memory}
    return usage

def lag(group):
    raw = subprocess.check_output([
        "kubectl", "exec", "-n", "kafka", "kafka-0", "--",
        "/opt/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server", "localhost:9092",
        "--describe", "--group", group,
    ], text=True, stderr=subprocess.DEVNULL)
    sent = left = 0
    for line in raw.splitlines():
        parts = line.split()
        if len(parts) < 6 or parts[0] == "GROUP":
            continue
        if parts[4].isdigit():
            sent += int(parts[4])
        if parts[5].isdigit():
            left += int(parts[5])
    return sent, left

sent, left = lag("crawler")
print(json.dumps({
    "machine": machine(),
    "scheduler": proc("scheduler.main"),
    "pods": pods(),
    "crawler_pods": crawler_pods(),
    "crawler_usage": crawler_usage(),
    "pages": page_stats("/var/lib/crawler-pages/pages"),
    "sent": sent,
    "remaining": left,
}))
"""


def local_json(script):
    completed = subprocess.run(
        ["python3", "-"],
        input=script.replace(chr(13) + chr(10), chr(10)).replace(chr(13), chr(10)).encode(),
        capture_output=True,
        timeout=45,
    )
    text = completed.stdout.decode("utf-8", "replace").strip()
    if completed.returncode != 0 or "{" not in text:
        error = completed.stderr.decode("utf-8", "replace").strip() or text or "local probe failed"
        raise RuntimeError(error.splitlines()[-1][:300])
    payload = text[text.find("{") :]
    data, _end = json.JSONDecoder().raw_decode(payload)
    return data


def ssh_password():
    import os

    if os.environ.get("SSHPASS") is not None:
        return os.environ["SSHPASS"]
    path = ROOT / ".sshpass"
    if path.is_file():
        return path.read_text(encoding="utf-8").rstrip("\n")
    raise RuntimeError("missing monitor/.sshpass on the master")


def ssh_json(host, script):
    import os

    env = os.environ.copy()
    env["SSHPASS"] = ssh_password()
    completed = subprocess.run(
        [
            "sshpass",
            "-e",
            "ssh",
            "-o",
            "ConnectTimeout=12",
            "-o",
            "StrictHostKeyChecking=accept-new",
            "-o",
            "PreferredAuthentications=password",
            "-o",
            "PubkeyAuthentication=no",
            host,
            "python3",
            "-",
        ],
        input=script.replace(chr(13) + chr(10), chr(10)).replace(chr(13), chr(10)).encode(),
        capture_output=True,
        timeout=45,
        env=env,
    )
    text = completed.stdout.decode("utf-8", "replace").strip()
    if completed.returncode != 0 or "{" not in text:
        error = completed.stderr.decode("utf-8", "replace").strip() or text or "SSH failed"
        raise RuntimeError(error.splitlines()[-1][:300])
    payload = text[text.find("{") :]
    data, _end = json.JSONDecoder().raw_decode(payload)
    return data

MACHINES = (
    ("master", "master"),
    ("worker", "worker 1"),
    ("ubuntu26", "worker 2"),
)


def machine_key(node):
    text = (node or "").strip().lower()
    if text in ("master", "p8s-master", "192.168.56.10"):
        return "master"
    if text in ("worker", "p8s-worker", "192.168.56.11"):
        return "worker"
    if text in ("ubuntu26", "5070ti-tin", "192.168.1.21"):
        return "ubuntu26"
    return ""


def display_name(node):
    key = machine_key(node)
    for internal, label in MACHINES:
        if internal == key:
            return label
    text = (node or "").strip()
    return text or "—"


def pods_by_machine(listed):
    grouped = {key: [] for key, _label in MACHINES}
    unmatched = []
    if not isinstance(listed, list):
        return grouped, unmatched, False
    for pod in listed:
        if not isinstance(pod, dict):
            continue
        key = machine_key(pod.get("node"))
        if key in grouped:
            grouped[key].append(pod)
        else:
            unmatched.append(pod)
    for pods in grouped.values():
        pods.sort(key=lambda pod: pod.get("name") or "")
    return grouped, unmatched, True


# A quiet gap longer than this starts a new crawl. Older result files stay
# on disk, but they must not stretch the current run's completion time.
RUN_GAP_SEC = 120


def latest_run(pages_list):
    events = []
    for pages in pages_list:
        if not isinstance(pages, dict):
            continue
        for item in pages.get("files") or []:
            if not isinstance(item, dict):
                continue
            stamp = item.get("t")
            if isinstance(stamp, bool) or not isinstance(stamp, (int, float)):
                continue
            events.append((stamp, bool(item.get("ok"))))
    events.sort(key=lambda item: item[0])
    if not events:
        return 0, 0, 0, None, None
    start = 0
    for index in range(1, len(events)):
        if events[index][0] - events[index - 1][0] > RUN_GAP_SEC:
            start = index
    chosen = events[start:]
    count = len(chosen)
    ok = sum(1 for _stamp, good in chosen if good)
    fail = count - ok
    total = None
    average = None
    if count > 1:
        total = round(chosen[-1][0] - chosen[0][0], 1)
        average = round(total / (count - 1), 1)
    return count, ok, fail, total, average


def file_count(pages):
    if isinstance(pages, dict):
        return pages.get("count")
    return None


def links_on(pages):
    count = file_count(pages)
    return count if isinstance(count, int) else 0


# Result files from earlier surveys stay on the hostPath. Count only files
# written after the crawler pod that is on that machine last started.
START_SLACK_SEC = 2


def parse_time(text):
    if not isinstance(text, str) or not text.strip():
        return None
    raw = text.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def pod_started_at(pods):
    starts = []
    for pod in pods or []:
        if not isinstance(pod, dict):
            continue
        parsed = parse_time(pod.get("started_at"))
        if parsed is not None:
            starts.append(parsed)
    if not starts:
        return None
    return min(starts)


def pages_since(pages, start):
    """Files newer than the pod start. Older files on disk are not current work."""
    if not isinstance(pages, dict):
        return {"count": None, "ok": None, "fail": None, "files": [], "error": "missing"}
    if pages.get("count") is None or start is None:
        empty = {"count": 0, "ok": 0, "fail": 0, "files": [], "error": pages.get("error")}
        if pages.get("count") is None:
            empty["count"] = None
            empty["ok"] = None
            empty["fail"] = None
        return empty
    files = []
    for item in pages.get("files") or []:
        if not isinstance(item, dict):
            continue
        stamp = item.get("t")
        if isinstance(stamp, bool) or not isinstance(stamp, (int, float)):
            continue
        if stamp + START_SLACK_SEC >= start:
            files.append(item)
    ok = sum(1 for item in files if item.get("ok"))
    return {
        "count": len(files),
        "ok": ok,
        "fail": len(files) - ok,
        "files": files,
        "error": pages.get("error"),
    }


def crawler_resources(pods, node, usage):
    node = node if isinstance(node, dict) else {}
    pod_proc = node.get("pod_crawler")
    if isinstance(pod_proc, dict) and pod_proc.get("running"):
        return pod_proc.get("cpu"), pod_proc.get("rss_mb"), True
    usage = usage if isinstance(usage, dict) else {}
    for pod in pods:
        if (pod.get("phase") or "") != "Running":
            continue
        stats = usage.get(pod.get("name") or "")
        if not isinstance(stats, dict):
            continue
        if stats.get("cpu") is not None or stats.get("rss_mb") is not None:
            return stats.get("cpu"), stats.get("rss_mb"), True
    if any((pod.get("phase") or "") == "Running" for pod in pods):
        machine = node.get("machine") if isinstance(node.get("machine"), dict) else {}
        return machine.get("cpu_pct"), machine.get("ram_used_mb"), True
    return 0.0, 0.0, False


def crawler_program(label, node, pods, usage, pages):
    cpu, rss, running = crawler_resources(pods, node, usage)
    return {
        "name": "crawler",
        "host": label,
        "running": running,
        "cpu": cpu,
        "rss_mb": rss,
        "work": "%s links written" % links_on(pages),
    }


def current_work(raw_pages, pods, listed):
    pages = raw_pages if isinstance(raw_pages, dict) else {}
    if not listed or not pods:
        return pages_since(pages, None)
    return pages_since(pages, pod_started_at(pods))


def build_crawler_pods(master, by_machine):
    grouped, unmatched, listed_ok = pods_by_machine(master.get("crawler_pods", None))
    rows = []
    errors = []
    if not listed_ok:
        errors.append("Could not list crawler pods.")
    for key, label in MACHINES:
        pods = grouped.get(key) or []
        raw = by_machine.get(key) if isinstance(by_machine.get(key), dict) else {}
        stats = current_work(raw, pods, listed_ok)
        if not listed_ok:
            rows.append({"name": "unknown", "node": label, "links_received": 0})
            continue
        if not pods:
            rows.append({"name": "none", "node": label, "links_received": 0})
            continue
        if listed_ok and pod_started_at(pods) is None and raw.get("count") is not None:
            errors.append("Could not read crawler start time on %s." % label)
        if stats.get("count") is None:
            problem = stats.get("error")
            if problem == "unreadable":
                errors.append("Could not read result files on %s." % label)
            else:
                errors.append("Result directory is missing on %s." % label)
        rows.append({
            "name": ", ".join(pod.get("name") or "—" for pod in pods),
            "node": label,
            "links_received": links_on(stats),
        })
    for pod in unmatched:
        rows.append({
            "name": pod.get("name") or "—",
            "node": display_name(pod.get("node")),
            "links_received": 0,
        })
    return rows, (" ".join(errors) if errors else None)


def label_pods(pods):
    rows = []
    for row in pods or []:
        if not isinstance(row, dict):
            continue
        item = dict(row)
        item["node"] = display_name(row.get("node"))
        rows.append(item)
    return rows


def collect():
    # This process runs on the master. Probe master locally; SSH to the workers.
    jobs = {
        "worker": ("worker@192.168.56.11", NODE_PY),
        "ubuntu26": ("tinnl@192.168.1.21", NODE_PY),
    }
    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = {
            "master": pool.submit(local_json, MASTER_PY),
            **{
                name: pool.submit(ssh_json, host, script)
                for name, (host, script) in jobs.items()
            },
        }
        nodes = {name: future.result() for name, future in futures.items()}

    by_machine = {
        key: (payload.get("pages") if isinstance(payload.get("pages"), dict) else {})
        for key, payload in nodes.items()
    }
    master = nodes["master"]
    grouped, _unmatched, listed_ok = pods_by_machine(master.get("crawler_pods"))
    current = {
        key: current_work(by_machine.get(key), grouped.get(key) or [], listed_ok)
        for key, _label in MACHINES
    }
    crawler_rows, crawler_error = build_crawler_pods(master, by_machine)
    count, ok, fail, total, average = latest_run(current.values())
    usage = master.get("crawler_usage")
    programs = [
        {
            "name": "scheduler",
            "host": "master",
            "running": master["scheduler"]["running"],
            "cpu": master["scheduler"]["cpu"],
            "rss_mb": master["scheduler"]["rss_mb"],
            "work": "reads new links",
        }
    ]
    for key, label in MACHINES:
        if key == "master":
            continue
        programs.append(
            crawler_program(label, nodes[key], grouped.get(key) or [], usage, current[key])
        )
    return {
        "time": int(time.time() * 1000),
        "master": master["machine"],
        "worker 1": nodes["worker"]["machine"],
        "worker 2": nodes["ubuntu26"]["machine"],
        "files": {
            label: file_count(current[key])
            for key, label in MACHINES
        },
        "programs": programs,
        "pods": label_pods(master.get("pods")),
        "crawler_pods": crawler_rows,
        "crawler_error": crawler_error,
        "run": {
            "count": count,
            "ok": ok,
            "fail": fail,
            "sent": master["sent"],
            "remaining": master["remaining"],
            "total_sec": total,
            "avg_sec": average,
        },
    }


def refresh_status():
    if not _collect_lock.acquire(blocking=False):
        return
    now = time.time()
    try:
        data = collect()
    except (subprocess.TimeoutExpired, OSError, json.JSONDecodeError, RuntimeError, KeyError) as exc:
        data = {"error": str(exc), "time": int(now * 1000)}
    with _lock:
        _cache["at"] = now
        _cache["data"] = data


def background_refresh():
    while True:
        refresh_status()
        time.sleep(REFRESH_SEC)


def status():
    with _lock:
        if _cache["data"] is not None:
            return _cache["data"]
    refresh_status()
    with _lock:
        if _cache["data"] is not None:
            return _cache["data"]
    return {"error": "Loading figures…", "time": int(time.time() * 1000)}


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path.startswith("/api/status"):
            body = json.dumps(status()).encode()
            self._send(200, "application/json; charset=utf-8", body)
            return
        if self.path in ("/", "/index.html"):
            self._send(200, "text/html; charset=utf-8", (ROOT / "index.html").read_bytes())
            return
        self._send(404, "text/plain; charset=utf-8", b"Not found")

    def _send(self, code, content_type, body):
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        print("[%s] %s" % (self.log_date_time_string(), fmt % args))


if __name__ == "__main__":
    threading.Thread(target=background_refresh, name="monitor-refresh", daemon=True).start()
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print("Open http://192.168.56.10:%s or http://127.0.0.1:%s" % (PORT, PORT), flush=True)
    server.serve_forever()
