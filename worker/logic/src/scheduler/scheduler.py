import socket
from functools import partial
from pathlib import Path

from pqdm.threads import pqdm
from tqdm import tqdm

from crawler.politeness import Politeness
from crawler.worker import crawl_page
from scheduler.input import read_urls


def _outcome(item: dict) -> str:
    status = item.get("status")
    code = item.get("status_code")
    if status == "done" and isinstance(code, int) and 200 <= code < 300:
        return "succeeded"
    if status == "failed":
        return "failed"
    if status == "blocked":
        return "blocked"
    return "other"


def _run_worker(batch, crawl_one):
    jobs, progress = batch
    results = []
    succeeded = failed = 0
    for index, url in jobs:
        item = crawl_one(url)
        results.append((index, item))
        if _outcome(item) == "succeeded":
            succeeded += 1
        else:
            failed += 1
        progress.set_postfix(ok=succeeded, failed=failed, refresh=False)
        progress.update(1)
    return results


def run(
    input_path: Path, workers: int, limit: int | None = None, retries: int = 2
) -> dict[str, object]:
    if workers < 1 or (limit is not None and limit < 1):
        raise ValueError("Worker count and limit must be positive")
    urls = read_urls(input_path)
    if limit is not None:
        urls = urls[:limit]
    items = []
    politeness = Politeness("DistributedWebCrawler/0.1", timeout=10)
    # Load robots rules before threads start so workers only read the shared cache.
    for url in urls:
        politeness.allow(url)
    worker = partial(crawl_page, politeness=politeness)
    jobs = list(enumerate(urls))
    batches = [jobs[i::workers] for i in range(min(workers, len(urls)))]
    progress_bars = [
        tqdm(
            total=len(batch),
            desc=f"Worker {i + 1} | Crawling",
            position=i,
            unit="url",
            dynamic_ncols=True,
            postfix={"ok": 0, "failed": 0},
        )
        for i, batch in enumerate(batches)
    ]
    try:
        groups = pqdm(
            list(zip(batches, progress_bars)),
            partial(_run_worker, crawl_one=worker),
            n_jobs=workers,
            disable=True,
            exception_behaviour="immediate",
        )
    finally:
        # Close rows in display order so the final summary starts below all workers.
        for progress in progress_bars:
            progress.close()
    results = sorted(result for group in groups for result in group)
    counts = {"succeeded": 0, "failed": 0, "blocked": 0, "other": 0}
    node = socket.gethostname()
    for _, item in results:
        record = {
            "url": item.get("url"),
            "status": item.get("status"),
            "status_code": item.get("status_code"),
            "title": item.get("title"),
            "pod": "local",
            "node": node,
        }
        if item.get("error"):
            record["error"] = item["error"]
        items.append(record)
        counts[_outcome(record)] += 1
    return {
        "name": f"thread-crawl-1x{workers}",
        "pods": 1,
        "workers_per_pod": workers,
        "requested": len(urls),
        "total": len(items),
        "succeeded": counts["succeeded"],
        "failed": counts["failed"],
        "blocked": counts["blocked"],
        "other": counts["other"],
        "total_time_seconds": 0.0,
        "average_time_per_link_seconds": 0.0,
        "pod_runs": [
            {
                "pod": "local",
                "node": node,
                "links": len(items),
                "succeeded": counts["succeeded"],
                "failed": counts["failed"],
                "blocked": counts["blocked"],
                "other": counts["other"],
                "time_seconds": 0.0,
            }
        ],
        "items": items,
    }
