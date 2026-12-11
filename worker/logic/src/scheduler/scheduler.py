from functools import partial
from pathlib import Path

from pqdm.threads import pqdm
from tqdm import tqdm

from crawler.politeness import Politeness
from crawler.worker import crawl
from scheduler.input import read_urls


def _run_worker(batch, crawl_one):
    jobs, progress = batch
    results = []
    succeeded = failed = 0
    for index, url in jobs:
        item, error = crawl_one(url)
        results.append((index, item, error))
        if error is None:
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
    errors = []
    politeness = Politeness("DistributedWebCrawler/0.1", timeout=10)
    # Load robots rules before threads start so workers only read the shared cache.
    for url in urls:
        politeness.allow(url)
    worker = partial(crawl, politeness=politeness, retries=retries)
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
    for _, item, error in results:
        if error is not None:
            errors.append(error)
        else:
            items.append(item)
    return {
        "total": len(urls),
        "succeeded": len(items),
        "failed": len(errors),
        "items": items,
        "errors": errors,
    }
