import json
from threading import Barrier
from types import SimpleNamespace

import pytest
import requests

from crawler.parser import parse_book
from crawler.worker import crawl
from main import main
from scheduler.input import read_urls
from scheduler.scheduler import run

BOOK_HTML = """
<div class="product_main">
  <h1>A Light in the Attic</h1>
  <p class="price_color">£51.77</p>
  <p class="instock availability">In stock (22 available)</p>
</div>
"""


@pytest.fixture(autouse=True)
def robots_response(monkeypatch):
    monkeypatch.setattr(
        "crawler.politeness.requests.get",
        lambda *args, **kwargs: SimpleNamespace(ok=True, text="User-agent: *\nAllow: /"),
    )


def test_book_detail_fields():
    assert parse_book(BOOK_HTML, "https://example.com/book") == {
        "url": "https://example.com/book",
        "title": "A Light in the Attic",
        "price_gbp": 51.77,
        "stock": 22,
    }
    assert (
        parse_book(BOOK_HTML.replace("In stock (22 available)", "Out of stock"), "x")["stock"] == 0
    )


@pytest.mark.parametrize("html", ["<h1>Not a detail page</h1>", BOOK_HTML.replace("£51.77", "?")])
def test_invalid_detail_page_is_rejected(html):
    with pytest.raises(ValueError):
        parse_book(html, "https://example.com/book")


@pytest.mark.parametrize("data", [{"urls": []}, [123], ["mailto:a@b.c"], ["https://x:bad"]])
def test_invalid_input(tmp_path, data):
    path = tmp_path / "input.json"
    path.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises((TypeError, ValueError)):
        read_urls(path)


def test_scheduler_runs_parallel_workers_and_collects_errors(tmp_path, monkeypatch):
    urls = [f"https://example.com/{i}" for i in range(4)]
    path = tmp_path / "input.json"
    path.write_text(json.dumps(urls), encoding="utf-8")
    barrier = Barrier(2)

    def fake_crawl(url, **kwargs):
        # Two tasks must run concurrently to pass this barrier.
        barrier.wait(timeout=5)
        if url.endswith("1"):
            return {"url": url, "status": "done", "status_code": 404, "title": None}
        return {"url": url, "status": "done", "status_code": 200, "title": "Book"}

    monkeypatch.setattr("scheduler.scheduler.crawl_page", fake_crawl)
    result = run(path, workers=2)
    assert (result["total"], result["succeeded"], result["other"]) == (4, 3, 1)
    assert [item["url"] for item in result["items"]] == urls
    assert result["items"][1]["status_code"] == 404


@pytest.mark.parametrize("failure", ["blocked", "http", "timeout", "parse"])
def test_worker_reports_failures(monkeypatch, failure):
    class Policy:
        def allow(self, url):
            return failure != "blocked"

    def fake_fetch(*args):
        if failure == "timeout":
            raise requests.Timeout("Timed out")
        return (404, "") if failure == "http" else (200, "<html></html>")

    monkeypatch.setattr("crawler.retry.fetch", fake_fetch)
    item, error = crawl("https://example.com/book", Policy(), retries=0)
    assert item is None
    assert error["url"] == "https://example.com/book"
    assert error["error"]


def test_main_reads_input_limits_urls_and_writes_output(tmp_path, monkeypatch):
    source = tmp_path / "input.json"
    output = tmp_path / "nested/2_worker.json"
    source.write_text(json.dumps([f"https://example.com/{i}" for i in range(3)]), encoding="utf-8")
    monkeypatch.setattr(
        "scheduler.scheduler.crawl_page",
        lambda url, **kwargs: {"url": url, "status": "done", "status_code": 200, "title": "A Light in the Attic"},
    )
    (tmp_path / "config.json").write_text(
        json.dumps(
            {
                "workers": 2,
                "input": "input.json",
                "output": "nested",
                "limit": 2,
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr("main.ROOT", tmp_path)
    monkeypatch.chdir(tmp_path.parent)
    main()
    result = json.loads(output.read_text(encoding="utf-8"))
    assert set(result) == {
        "name",
        "pods",
        "workers_per_pod",
        "requested",
        "total",
        "succeeded",
        "failed",
        "blocked",
        "other",
        "total_time_seconds",
        "average_time_per_link_seconds",
        "pod_runs",
        "items",
    }
    assert (result["total"], result["succeeded"], result["failed"]) == (2, 2, 0)
    assert result["name"] == "thread-crawl-1x2"
    assert len(result["items"]) == 2
    assert result["items"][0]["status"] == "done"


def test_invalid_worker_count_is_rejected_before_reading_input(tmp_path):
    with pytest.raises(ValueError, match="positive"):
        run(tmp_path / "missing.json", workers=0)


def test_empty_input(tmp_path):
    source = tmp_path / "input.json"
    source.write_text("[]", encoding="utf-8")
    result = run(source, workers=2)
    assert result["requested"] == 0
    assert result["items"] == []
    assert result["pod_runs"][0]["links"] == 0


@pytest.mark.parametrize("workers", [1, 2, 5])
def test_progress_reaches_completion(tmp_path, monkeypatch, capsys, workers):
    source = tmp_path / "input.json"
    urls = [f"https://example.com/{i}" for i in range(3)]
    source.write_text(json.dumps(urls), encoding="utf-8")

    def fake_crawl(url, **kwargs):
        if url == urls[1]:
            return {"url": url, "status": "failed", "status_code": None, "title": None, "error": "HTTP 404"}
        return {"url": url, "status": "done", "status_code": 200, "title": "A Light in the Attic"}

    monkeypatch.setattr("scheduler.scheduler.crawl_page", fake_crawl)
    result = run(source, workers=workers)
    progress = capsys.readouterr().err
    assert (result["succeeded"], result["failed"]) == (2, 1)
    for index in range(min(workers, len(urls))):
        count = len(urls[index::workers])
        assert f"Worker {index + 1} | Crawling" in progress
        assert f"{count}/{count}" in progress
    assert "100%" in progress
    assert "failed=1" in progress
    assert "QUEUEING TASKS" not in progress
    assert "PROCESSING TASKS" not in progress
    assert "COLLECTING RESULTS" not in progress


def test_unexpected_worker_error_is_propagated(tmp_path, monkeypatch):
    source = tmp_path / "input.json"
    source.write_text('["https://example.com/book"]', encoding="utf-8")

    def broken_worker(url, **kwargs):
        raise RuntimeError("Unexpected worker failure")

    monkeypatch.setattr("scheduler.scheduler.crawl_page", broken_worker)
    with pytest.raises(RuntimeError, match="Unexpected worker failure"):
        run(source, workers=2)
