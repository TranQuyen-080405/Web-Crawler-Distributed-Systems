import json
from threading import Barrier
from types import SimpleNamespace

import pytest
import requests

from crawler.worker import crawl
from scheduler.scheduler import run

URL = "https://example.com/book"
BOOK_HTML = """
<div class="product_main"><h1>Book</h1><p class="price_color">£10.00</p>
<p class="availability">In stock (3 available)</p></div>
"""


class Policy:
    def __init__(self, allowed=True):
        self.allowed = allowed
        self.checks = 0

    def allow(self, url):
        self.checks += 1
        return self.allowed

    def wait(self, url):
        pytest.fail("Requests must not wait for a shared delay")


@pytest.mark.parametrize(
    "failure", [requests.Timeout, requests.ConnectionError, 408, 429, 500, 503]
)
def test_transient_failure_retries_same_url_without_delay(monkeypatch, failure):
    policy = Policy()
    calls = []

    def fake_fetch(url, *args):
        calls.append(url)
        if len(calls) == 1:
            if isinstance(failure, int):
                return failure, ""
            raise failure("Temporary failure")
        return 200, BOOK_HTML

    monkeypatch.setattr("crawler.retry.fetch", fake_fetch)
    item, error = crawl(URL, policy, retries=2)
    assert error is None
    assert item["title"] == "Book"
    assert calls == [URL, URL]
    assert policy.checks == 1


@pytest.mark.parametrize("retries", [0, 1, 2])
def test_retry_budget_is_bounded_and_reports_last_error(monkeypatch, capsys, retries):
    policy = Policy()
    calls = []

    def failing_fetch(url, *args):
        calls.append(url)
        raise requests.Timeout(f"Timeout #{len(calls)}")

    monkeypatch.setattr("crawler.retry.fetch", failing_fetch)
    item, error = crawl(URL, policy, retries=retries)
    assert item is None
    assert calls == [URL] * (retries + 1)
    assert policy.checks == 1
    assert error == {"url": URL, "error": f"Timeout #{retries + 1}", "attempts": retries + 1}
    output = capsys.readouterr().out
    assert output.count("Retry ") == retries
    if retries:
        assert f"Retry {retries}/{retries}: {URL}" in output


@pytest.mark.parametrize("status", [404, 403, 200])
def test_http_or_parse_error_is_retried(monkeypatch, status):
    calls = []

    def fake_fetch(url, *args):
        calls.append(url)
        return status, "<html>Not a book page</html>"

    monkeypatch.setattr("crawler.retry.fetch", fake_fetch)
    item, error = crawl(URL, Policy(), retries=5)
    assert item is None
    assert error["url"] == URL
    assert calls == [URL] * 6
    assert error["attempts"] == 6


@pytest.mark.parametrize("status", [403, 404, 200])
def test_http_or_parse_failure_can_recover_after_redownload(monkeypatch, status):
    calls = []

    def fake_fetch(url, *args):
        calls.append(url)
        if len(calls) == 1:
            return status, "<html>Incomplete page</html>"
        return 200, BOOK_HTML

    monkeypatch.setattr("crawler.retry.fetch", fake_fetch)
    item, error = crawl(URL, Policy(), retries=1)
    assert error is None
    assert item["title"] == "Book"
    assert calls == [URL, URL]


def test_robots_denial_never_fetches(monkeypatch):
    def forbidden_fetch(*args):
        pytest.fail("A robots-blocked URL must not be fetched")

    monkeypatch.setattr("crawler.retry.fetch", forbidden_fetch)
    item, error = crawl(URL, Policy(allowed=False), retries=2)
    assert item is None
    assert error == {"url": URL, "error": "Blocked by robots.txt", "attempts": 0}


def test_exhausted_http_error_is_reported(monkeypatch):
    policy = Policy()
    monkeypatch.setattr("crawler.retry.fetch", lambda *args: (503, ""))
    item, error = crawl(URL, policy, retries=2)
    assert item is None
    assert error == {"url": URL, "error": "HTTP 503", "attempts": 3}
    assert policy.checks == 1


def test_scheduler_counts_recovered_url_once_and_keeps_input_order(tmp_path, monkeypatch):
    urls = [f"https://example.com/{i}" for i in range(3)]
    source = tmp_path / "input.json"
    source.write_text(json.dumps(urls), encoding="utf-8")
    attempts = {url: 0 for url in urls}

    def fake_fetch(url, *args):
        attempts[url] += 1
        if url == urls[2]:
            return 404, ""
        if attempts[url] == 1:
            raise requests.Timeout("First attempt failed")
        return 200, BOOK_HTML

    monkeypatch.setattr("crawler.retry.fetch", fake_fetch)
    monkeypatch.setattr("scheduler.scheduler.Politeness", lambda *args, **kwargs: Policy())
    result = run(source, workers=2, retries=1)
    assert (result["total"], result["succeeded"], result["failed"]) == (3, 2, 1)
    assert [item["url"] for item in result["items"]] == urls[:2]
    assert result["errors"] == [{"url": urls[2], "error": "HTTP 404", "attempts": 2}]
    assert attempts == {urls[0]: 2, urls[1]: 2, urls[2]: 2}


def test_workers_fetch_concurrently_with_robots_loaded_once(tmp_path, monkeypatch):
    urls = ["https://example.com/first", "https://example.com/second"]
    source = tmp_path / "input.json"
    source.write_text(json.dumps(urls), encoding="utf-8")
    robots_calls = []
    barrier = Barrier(2)

    def robots_get(url, **kwargs):
        robots_calls.append(url)
        return SimpleNamespace(ok=True, text="User-agent: *\nAllow: /")

    def fake_fetch(url, *args):
        # A shared request lock would prevent both workers reaching this barrier.
        barrier.wait(timeout=5)
        return 200, BOOK_HTML

    def forbidden_sleep(*args):
        pytest.fail("Request scheduling must not introduce a sleep")

    monkeypatch.setattr("crawler.politeness.requests.get", robots_get)
    monkeypatch.setattr("crawler.retry.fetch", fake_fetch)
    monkeypatch.setattr("time.sleep", forbidden_sleep)
    result = run(source, workers=2, retries=0)
    assert result["succeeded"] == 2
    assert result["failed"] == 0
    assert [item["url"] for item in result["items"]] == urls
    assert robots_calls == ["https://example.com/robots.txt"]
