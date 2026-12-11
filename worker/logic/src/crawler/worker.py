import requests

from crawler.fetcher import fetch
from crawler.parser import parse
from crawler.politeness import Politeness
from crawler.retry import crawl_with_retry

USER_AGENT = "DistributedWebCrawler/0.1"


def crawl(url: str, politeness: Politeness, retries: int = 2) -> tuple[dict | None, dict | None]:
    if not politeness.allow(url):
        return None, {"url": url, "error": "Blocked by robots.txt", "attempts": 0}
    return crawl_with_retry(url, retries)


def crawl_page(url: str, politeness: Politeness) -> dict[str, object]:
    """One fetch, same record shape as a crawler pod page summary."""
    if not politeness.allow(url):
        return {"url": url, "status": "blocked", "status_code": None, "title": None}
    try:
        status, html = fetch(url, USER_AGENT, 10)
    except requests.RequestException as exc:
        return {
            "url": url,
            "status": "failed",
            "status_code": None,
            "title": None,
            "error": str(exc),
        }
    title, _content, _links = parse(html, url)
    return {"url": url, "status": "done", "status_code": status, "title": title or None}
