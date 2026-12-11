import requests
from tqdm import tqdm

from crawler.fetcher import fetch
from crawler.parser import parse_book


def crawl_with_retry(url: str, retries: int = 2) -> tuple[dict | None, dict | None]:
    for attempt in range(1, retries + 2):
        try:
            status, html = fetch(url, "DistributedWebCrawler/0.1", 10)
            if not 200 <= status < 300:
                raise ValueError(f"HTTP {status}")
            return parse_book(html, url), None
        except (requests.RequestException, ValueError) as exc:
            if attempt <= retries:
                tqdm.write(f"Retry {attempt}/{retries}: {url} ({exc})")
            else:
                return None, {"url": url, "error": str(exc), "attempts": attempt}
