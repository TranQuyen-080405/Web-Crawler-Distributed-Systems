from crawler.politeness import Politeness
from crawler.retry import crawl_with_retry


def crawl(url: str, politeness: Politeness, retries: int = 2) -> tuple[dict | None, dict | None]:
    if not politeness.allow(url):
        return None, {"url": url, "error": "Blocked by robots.txt", "attempts": 0}
    return crawl_with_retry(url, retries)
