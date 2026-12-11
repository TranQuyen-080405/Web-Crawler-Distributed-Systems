from common.kafka_client import flush, publish
from common.url_utils import normalize_url


class Frontier:
    def __init__(self, producer, topic: str, max_depth: int):
        self._producer = producer
        self._topic = topic
        self._max_depth = max_depth
        # shortcut: dedup lasts for this process, persist it when restart recovery is needed
        self._seen: set[str] = set()

    def enqueue(self, raw_url: str, depth: int, base: str | None = None) -> bool:
        url = normalize_url(raw_url, base)
        if url is None or depth > self._max_depth:
            return False
        if url in self._seen:
            return False
        # Full URL, not hostname: one site must be able to fill every crawl-urls partition.
        publish(self._producer, self._topic, {"url": url, "depth": depth}, url)
        flush(self._producer)
        self._seen.add(url)
        return True
