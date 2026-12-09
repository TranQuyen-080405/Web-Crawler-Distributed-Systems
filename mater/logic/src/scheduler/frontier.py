from common.kafka_client import flush, publish
from common.url_utils import host_of, normalize_url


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
        host = host_of(url)
        if url in self._seen:
            return False
        publish(self._producer, self._topic, {"url": url, "depth": depth}, host)
        flush(self._producer)
        self._seen.add(url)
        return True
