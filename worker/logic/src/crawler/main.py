import json

import requests

from common.config import load_config
from common.kafka_client import flush, make_consumer, make_producer, publish
from common.url_utils import host_of
from crawler.fetcher import fetch
from crawler.parser import parse
from crawler.politeness import Politeness
from storage.output import write_page


def main() -> None:
    cfg = load_config()
    print(
        "Crawler process started: consumer group crawler, "
        f"topic {cfg.crawl_topic}, bootstrap={cfg.kafka_bootstrap}",
        flush=True,
    )
    politeness = Politeness(cfg.user_agent, cfg.request_timeout)
    consumer = make_consumer(cfg.kafka_bootstrap, "crawler", cfg.crawl_topic)
    producer = make_producer(cfg.kafka_bootstrap)
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            _handle(cfg, politeness, producer, msg.value())
            consumer.commit(message=msg)
    finally:
        consumer.close()


def _handle(cfg, politeness: Politeness, producer, raw: bytes) -> None:
    try:
        job = json.loads(raw)
        url = job["url"]
        depth = int(job["depth"])
    except (json.JSONDecodeError, KeyError, TypeError, ValueError):
        return
    if not politeness.allow(url):
        write_page(url, {"status": "blocked"})
        return
    try:
        status, html = fetch(url, cfg.user_agent, cfg.request_timeout)
    except requests.RequestException as exc:
        # shortcut: a failed fetch is not retried, upgrade when failures need a budget
        write_page(url, {"status": "failed", "error": str(exc)})
        return
    title, content, links = parse(html, url)
    write_page(url, {"status": "done", "status_code": status, "title": title, "content": content})
    for link in links:
        # discovered-links stays keyed by hostname; crawl-urls is keyed by the full URL.
        publish(
            producer,
            cfg.discovered_topic,
            {"url": link, "depth": depth + 1},
            host_of(link),
        )
    flush(producer)


if __name__ == "__main__":
    main()
