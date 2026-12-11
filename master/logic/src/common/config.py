import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Config:
    kafka_bootstrap: str
    crawl_topic: str
    discovered_topic: str
    user_agent: str
    max_depth: int
    request_timeout: float


def load_config() -> Config:
    return Config(
        kafka_bootstrap=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
        crawl_topic=os.environ.get("CRAWL_TOPIC", "crawl-urls"),
        discovered_topic=os.environ.get("DISCOVERED_TOPIC", "discovered-links"),
        user_agent=os.environ.get("USER_AGENT", "DistributedWebCrawler/0.1"),
        max_depth=int(os.environ.get("MAX_DEPTH", "2")),
        request_timeout=float(os.environ.get("REQUEST_TIMEOUT", "10")),
    )
