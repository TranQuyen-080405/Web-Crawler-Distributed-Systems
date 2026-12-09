import json
import os
from dataclasses import dataclass
from pathlib import Path


def load_batch_config(path: Path, workers: int | None = None) -> dict[str, object]:
    config = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(config, dict):
        raise TypeError("config.json must contain a JSON object")
    if workers is not None:
        config["workers"] = workers
    workers = config.get("workers")
    if isinstance(workers, bool) or not isinstance(workers, int) or workers < 1:
        raise ValueError("workers must be a positive integer")
    limit = config.get("limit")
    if limit is not None and (isinstance(limit, bool) or not isinstance(limit, int) or limit < 1):
        raise ValueError("limit must be null or a positive integer")
    retries = config.get("retries", 2)
    if isinstance(retries, bool) or not isinstance(retries, int) or retries < 0:
        raise ValueError("retries must be a non-negative integer")
    for key in ("input", "output"):
        value = config.get(key)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{key} must be a non-empty path string")
        config[key] = (path.resolve().parent / value).resolve()
    config["output"] = (config["output"] / f"{workers}_worker.json").resolve()
    if config["input"] == config["output"]:
        raise ValueError("Input and output must be different files")
    config["limit"] = limit
    config["retries"] = retries
    return config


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
