import json

from common.config import load_config
from common.kafka_client import make_consumer, make_producer
from scheduler.frontier import Frontier


def main() -> None:
    cfg = load_config()
    print(
        "Scheduler process started: consumer group scheduler, "
        f"topic {cfg.discovered_topic} -> {cfg.crawl_topic}, "
        f"MAX_DEPTH={cfg.max_depth}, bootstrap={cfg.kafka_bootstrap}",
        flush=True,
    )
    producer = make_producer(cfg.kafka_bootstrap)
    frontier = Frontier(producer, cfg.crawl_topic, cfg.max_depth)
    consumer = make_consumer(cfg.kafka_bootstrap, "scheduler", cfg.discovered_topic)
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            _handle(frontier, msg.value())
            consumer.commit(message=msg)
    finally:
        consumer.close()


def _handle(frontier: Frontier, raw: bytes) -> None:
    try:
        job = json.loads(raw)
        frontier.enqueue(job["url"], int(job["depth"]))
    except (json.JSONDecodeError, KeyError, TypeError, ValueError):
        return


if __name__ == "__main__":
    main()
