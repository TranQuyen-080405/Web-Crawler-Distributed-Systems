#!/usr/bin/env bash
source "$(dirname -- "${BASH_SOURCE[0]}")/../setup/common.sh"
"$ROOT/.venv/bin/python" - <<'PY'
import os
from confluent_kafka.admin import AdminClient

metadata = AdminClient({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"]}).list_topics(timeout=10)
for broker in metadata.brokers.values():
    print(f"Broker {broker.id}: {broker.host}:{broker.port}")
for name in (os.environ["CRAWL_TOPIC"], os.environ["DISCOVERED_TOPIC"]):
    topic = metadata.topics.get(name)
    if topic is None or topic.error:
        raise SystemExit(f"Missing or unavailable topic: {name}")
    print(f"Topic {name}: {len(topic.partitions)} partitions")
PY
