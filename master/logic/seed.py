import argparse
import json
from pathlib import Path
from urllib.parse import urlsplit

from common.config import load_config
from common.kafka_client import make_producer
from scheduler.frontier import Frontier


def main() -> None:
    parser = argparse.ArgumentParser(description="Send URLs to the crawler")
    parser.add_argument("urls", nargs="*", help="HTTP/HTTPS URLs")
    parser.add_argument("--input", type=Path, help="JSON file containing a URL array")
    args = parser.parse_args()
    urls = list(args.urls)
    if args.input is not None:
        loaded = json.loads(args.input.read_text(encoding="utf-8"))
        if not isinstance(loaded, list):
            parser.error("Input must be a JSON array of URLs")
        urls.extend(loaded)
    if not urls:
        parser.error("Provide URLs or --input")
    for url in urls:
        if not isinstance(url, str):
            parser.error("Every URL must be a string")
        try:
            parts = urlsplit(url)
            valid = parts.scheme in ("http", "https") and parts.hostname and parts.port != 0
        except ValueError:
            valid = False
        if not valid or any(char.isspace() for char in url):
            parser.error(f"Invalid HTTP/HTTPS URL: {url}")
    cfg = load_config()
    producer = make_producer(cfg.kafka_bootstrap)
    frontier = Frontier(producer, cfg.crawl_topic, cfg.max_depth)
    sent = 0
    for url in urls:
        sent += frontier.enqueue(url, 0)
    print(f"Sent {sent} unique URLs")


if __name__ == "__main__":
    main()
