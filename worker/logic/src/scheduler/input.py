import json
from pathlib import Path
from urllib.parse import urlsplit


def read_urls(path: Path) -> list[str]:
    urls = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(urls, list):
        raise TypeError("Input must be a JSON array of URLs")
    for index, url in enumerate(urls, start=1):
        if not isinstance(url, str):
            raise TypeError(f"URL #{index} must be a string")
        try:
            parts = urlsplit(url)
            valid = parts.scheme in ("http", "https") and parts.hostname and parts.port != 0
        except ValueError:
            valid = False
        if not valid or any(char.isspace() for char in url):
            raise ValueError(f"URL #{index} must be a valid HTTP/HTTPS URL")
    return urls
