import json
from hashlib import sha256
from pathlib import Path

OUTPUT_DIR = Path(__file__).resolve().parents[2] / "outputs"


def write_output(path: Path, result: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def write_page(url: str, data: dict[str, object]) -> None:
    # Each Kafka URL has its own file so workers do not overwrite other URLs.
    filename = sha256(url.encode()).hexdigest() + ".json"
    write_output(OUTPUT_DIR / "pages" / filename, {"url": url, **data})
