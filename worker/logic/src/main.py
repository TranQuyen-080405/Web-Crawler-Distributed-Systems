import argparse
from pathlib import Path
from time import perf_counter

from common.config import load_batch_config
from scheduler.scheduler import run
from storage.output import write_output

ROOT = Path(__file__).resolve().parent.parent


def main(workers: int | None = None) -> None:
    started = perf_counter()
    try:
        config = load_batch_config(ROOT / "config.json", workers=workers)
        result = run(config["input"], config["workers"], config["limit"], retries=config["retries"])
        elapsed = perf_counter() - started
        result["total_time_seconds"] = round(elapsed, 4)
        result["average_time_per_link_seconds"] = (
            round(elapsed / result["total"], 4) if result["total"] else 0.0
        )
        for row in result["pod_runs"]:
            row["time_seconds"] = result["total_time_seconds"]
        write_output(config["output"], result)
    except (OSError, TypeError, ValueError) as exc:
        raise SystemExit(f"Error: {exc}") from exc
    print(f"Total: {result['total']}, succeeded: {result['succeeded']}, failed: {result['failed']}")
    print(f"Total time: {result['total_time_seconds']:.4f} s")
    print(f"Average time per link: {result['average_time_per_link_seconds']:.4f} s/url")
    print(f"Output: {config['output']}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Crawl URLs using config.json")
    parser.add_argument("--workers", type=int, help="Override the worker count in config.json")
    main(workers=parser.parse_args().workers)
