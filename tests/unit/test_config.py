import json
import subprocess
import sys
from pathlib import Path

import pytest

from common.config import load_batch_config
from main import main


@pytest.mark.parametrize(
    "overrides",
    [
        {"workers": 0},
        {"workers": True},
        {"workers": "2"},
        {"limit": 0},
        {"limit": False},
        {"limit": 1.5},
        {"retries": -1},
        {"retries": True},
        {"retries": "2"},
        {"input": ""},
        {"output": None},
        {"input": "2_worker.json", "output": "."},
    ],
)
def test_invalid_config_is_rejected(tmp_path, overrides):
    config = {"workers": 2, "input": "input.json", "output": "outputs", "limit": None}
    config.update(overrides)
    path = tmp_path / "config.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    with pytest.raises(ValueError):
        load_batch_config(path)


@pytest.mark.parametrize("workers", [2, 4, 15])
def test_null_limit_and_absolute_paths(tmp_path, workers):
    source = tmp_path / "input.json"
    path = tmp_path / "config.json"
    path.write_text(
        json.dumps(
            {
                "workers": workers,
                "input": str(source),
                "output": str(tmp_path / "outputs"),
                "limit": None,
            }
        ),
        encoding="utf-8",
    )
    config = load_batch_config(path)
    assert config["workers"] == workers
    assert config["limit"] is None
    assert config["retries"] == 2
    assert config["input"] == source.resolve()
    assert config["output"] == (tmp_path / "outputs" / f"{workers}_worker.json").resolve()


@pytest.mark.parametrize("content", ["{invalid", "[]"])
def test_main_reports_invalid_config_before_crawling(tmp_path, monkeypatch, content):
    (tmp_path / "config.json").write_text(content, encoding="utf-8")
    monkeypatch.setattr("main.ROOT", tmp_path)
    with pytest.raises(SystemExit, match="Error:"):
        main()
    assert not (tmp_path / "outputs").exists()


@pytest.mark.parametrize("workers", [1, 25, 200])
def test_worker_override_controls_output_without_changing_config(tmp_path, monkeypatch, workers):
    (tmp_path / "input.json").write_text("[]", encoding="utf-8")
    config_path = tmp_path / "config.json"
    config_path.write_text(
        json.dumps(
            {
                "workers": 2,
                "input": "input.json",
                "output": "outputs",
                "retries": 0,
            }
        ),
        encoding="utf-8",
    )
    original = config_path.read_bytes()
    monkeypatch.setattr("main.ROOT", tmp_path)
    monkeypatch.chdir(tmp_path.parent)
    main(workers=workers)
    output = tmp_path / "outputs" / f"{workers}_worker.json"
    assert json.loads(output.read_text(encoding="utf-8"))["total"] == 0
    assert config_path.read_bytes() == original


@pytest.mark.parametrize("workers", [0, -1, True, "25"])
def test_invalid_worker_override_is_rejected(tmp_path, workers):
    config_path = tmp_path / "config.json"
    config_path.write_text('{"workers": 2}', encoding="utf-8")
    with pytest.raises(ValueError, match="workers must be a positive integer"):
        load_batch_config(config_path, workers=workers)


def test_cli_rejects_non_numeric_workers_before_crawling():
    entrypoint = Path(__file__).resolve().parents[2] / "worker/logic/src/main.py"
    completed = subprocess.run(
        [sys.executable, "-B", str(entrypoint), "--workers", "invalid"],
        check=False,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert completed.returncode == 2
    assert "--workers" in completed.stderr
