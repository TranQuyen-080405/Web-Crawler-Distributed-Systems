"""Check that each role imports and exposes its CLI without the repository root."""
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize(
    ("role", "entrypoint", "args"),
    [
        ("master", "logic/seed.py", ["--help"]),
        ("worker", "logic/src/main.py", ["--help"]),
    ],
)
def test_role_cli_is_independent_after_copy(tmp_path, role, entrypoint, args):
    package = tmp_path / "copied role"
    shutil.copytree(
        ROOT / role, package,
        ignore=shutil.ignore_patterns(".venv", "__pycache__", "outputs", "*.pyc"),
    )
    env = {**os.environ, "PYTHONPATH": str(package / "logic/src")}
    completed = subprocess.run(
        [sys.executable, "-B", str(package / entrypoint), *args],
        check=False,
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert completed.returncode == 0, completed.stderr
    assert "usage:" in completed.stdout


def test_master_rejects_invalid_urls_before_contacting_kafka(tmp_path):
    data = tmp_path / "urls.json"
    data.write_text('["https://example.com", 123]', encoding="utf-8")
    completed = subprocess.run(
        [sys.executable, "-B", str(ROOT / "master/logic/seed.py"), "--input", str(data)],
        check=False,
        env={**os.environ, "PYTHONPATH": str(ROOT / "master/logic/src")},
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert completed.returncode == 2
    assert "Every URL must be a string" in completed.stderr
