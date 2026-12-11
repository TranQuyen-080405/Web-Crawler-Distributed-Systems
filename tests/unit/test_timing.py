import json

import pytest

from main import main
from storage.output import write_output


@pytest.mark.parametrize("total,succeeded,expected_average", [(4, 3, 2.0), (0, 0, 0.0)])
def test_main_saves_and_prints_timings_including_output_write(
    tmp_path, monkeypatch, capsys, total, succeeded, expected_average
):
    output = tmp_path / "outputs/2_worker.json"
    (tmp_path / "config.json").write_text(
        json.dumps(
            {
                "workers": 2,
                "input": "input.json",
                "output": "outputs",
                "limit": None,
            }
        ),
        encoding="utf-8",
    )
    clock = [100.0]
    monkeypatch.setattr("main.ROOT", tmp_path)
    monkeypatch.setattr("main.perf_counter", lambda: clock[0])

    def fake_run(*args, **kwargs):
        clock[0] += 8.0
        return {
            "name": "thread-crawl-1x2",
            "pods": 1,
            "workers_per_pod": 2,
            "requested": total,
            "total": total,
            "succeeded": succeeded,
            "failed": total - succeeded,
            "blocked": 0,
            "other": 0,
            "total_time_seconds": 0.0,
            "average_time_per_link_seconds": 0.0,
            "pod_runs": [{"time_seconds": 0.0}],
            "items": [],
        }

    def timed_write(path, result):
        write_output(path, result)
        clock[0] += 2.0

    monkeypatch.setattr("main.run", fake_run)
    monkeypatch.setattr("main.write_output", timed_write)
    main()

    result = json.loads(output.read_text(encoding="utf-8"))
    assert list(result)[:5] == [
        "name",
        "pods",
        "workers_per_pod",
        "requested",
        "total",
    ]
    assert result["total_time_seconds"] == 8.0
    assert result["average_time_per_link_seconds"] == expected_average
    terminal = capsys.readouterr().out
    assert "Total time: 8.0000 s" in terminal
    assert f"Average time per link: {expected_average:.4f} s/url" in terminal
    assert f"Output: {output}" in terminal
