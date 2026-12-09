import json

import pytest

from storage.output import write_output, write_page


def test_page_files_keep_different_urls_and_update_same_url(tmp_path, monkeypatch):
    monkeypatch.setattr("storage.output.OUTPUT_DIR", tmp_path)
    first = "https://example.com/a?x=1"
    second = "https://example.com/b"
    write_page(first, {"status": "done", "title": "Tiếng Việt"})
    write_page(second, {"status": "blocked"})
    write_page(first, {"status": "failed", "error": "Timed out"})

    files = list((tmp_path / "pages").glob("*.json"))
    pages = {data["url"]: data for path in files if (data := json.loads(path.read_text("utf-8")))}
    assert len(files) == 2
    assert pages[first] == {"url": first, "status": "failed", "error": "Timed out"}
    assert pages[second] == {"url": second, "status": "blocked"}


def test_json_output_preserves_unicode(tmp_path):
    path = tmp_path / "outputs/result.json"
    write_output(path, {"title": "Tiếng Việt"})
    assert json.loads(path.read_text("utf-8")) == {"title": "Tiếng Việt"}
    assert "Tiếng Việt" in path.read_text("utf-8")


def test_output_write_error_is_not_hidden(tmp_path):
    path = tmp_path / "not-a-directory"
    path.write_text("existing file", encoding="utf-8")
    with pytest.raises(OSError):
        write_output(path / "result.json", {})
