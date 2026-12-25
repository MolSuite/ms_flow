"""The examples of the storage page run, in order, as they are written."""
import re
from pathlib import Path

import pytest

pytest.importorskip("pyarrow")
PAGE = Path(__file__).parent.parent / "docs" / "strata.md"


def test_the_storage_page_runs(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    said = {}
    exec("\n".join(re.findall(r"```python\n(.*?)```", PAGE.read_text(), re.S)), said)
    assert said["files"] and said["size"]
    assert said["orphans"].__name__ == "orphans"
