"""`general.zstd_level`: how hard what a project writes is compressed."""
import numpy as np
import pyarrow as pa
import pytest

from ms_flow.core.data import container
from ms_flow.core.data.shard import ZSTD_ENV, zstd_level


def _size():
    words = np.random.default_rng(1).integers(0, 50, (4000, 12))
    table = pa.table({"text": [" ".join(f"word{w}" for w in row) for row in words]})
    attrs = {"base_id": 0, "slot_count": 4000, "n_records": 4000}
    return len(container.encode(table.schema, table.to_batches(), attrs)[1])


def test_the_level_of_the_settings_is_the_one_written_with(tmp_path, monkeypatch):
    from ms_flow.main import Workspace

    monkeypatch.setenv(ZSTD_ENV, "")  # so that it is put back after the test
    monkeypatch.delenv(ZSTD_ENV)
    assert zstd_level() == 1
    fast = _size()
    home = tmp_path / "home"
    home.mkdir()
    (home / "config.toml").write_text("[general]\nzstd_level = 15\n")
    monkeypatch.setenv("MOLSUITE_HOME", str(home))
    ms = Workspace(app_id="level")
    try:
        assert ms.settings_manager.settings.general.zstd_level == 15
        assert zstd_level() == 15 and _size() < fast
    finally:
        ms.shutdown()


def test_the_variable_wins_over_the_settings(tmp_path, monkeypatch):
    from ms_flow.main import Workspace

    monkeypatch.setenv(ZSTD_ENV, "5")
    monkeypatch.setenv("MOLSUITE_HOME", str(tmp_path / "home"))
    ms = Workspace(app_id="level")
    try:
        assert zstd_level() == 5
    finally:
        ms.shutdown()


@pytest.mark.parametrize("level", (0, 23))
def test_a_level_zstd_does_not_have_is_refused(level):
    from ms_flow.core.settings.models import GeneralConfig

    with pytest.raises(ValueError):
        GeneralConfig(zstd_level=level)
