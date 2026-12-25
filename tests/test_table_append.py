"""Table writes: small upserts append to the open container; a rolled-back or
killed publication leaves nothing readable and its tail is cut; idle compaction bounds the shards."""
import subprocess
import sys

import pyarrow as pa

from ms_flow.core.database import ProjectStore
from ms_flow.strata import Table

GROUPS = {"main": [pa.field("v", pa.string())]}


def _rows(table):
    from ms_flow.strata_layout import resolve_path

    return [(cid, n_rows, Table.file(resolve_path(table.db, path)).index.num_rows)
            for cid, path, n_rows in table.store._containers("main")[1]]


def test_small_upserts_share_one_container_and_rollback_cuts_the_tail(tmp_path):
    db = ProjectStore.open_at(tmp_path / "p" / "project.db", storage_mode="strata")
    try:
        table = Table.declare(db, "things", GROUPS)
        for i in range(300):
            table.upsert(pa.Table.from_pylist([{"id": i % 50, "v": str(i)}]))
        assert len(_rows(table)) == 1
        try:
            with db.publish():
                table.upsert(pa.Table.from_pylist([{"id": 999, "v": "ghost"}]))
                table.upsert(pa.Table.from_pylist([{"id": 998, "v": "ghost"}]))
                raise RuntimeError("boom")
        except RuntimeError:
            pass
        [(_cid, n_rows, index_rows)] = _rows(table)
        assert n_rows == index_rows == 300
        latest = {r["id"]: r["v"] for r in table.read().to_pylist()}
        assert latest == {i % 50: str(i) for i in range(300)}
    finally:
        db.disconnect()


_KILLED = """
import os, sys
import pyarrow as pa
from ms_flow.core.database import ProjectStore
from ms_flow.strata import Table
db = ProjectStore.open_at(sys.argv[1], storage_mode="strata")
table = Table.declare(db, "things", {"main": [pa.field("v", pa.string())]})
with db.publish():
    table.upsert(pa.Table.from_pylist([{"id": 999, "v": "ghost"}]))
    os._exit(3)  # data and index on disk, catalog never committed
"""


def test_a_killed_publication_is_never_read_and_the_next_write_cuts_it(tmp_path):
    path = tmp_path / "p" / "project.db"
    db = ProjectStore.open_at(path, storage_mode="strata")
    table = Table.declare(db, "things", GROUPS)
    table.upsert(pa.Table.from_pylist([{"id": 1, "v": "a"}]))
    db.disconnect()
    ProjectStore.clear_cached_stores()
    done = subprocess.run([sys.executable, "-c", _KILLED, str(path)], capture_output=True, text=True)
    assert done.returncode == 3, done.stderr
    db = ProjectStore.open_at(path, storage_mode="strata")
    try:
        table = Table.declare(db, "things", GROUPS)
        [(_cid, n_rows, index_rows)] = _rows(table)
        assert (n_rows, index_rows) == (1, 2)
        assert table.read().to_pylist() == [{"id": 1, "v": "a"}]
        table.upsert(pa.Table.from_pylist([{"id": 2, "v": "b"}]))
        [(_cid, n_rows, index_rows)] = _rows(table)
        assert n_rows == index_rows == 2
        assert table.read().to_pylist() == [{"id": 1, "v": "a"}, {"id": 2, "v": "b"}]
    finally:
        db.disconnect()


def test_idle_compaction_bounds_shards_and_keeps_reads(tmp_path):
    db = ProjectStore.open_at(tmp_path / "p" / "project.db", storage_mode="strata")
    try:
        table = Table.declare(db, "things", GROUPS)
        for i in range(120):
            table.upsert(pa.Table.from_pylist([{"id": i % 10, "v": str(i)}]))
        table.delete([3])
        before = table.read().to_pylist()
        assert table.tidy() == ["main"]
        assert table.tidy() == []
        assert sum(n for _c, n, _i in _rows(table)) <= 1
        assert table.read().to_pylist() == before
    finally:
        db.disconnect()
