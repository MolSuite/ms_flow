"""DeltaCollection writes (P2): small upserts append to the open container; a rolled-back or
killed publication leaves nothing readable and its tail is cut; idle compaction bounds the shards."""
import subprocess
import sys

import pyarrow as pa

from ms_flow.core.data import catalog, container, overlays
from ms_flow.core.database import ProjectStore
from ms_flow.strata import DeltaCollection

SCHEMA = pa.schema([("id", pa.int64()), ("v", pa.string())])


def _rows(db, name="things"):
    """``(id, path, n_rows)`` of the active version's containers and the index rows of each."""
    dc = DeltaCollection(db, name, schema=SCHEMA, key=("id",))
    out = []
    for cid, path, n_rows, _ret, _at in dc._containers(catalog.active_version_id(db, name)):
        from ms_flow.strata_layout import resolve_path

        out.append((cid, n_rows, container.read_index_table(resolve_path(db, path))[1].num_rows))
    return out


def test_small_upserts_share_one_container_and_rollback_cuts_the_tail(tmp_path):
    db = ProjectStore.open_at(tmp_path / "p" / "project.db", storage_mode="strata")
    try:
        dc = DeltaCollection(db, "things", schema=SCHEMA, key=("id",))
        for i in range(300):
            dc.upsert([{"id": i % 50, "v": str(i)}])
        assert len(_rows(db)) == 1
        try:
            with db.publish():
                dc.upsert([{"id": 999, "v": "ghost"}])
                dc.upsert([{"id": 998, "v": "ghost"}])
                raise RuntimeError("boom")
        except RuntimeError:
            pass
        [(_cid, n_rows, index_rows)] = _rows(db)
        assert n_rows == index_rows == 300
        overlays._LIVE.clear()
        latest = {r["id"]: r["v"] for r in dc.read_latest().to_pylist()}
        assert latest == {i % 50: str(i) for i in range(300)}
    finally:
        db.disconnect()


_KILLED = """
import os, sys
import pyarrow as pa
from ms_flow.core.database import ProjectStore
from ms_flow.strata import DeltaCollection
db = ProjectStore.open_at(sys.argv[1], storage_mode="strata")
dc = DeltaCollection(db, "things", schema=pa.schema([("id", pa.int64()), ("v", pa.string())]), key=("id",))
with db.publish():
    dc.upsert([{"id": 999, "v": "ghost"}])
    os._exit(3)  # data and index on disk, catalog never committed
"""


def test_a_killed_publication_is_never_read_and_the_next_write_cuts_it(tmp_path):
    path = tmp_path / "p" / "project.db"
    db = ProjectStore.open_at(path, storage_mode="strata")
    dc = DeltaCollection(db, "things", schema=SCHEMA, key=("id",))
    dc.upsert([{"id": 1, "v": "a"}])
    db.disconnect()
    ProjectStore.clear_cached_stores()
    done = subprocess.run([sys.executable, "-c", _KILLED, str(path)], capture_output=True, text=True)
    assert done.returncode == 3, done.stderr
    db = ProjectStore.open_at(path, storage_mode="strata")
    try:
        dc = DeltaCollection(db, "things", schema=SCHEMA, key=("id",))
        [(_cid, n_rows, index_rows)] = _rows(db)
        assert (n_rows, index_rows) == (1, 2)
        assert dc.read_latest().to_pylist() == [{"id": 1, "v": "a"}]
        dc.upsert([{"id": 2, "v": "b"}])
        [(_cid, n_rows, index_rows)] = _rows(db)
        assert n_rows == index_rows == 2
        overlays._LIVE.clear()
        assert dc.read_latest().to_pylist() == [{"id": 1, "v": "a"}, {"id": 2, "v": "b"}]
    finally:
        db.disconnect()


def test_idle_compaction_bounds_shards_and_keeps_reads(tmp_path):
    db = ProjectStore.open_at(tmp_path / "p" / "project.db", storage_mode="strata")
    try:
        dc = DeltaCollection(db, "things", schema=SCHEMA, key=("id",))
        for i in range(120):
            dc.upsert([{"id": i % 10, "v": str(i)}])
        dc.delete([(3,)])
        before = dc.read_latest().to_pylist()
        assert overlays.compact_deltas(db) == ["things"]
        assert overlays.compact_deltas(db) == []  # nothing left worth merging
        assert sum(n for _c, n, _i in _rows(db)) <= 1
        overlays._LIVE.clear()
        assert dc.read_latest().to_pylist() == before
    finally:
        db.disconnect()


def test_a_series_a_layout_registered_first_becomes_a_delta(tmp_path):
    from ms_flow.strata_layout import configure

    db = ProjectStore.open_at(tmp_path / "p" / "project.db", storage_mode="strata")
    try:
        configure(db, {"things": "things"})
        dc = DeltaCollection(db, "things", schema=SCHEMA, key=("id",))
        for i in range(20):
            dc.upsert([{"id": 1, "v": str(i)}])
        assert overlays.compact_deltas(db) == ["things"]
        assert dc.read_latest().to_pylist() == [{"id": 1, "v": "19"}]
        # every version writes under the layout's v1: no empty catalog-version folders
        assert sorted(p.name for p in (tmp_path / "p" / "data" / "things").iterdir()) == ["v1"]
    finally:
        db.disconnect()


def test_row_seqs_do_not_spread_containers_over_bucket_folders(tmp_path):
    from ms_flow.strata_layout import configure

    db = ProjectStore.open_at(tmp_path / "p" / "project.db", storage_mode="strata")
    try:
        configure(db, {"things": "things"})
        dc = DeltaCollection(db, "things", schema=SCHEMA, key=("id",))
        dc.upsert([{"id": i, "v": "a"} for i in range(1000)])
        dc.upsert([{"id": 1, "v": "b"}])
        dc.compact()  # a second container
        folders = {p.parent.name for p in (tmp_path / "p" / "data" / "things" / "v1").rglob("*.arrows")}
        assert folders == {"0000"}
        overlays._LIVE.clear()
        assert dc.read_latest().num_rows == 1000 and dc.read_latest(filters={"id": 1}).to_pylist()[0]["v"] == "b"
    finally:
        db.disconnect()
