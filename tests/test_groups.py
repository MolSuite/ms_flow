from pathlib import Path

import pyarrow as pa
import pyarrow.compute  # noqa: F401  (pa.compute in the old-layout test)
import pytest

from ms_flow.core.data.groups import GroupedTable, compare
from ms_flow.core.data.idset import IdSet
from ms_flow.core.database import ProjectStore


@pytest.fixture
def db(tmp_path):
    db = ProjectStore()
    db.connect(tmp_path)
    try:
        yield db
    finally:
        db.disconnect()


GROUPS = {"state": [pa.field("status", pa.string()), pa.field("score", pa.float64())],
          "flags": [pa.field("pains", pa.bool_())]}


def rows(table):
    return {r["id"]: tuple(v for k, v in r.items() if k != "id") for r in table.to_pylist()}


def test_groups_merge_latest_wins_and_repack(db):
    t = GroupedTable(db, "mols", GROUPS, span=8)  # small span: rows cross several shards
    t.write("state", {"id": list(range(20)), "status": ["new"] * 20, "score": [float(i) for i in range(20)]})
    t.write("state", {"id": [3, 9, 17, 3], "status": ["x", "done", "done", "fixed"]})  # partial: score kept
    t.write("flags", {"id": [2, 9, 25], "pains": [True, False, True]})

    got = rows(t.read())
    assert got[3] == ("fixed", 3.0, None) and got[9] == ("done", 9.0, False) and got[0] == ("new", 0.0, None)
    assert got[25] == (None, None, True) and len(got) == 21  # an id only one group holds: nulls in the other
    assert [*rows(t.read(["pains"]))] == [2, 9, 25]  # only the groups of the columns asked
    assert rows(t.read(["score"], ids=IdSet.from_ids([1, 9, 99]))) == {1: (1.0,), 9: (9.0,)}
    assert t.presence("flags") == IdSet.from_ids([2, 9, 25])
    assert [len(b) for b in t.batches(["status"])] == [8, 8, 4]

    assert t.delete([9, 10]) == 2
    assert 9 not in rows(t.read()) and 9 not in t.ids().ids()
    with pytest.raises(ValueError):
        t.write("flags", {"id": [10], "pains": [True]})
    before = rows(t.read())
    assert sorted(t.repack()) == ["flags", "state"]
    assert [t.deltas(g) for g in GROUPS] == [0, 0] and not t.deleted()
    assert rows(t.read()) == before and t.presence("state") == IdSet.from_ids([i for i in range(20) if i not in (9, 10)])
    assert t.repack() == []  # nothing left to fold
    t.write("flags", {"id": [10], "pains": [True]})  # purged: the id may come back
    assert rows(t.read(["pains"]))[10] == (True,)


def test_protocol_compare(db):
    t = GroupedTable(db, "mols", GROUPS)
    assert t.protocol("state") is None
    assert t.set_protocol("state", {"engine": "vina", "seed": 1}) == {"engine": (None, "vina"), "seed": (None, 1)}
    assert t.set_protocol("state", {"engine": "vina", "seed": 1}) == {}
    assert t.set_protocol("state", {"engine": "gnina"}) == {"engine": ("vina", "gnina"), "seed": (1, None)}
    assert t.protocol("state") == {"engine": "gnina"} and t.protocol("flags") is None
    assert compare(None, {}) == {}


def test_folder_and_version(db, tmp_path):
    t = GroupedTable(db, "mols", GROUPS, folder="molecules/state")
    v0 = t.version()
    t.write("flags", {"id": [1], "pains": [True]})
    v1 = t.version()
    assert (tmp_path / "molecules/state/flags").is_dir() and v1 != v0
    t.delete([1])
    assert t.version() != v1


def test_writes_append_to_a_few_big_files(db, tmp_path):
    """Strata writes add to the open container: a thousand writes are not a thousand files."""
    t = GroupedTable(db, "mols", GROUPS, folder="molecules/state")
    for i in range(300):
        t.write("state", {"id": [i % 50], "status": [f"v{i}"]})
    files = [p for p in (tmp_path / "molecules/state").rglob("*") if p.is_file()]
    assert len(files) <= 4, files
    assert t.read(["status"])["status"].to_pylist()[49] == "v299" and t.deltas("state") == 250
    assert t.repack(["state"]) == ["state"] and t.deltas("state") == 0


def test_written_since_names_the_ids_of_appended_writes(db):
    t = GroupedTable(db, "mols", GROUPS, span=8)
    t.write("state", {"id": [1, 2], "status": ["a", "b"]})
    before = t.version()
    t.write("flags", {"id": [5], "pains": [True]})
    t.write("state", {"id": [20], "score": [1.0]})
    assert t.written_since(before, ["pains"]) == IdSet.from_ids([5])
    assert t.written_since(before, ["status", "score"]) == IdSet.from_ids([20])
    t.delete([1])
    assert t.written_since(before, ["pains"]) is None  # not only appends since


def test_a_table_written_a_file_per_write_is_read_and_folded(db, tmp_path):
    """The old layout (a file per write, artifacts) is read as older than any shard, and repack
    folds it into the containers."""
    from ms_flow.artifacts import ArtifactRegistry

    t = GroupedTable(db, "mols", GROUPS, span=8)
    for i, (ids, status) in enumerate([([1, 2, 9], ["a", "b", "c"]), ([2], ["b2"])]):
        rel = Path("tables/mols/state") / f"old{i}.arrow"
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        table = pa.table({"id": pa.array(ids, pa.int64()), "status": pa.array(status)})
        shards = sorted({k // 8 for k in ids})
        with pa.ipc.new_file(str(tmp_path / rel), table.schema) as writer:
            for k in shards:
                writer.write_table(table.filter(pa.compute.equal(pa.compute.divide(table["id"], 8), k)))
        IdSet.from_ids(ids).write(tmp_path / rel.with_suffix(".ids.arrow"))
        ArtifactRegistry(db).register(entity_kind="grouped_table", artifact_kind="mols:state", path=str(rel),
                                      format="arrow", status="active",
                                      metadata={"columns": ["status"], "shards": shards, "n": len(ids)})
    t.write("state", {"id": [9], "status": ["new"]})
    assert rows(t.read(["status"])) == {1: ("a",), 2: ("b2",), 9: ("new",)}
    assert t.repack(["state"]) == ["state"] and t.runs("state") == [] and t.deltas("state") == 0
    assert rows(t.read(["status"])) == {1: ("a",), 2: ("b2",), 9: ("new",)}


def test_a_read_holds_one_run_file_open_however_many_runs(db):
    """A busy project collects runs faster than it repacks them: reading (and repacking) must not
    hold a file per run, or the OS limit on open files (often 1024) fails every reader."""
    import os
    import resource

    t = GroupedTable(db, "mols", GROUPS, span=8)
    for i in range(120):  # every run touches the same shard
        t.write("state", {"id": [1], "status": [f"v{i}"]})
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (len(os.listdir("/proc/self/fd")) + 60, hard))
    try:
        assert t.read(["status"]).to_pylist() == [{"id": 1, "status": "v119"}]
        assert t.repack(["state"]) == ["state"]
    finally:
        resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))
    assert t.deltas("state") == 0 and t.read(["status"])["status"].to_pylist() == ["v119"]


def test_places_find_the_latest_bytes_and_reads_skip_entries_out_of_range(db, monkeypatch):
    from ms_flow.core.data import container
    from ms_flow.core.data.groups import read_places

    t = GroupedTable(db, "preps", {"ok": [pa.field("ok", pa.bool_())],
                                   "blob": [pa.field("blob", pa.large_binary())]}, span=8)
    t.write("blob", {"id": [1, 2, 3, 12], "blob": [b"a1", b"a2", b"a3", b"a12"]})
    t.write("blob", {"id": [2, 3], "blob": [b"b2", None]})  # newer bytes for 2, 3 cleared
    t.write("blob", {"id": [5, 6], "blob": [b"c5", b"c6"]})
    t.delete([12])
    places = t.places("blob", IdSet.from_ids([1, 2, 3, 6, 7, 12]))
    assert sorted(places) == [1, 2, 3, 6]  # 7: never written, 12: deleted
    assert read_places(places, "blob") == {1: b"a1", 2: b"b2", 3: None, 6: b"c6"}

    reads = []
    real = container.read_table
    monkeypatch.setattr(container, "read_table", lambda *a, **k: reads.append(a[2]) or real(*a, **k))
    assert rows(t.read(["blob"], ids=IdSet.from_ids([5]))) == {5: (b"c5",)}
    assert len(reads) == 1  # only the entry whose key range holds 5


def test_point_reads_decode_only_their_batches(db, monkeypatch):
    """A write is cut into small batches; a read of a few ids decodes only the batches holding them."""
    from ms_flow.core.data import container, groups

    monkeypatch.setattr(groups, "BATCH_BYTES", 64)  # a few rows per batch
    t = GroupedTable(db, "mols", GROUPS)
    t.write("state", {"id": list(range(1000)), "status": [f"s{i}" for i in range(1000)],
                      "score": [float(i) for i in range(1000)]})
    entry = t._state("state")[1][0]
    assert len(entry.marks) > 50
    seen = []
    real = container.read_batches
    monkeypatch.setattr(container, "read_batches", lambda *a, **k: seen.append(len(a[3])) or real(*a, **k))
    got = t.read(["status"], ids=IdSet.from_ids([5, 6, 700]))
    assert got["status"].to_pylist() == ["s5", "s6", "s700"] and sum(seen) <= 3


def test_buffered_writes_commit_together(db):
    """Many small writes in `buffered`: one shard per range, the last write of an id wins."""
    t = GroupedTable(db, "mols", GROUPS)
    with t.buffered():
        for i in range(100):
            t.write("state", {"id": [i, i + 1], "status": [f"a{i}", f"b{i}"], "score": [1.0, 2.0]})
        t.write("state", {"id": [3], "status": ["partial"]})  # names fewer columns: its own shard
        assert not t._state("state")[1]  # nothing committed yet
    assert len(t._state("state")[1]) == 2
    got = rows(t.read(["status", "score"]))
    with t.buffered():  # a delete inside refreshes the tombstones it checks against
        t.write("state", {"id": [200], "status": ["z"], "score": [0.0]})
        t.delete([200])
        with pytest.raises(ValueError):
            t.write("state", {"id": [200], "status": ["again"], "score": [0.0]})
    assert got[0] == ("a0", 1.0) and got[50] == ("a50", 1.0) and got[100] == ("b99", 2.0) and got[3] == ("partial", 1.0) and len(got) == 101


def test_repack_keeps_the_write_structure(db):
    """A repack drops dead rows only: live shards are copied as bytes, the others lose their dead rows."""
    t = GroupedTable(db, "mols", GROUPS)
    for a in range(0, 1000, 100):
        t.write("state", {"id": list(range(a, a + 100)), "status": ["x"] * 100, "score": [0.0] * 100})
    t.write("state", {"id": [150], "status": ["y"], "score": [1.0]})
    t.delete([420, 421])
    before = [(e.row["crc"], e.row["n_records"]) for e in t._state("state")[1]]
    assert t.deltas("state") == 2
    assert t.repack() == ["state"] and t.deltas("state") == 0 and not t.deleted()
    after = [(e.row["crc"], e.row["n_records"]) for e in t._state("state")[1]]
    assert len(after) == 11 and after[0] == before[0] and after[2] == before[2]  # untouched: same bytes
    assert after[1][1] == 99 and after[4][1] == 98
    got = rows(t.read(["status"]))
    assert len(got) == 998 and got[150] == ("y",) and 420 not in got
    assert t.repack() == []
