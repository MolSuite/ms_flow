import pyarrow as pa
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
    assert [len(t.runs(g)) for g in GROUPS] == [1, 1] and not t.deleted()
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
    assert t.version() == ()
    t.write("flags", {"id": [1], "pains": [True]})
    assert (tmp_path / "molecules/state/flags").is_dir() and len(t.version()) == 1
    t.delete([1])
    assert len(t.version()) == 2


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
    assert len(t.runs("state")) == 1 and t.read(["status"])["status"].to_pylist() == ["v119"]
