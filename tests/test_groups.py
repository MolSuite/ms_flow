from pathlib import Path

import numpy as np
import pyarrow as pa
import pytest

from ms_flow.core.data import catalog, groups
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


def test_copy_group_selects_keys_and_preserves_the_latest_values(db):
    source = GroupedTable(db, "source", GROUPS, span=4)
    target = GroupedTable(db, "target", GROUPS, span=4)
    source.write("state", {"id": [1, 2, 3, 7], "status": ["omit", "keep", "delete", "original"],
                           "score": [1.0, 2.0, 3.0, 7.0]})
    source.write("state", {"id": [7], "status": ["updated"]})
    source.delete([3])

    wanted = IdSet.from_ids([2, 3, 7])
    assert target.copy_group_from(source, "state", wanted)
    assert rows(target.read(["status", "score"])) == {2: ("keep", 2.0), 7: ("updated", 7.0)}
    source.write("state", {"id": [7], "status": ["only at source"]})
    assert rows(target.read(["status"])) == {2: ("keep",), 7: ("updated",)}
    assert not target.copy_group_from(source, "state", wanted)


def test_segment_compaction_keeps_other_files_and_existing_locations(db):
    from ms_flow.core.data.groups import read_places
    from ms_flow.core.data.keyed import tidy_groups
    from ms_flow.strata import release_retained_segments

    table = GroupedTable(db, "mols", GROUPS)
    table.write("flags", {"id": [1], "pains": [False]})
    table.write("flags", {"id": [2], "pains": [True]}, segment="job")
    old_place = table.places("pains", IdSet.from_ids([2]))
    planned_reads, _, _ = table.read_plan(["pains"])
    old_plan = list(planned_reads(IdSet.from_ids([2])))
    table.write("flags", {"id": [3], "pains": [False]})
    table.write("flags", {"id": [4], "pains": [True]}, segment="job")
    other_ids = IdSet.from_ids([1, 3])
    other_places = table.places("pains", other_ids)
    assert table.compact_segments("flags") == 0  # still open
    assert rows(table.read(["pains"])) == {1: (False,), 2: (True,), 3: (False,), 4: (True,)}

    table.seal_segment("flags", "job")
    assert tidy_groups([table]) == ["mols:flags"]
    assert table.places("pains", other_ids) == other_places
    new_places = table.places("pains", IdSet.from_ids([2, 4]))
    assert new_places[2][0] == new_places[4][0] != old_place[2][0]
    assert table.compact_segments("flags") == 0
    assert old_plan[0]()["pains"].to_pylist() == [True]
    assert read_places(old_place, "pains") == {2: True}
    catalog.sweep(db, Path(old_place[2][0]).parent)
    assert read_places(old_place, "pains") == {2: True}
    retired_path = Path(old_place[2][0])
    del old_plan, planned_reads, old_place
    assert release_retained_segments(db) == 1
    assert not retired_path.exists()
    assert table.read(["pains"]).num_rows == 4


def test_an_abandoned_open_segment_is_sealed_at_open_and_does_not_block_tidy(db):
    from ms_flow.core.data.keyed import tidy_groups
    from ms_flow.strata import seal_open_segments

    table = GroupedTable(db, "mols", GROUPS)
    table.write("flags", {"id": [1], "pains": [False]})
    table.write("flags", {"id": [2], "pains": [True]}, segment="job")  # its job never sealed it
    assert not table.has_segments("flags")  # an open segment leaves ordinary tidying alone
    assert seal_open_segments(db) == 1
    assert seal_open_segments(db) == 0
    assert table.has_segments("flags")
    tidy_groups([table])
    assert not table.has_segments("flags")
    assert rows(table.read(["pains"])) == {1: (False,), 2: (True,)}


def test_sealed_segment_cannot_shadow_a_later_update(db):
    table = GroupedTable(db, "mols", GROUPS)
    table.write("flags", {"id": [1], "pains": [True]}, segment="job")
    table.write("flags", {"id": [2], "pains": [True]}, segment="job")
    table.seal_segment("flags", "job")
    table.write("flags", {"id": [1], "pains": [False]})
    before = table.version()  # that write took what the segment held of its range out of its way
    assert table.compact_segments("flags") == 0
    assert table.version() == before
    assert rows(table.read(["pains"])) == {1: (False,), 2: (True,)}
    table.write("flags", {"id": [2], "pains": [False]}, segment="job")  # and a segment's later row wins too
    assert rows(table.read(["pains"])) == {1: (False,), 2: (False,)}
    with table.buffered():
        table.write("flags", {"id": [2], "pains": [None]})
    assert rows(table.read(["pains"])) == {1: (False,), 2: (None,)}


@pytest.mark.parametrize("seed", range(2))
def test_jobs_small_writes_reach_the_container_as_whole_shards_once(db, monkeypatch, seed):
    from ms_flow.core.data import segments

    monkeypatch.setattr(segments, "FOLD_SHARDS", 8)
    rng = np.random.default_rng(seed)
    table, cold = GroupedTable(db, "mols", GROUPS, span=16), GroupedTable(db, "mols", GROUPS, span=16)
    start, expected, moved, middle = table.version(), {}, 0, None
    chunks = np.arange(1, 641).reshape(-1, 2)
    chunks = [chunks[i] for i in np.argsort(np.arange(len(chunks)) + rng.normal(0, 12, len(chunks)))]
    for at, ids in enumerate(chunks):  # two jobs at once, their chunks out of order
        if at == 200:
            middle = table.version()
        value = [bool(v) for v in rng.integers(0, 2, len(ids))]
        table.write("flags", {"id": ids, "pains": value}, segment="ab"[at % 2])
        expected.update(zip(ids.tolist(), value))
        moved += table.fold_segments("flags")
        if at % 37 == 5:  # an id a job wrote, written again by something else, then by the other job
            again = int(ids[0])
            table.write("flags", {"id": [again], "pains": [None]})
            if at % 2:
                table.write("flags", {"id": [again], "pains": [True]}, segment="ab"[(at + 1) % 2])
            expected[again] = True if at % 2 else None
        if at % 25 == 0:
            assert rows(table.read(["pains"])) == {i: (v,) for i, v in expected.items()}
    assert 30 <= moved <= 70  # 40 ranges, 320 writes: each about once
    for job in "ab":
        table.seal_segment("flags", job)
    assert table.compact_segments("flags") >= 2 and not table._in_segments("flags")
    wanted = {i: (v,) for i, v in expected.items()}
    held = table._state("flags")
    groups._CACHE.clear()  # what a new process reads is what this one brought up to date
    assert rows(cold.read(["pains"])) == wanted
    again = cold._state("flags")
    assert held[0] == again[0] and held[2] == again[2]
    assert [(e.path, e.row["shard"]) for e in held[1]] == [(e.path, e.row["shard"]) for e in again[1]]
    # moving rows changes no value: what was written since a version is still known, never less
    assert table.written_since(start, ["pains"]).ids().tolist() == sorted(expected)
    since = table.written_since(middle, ["pains"])
    assert since.contains(np.concatenate(chunks[200:])).all() and len(since) < len(expected)


def test_a_range_that_comes_whole_or_stops_growing_leaves_the_segment(db, monkeypatch):
    from ms_flow.core.data import segments

    monkeypatch.setattr(segments, "FOLD_SHARDS", 4)
    table = GroupedTable(db, "mols", GROUPS, span=8)
    table.write("flags", {"id": range(8), "pains": [True] * 8}, segment="job")
    assert table._segment_files("flags") == []  # whole: nothing to wait for
    for i in (8, 9, 10):  # the rest of 8..15 never comes
        table.write("flags", {"id": [i], "pains": [False]}, segment="job")
    for i in range(16, 24):
        table.write("flags", {"id": [i], "pains": [False]}, segment="job")
        table.fold_segments("flags")
    assert table._in_segments("flags") == []
    assert sorted(e.k for e in table._state("flags")[1]) == [0, 1, 2]


def test_copying_a_group_with_an_open_segment_keeps_the_later_write(db):
    table, copy = GroupedTable(db, "mols", GROUPS), GroupedTable(db, "copy", GROUPS)
    table.write("flags", {"id": [1, 2], "pains": [True, True]}, segment="job")
    table.write("flags", {"id": [1], "pains": [False]})
    assert copy.copy_group_from(table, "flags", table.ids())
    assert rows(copy.read(["pains"])) == {1: (False,), 2: (True,)}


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


def test_a_read_holds_bounded_files_across_many_writes(db):
    """A busy project collects runs faster than it repacks them: reading (and repacking) must not
    hold a file per run, or the OS limit on open files (often 1024) fails every reader."""
    import os
    import resource

    t = GroupedTable(db, "mols", GROUPS, span=8)
    for i in range(120):  # every write touches the same shard
        t.write("state", {"id": [1], "status": [f"v{i}"]})
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    fds = "/proc/self/fd" if os.path.isdir("/proc/self/fd") else "/dev/fd"
    resource.setrlimit(resource.RLIMIT_NOFILE, (len(os.listdir(fds)) + 60, hard))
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
    from ms_flow.core.data import container

    monkeypatch.setattr("ms_flow.core.data.encoded.BATCH_BYTES", 64)  # a few rows per batch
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


def test_small_writes_are_joined_as_they_come(db):
    """Random writes, partial ones, deletes and rollbacks read the same as with no joining."""
    joining = GroupedTable(db, "joining", GROUPS, span=64, join_after=4)
    plain = GroupedTable(db, "plain", GROUPS, span=64)
    rng, gone = np.random.default_rng(3), set()
    for step in range(60):
        ids = [int(i) for i in rng.choice(200, 6, replace=False) if i not in gone]
        data = {"id": ids, "status": [f"{step}.{i}" for i in ids]}
        if step % 3 == 0:
            data = {"id": ids, "score": [float(step)] * len(ids)}
        elif step % 3 == 1:
            data["score"] = [None] * len(ids)
        before = joining.version()
        for table in (joining, plain):
            if step % 10 == 9:
                with pytest.raises(KeyError), db.publish():
                    for _ in range(6):
                        table.write("state", {"id": ids, "status": ["lost"] * len(ids)})
                    raise KeyError
            table.write("state", data)
            if step == 30:
                table.delete(ids[:2])
        # What a held copy patches: the ids written, not those a join moved.
        assert joining.written_since(before, ["status"], deletes=True) == IdSet.from_ids(
            ids if "status" in data else [])
        if step == 30:
            gone.update(ids[:2])
        if step % 7 == 0:
            some = IdSet.from_ids(ids)
            assert joining.read().equals(plain.read())
            assert joining.read(["score"], ids=some).equals(plain.read(["score"], ids=some))
    assert joining.crowding() <= 32 < plain.crowding()
    assert joining.deltas("state") > 30
    groups._CACHE.clear()  # read from the files again
    want = plain.read()
    assert joining.read().equals(want) and joining.presence("state") == plain.presence("state")
    fresh = GroupedTable(db, "fresh", GROUPS, span=64)
    assert fresh.copy_group_from(joining, "state", IdSet.from_ids(range(0, 200, 2)))
    assert rows(fresh.read()) == {i: v for i, v in rows(want).items() if i % 2 == 0}
    assert joining.repack() == ["state"] and joining.deltas("state") == 0
    assert joining.read().equals(want) and not joining.deleted()


def test_only_light_crowded_ranges_are_joined(db, monkeypatch):
    from ms_flow.core.data.keyed import tidy_groups

    table = GroupedTable(db, "t", GROUPS, span=100)
    for i in range(40):
        table.write("state", {"id": [i], "status": [f"v{i}"]})
    want = table.read()
    assert table.crowding() == 40 and table.join_crowded("state")[1] == 0  # not declared: never
    table.join_after = 4
    monkeypatch.setattr(groups, "JOIN_BYTES", 1000)
    table.write("state", {"id": [40], "status": ["v40"]})
    assert table.join_crowded("state") == ({0}, 0) and table.crowding() == 41  # too heavy
    monkeypatch.undo()
    assert tidy_groups([table]) == ["t:state"]  # crowded from before: joined when idle
    assert table.crowding() == 1 and table.deltas("state") == 0
    assert table.read(ids=IdSet.from_ids(range(40))).equals(want)


def test_a_failed_join_does_not_fail_the_write(db, monkeypatch):
    table = GroupedTable(db, "t", GROUPS, join_after=4)

    def broken(*_args, **_kwargs):
        raise OSError("no")

    monkeypatch.setattr(table, "read_plan", broken)
    for i in range(10):
        table.write("state", {"id": [i], "status": [f"v{i}"]})
    monkeypatch.undo()
    assert table.read(["status"])["status"].to_pylist() == [f"v{i}" for i in range(10)]


def test_small_reads_go_over_the_shards_once_and_see_later_writes(db):
    table = GroupedTable(db, "t", GROUPS, span=4)
    table.write("state", {"id": list(range(0, 400, 2)), "status": ["a"] * 200})
    table.write("flags", {"id": [1, 4, 900], "pains": [True] * 3})
    assert rows(table.read(ids=IdSet.from_ids([1, 2, 900]))) == {
        1: (None, None, True), 2: ("a", None, None), 900: (None, None, True)}
    entries = table._state("state")[1]
    kept = table._by_range("state", entries)[0]
    table.read(["status"], ids=IdSet.from_ids([8]))
    assert table._by_range("state", table._state("state")[1])[0] is kept
    table.write("state", {"id": [8, 5000], "status": ["b", "c"]})
    assert rows(table.read(["status"], ids=IdSet.from_ids([6, 8, 5000]))) == {6: ("a",), 8: ("b",), 5000: ("c",)}


def test_what_a_worker_encoded_is_appended_as_it_is(db, monkeypatch):
    import pickle

    from ms_flow.core.data import container
    from ms_flow.core.data.encoded import encode_table

    def encoded(ids, value):
        table = pa.table({"id": pa.array(ids, pa.int64()), "status": [f"{value}{i}" for i in ids],
                          "score": [float(i) for i in ids]})
        return pickle.loads(pickle.dumps(encode_table(table, group="state", span=64)))

    written, joined = GroupedTable(db, "w", GROUPS, span=64), GroupedTable(db, "e", GROUPS, span=64)
    parts = [encoded([130, 3, 1, 3], "a"), encoded([3, 200], "b")]
    assert parts[0].keys.tolist() == [1, 3, 130] and parts[0].table()["id"].to_pylist() == [1, 3, 130]
    for part in parts:
        written.write("state", part.table())
    monkeypatch.setattr(container, "encode", None)  # nothing is encoded, so nothing compressed, here
    assert joined.write_encoded(parts) == 5
    monkeypatch.undo()
    assert joined.read().equals(written.read())
    assert joined.read(["status"], ids=IdSet.from_ids([3]))["status"].to_pylist() == ["b3"]

    joined.write_encoded(encoded(list(range(64)), "c"), segment="job")  # a whole range: not kept apart
    joined.write_encoded(encoded([70, 3], "d"), segment="job")
    joined.write_encoded(encoded([3], "e"))  # hides the row a segment holds
    assert joined.read(["status"], ids=IdSet.from_ids([2, 3, 70]))["status"].to_pylist() == ["c2", "e3", "d70"]

    with pytest.raises(ValueError, match="not encoded as"):
        GroupedTable(db, "other", GROUPS, span=32).write_encoded(parts[0])
    joined.delete([130])
    with pytest.raises(ValueError, match="not reused"):
        joined.write_encoded(parts[0])
