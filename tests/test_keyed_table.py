from pathlib import Path

import numpy as np
import pyarrow as pa
import pytest

from ms_flow.core.database import ProjectStore
from ms_flow.strata import Table
from ms_flow.table import col


@pytest.fixture
def db(tmp_path):
    db = ProjectStore()
    db.connect(tmp_path)
    return db


GROUPS = {"main": pa.schema([("mol", pa.int64()), ("site", pa.string()), ("score", pa.float64()),
                             ("pains", pa.bool_())]),
          "extra": pa.schema([("note", pa.string())])}


def table(db):
    return Table.declare(db, "sites", GROUPS, key=("mol", "site"),
                         indexes={"pains": "value", "score": "sorted"})


def rows(mols, sites, scores, pains):
    return pa.table({"mol": pa.array(mols, pa.int64()), "site": sites,
                     "score": pa.array(scores, pa.float64()), "pains": pains})


def test_staged_batches_can_be_read_with_a_transferred_index(tmp_path):
    path = tmp_path / "data.arrows"
    schema = pa.schema([("id", pa.int64()), ("bits", pa.binary(2))], metadata={"format": "test"})
    batches = [pa.record_batch([[1, 5], [b"aa", b"bb"]], schema=schema),
               pa.record_batch([[8], [b"cc"]], schema=schema)]
    assert Table.write_batches(path, schema, iter(batches)) == 3
    index = Table.file(path).sidecar.rename(tmp_path / "transferred.index")
    source = Table.file(path, sidecar=index)
    assert source.schema.equals(schema, check_metadata=True)
    assert pa.Table.from_batches(source.batches()).equals(pa.Table.from_batches(batches))


def test_failed_staging_does_not_publish_a_partial_file(tmp_path):
    path = tmp_path / "data.arrows"
    batch = pa.record_batch({"id": [1]})

    def broken():
        yield batch
        raise ValueError("input interrupted")

    with pytest.raises(ValueError, match="input interrupted"):
        Table.write_batches(path, batch.schema, broken())
    assert list(tmp_path.iterdir()) == []


def test_key_resolves_ids_and_partial_writes_keep_values(db):
    t = table(db)
    a = t.upsert(rows([1, 1, 2], ["A", "B", "A"], [-7, -8, -9], [False, True, False]))
    assert len(set(a)) == 3
    b = t.upsert(rows([1, 3], ["B", "A"], [-6, -5], [True, False]))  # one known, one new
    assert b[0] == a[1] and b[1] not in a
    t.upsert(pa.table({"mol": [2], "site": ["A"], "note": ["hi"]}))  # other group, key only
    got = pa.Table.from_batches([*t.scan(["mol", "site", "score", "note"])]).to_pylist()
    assert [(r["mol"], r["site"], r["score"], r["note"]) for r in got] == [
        (1, "A", -7, None), (1, "B", -6, None), (2, "A", -9, "hi"), (3, "A", -5, None)]
    # a key given twice in one call is one row, the last value
    c = t.upsert(rows([4, 4], ["A", "A"], [-1, -2], [False, False]))
    assert c[0] == c[1] and t.count(col("mol") == 4) == 1
    assert t.top([("score", "descending")], 1, ["score"])["score"].to_pylist() == [-2]


def test_indexes_follow_writes_deletes_and_a_cold_open(db):
    t = table(db)
    rng = np.random.default_rng(1)
    n = 3000
    t.upsert(rows(np.arange(n), ["A"] * n, rng.normal(-7, 2, n), rng.random(n) < .1))

    def expect(pred):  # by reading every live row
        return sum(1 for r in pa.Table.from_batches([*t.scan()]).to_pylist() if pred(r))

    assert t.count(col("pains")) == expect(lambda r: r["pains"])
    # a write after the index exists: patched, not rebuilt wrong
    t.upsert(rows(np.arange(0, n, 7), ["A"] * len(range(0, n, 7)), [-20.0] * len(range(0, n, 7)),
                  [True] * len(range(0, n, 7))))
    assert t.count(col("pains")) == expect(lambda r: r["pains"])
    assert t.count(col("score") < -19) == expect(lambda r: r["score"] < -19)
    gone = t.ids(col("pains") & (col("score") < -19))
    before = t.count(col("pains"))
    assert t.delete(gone) == len(gone)
    assert t.count(col("pains")) == expect(lambda r: r["pains"]) == before - len(gone)
    # another instance (a cold open): the sidecar, then patched by a later write
    t.upsert(rows([n + 1], ["A"], [-30.0], [True]))
    cold = table(db)
    live = pa.Table.from_batches([*t.scan()])
    assert cold.count(col("pains")) == sum(live["pains"].to_pylist())
    by_scan = sorted(live.to_pylist(), key=lambda r: (r["score"], r["id"]))[:5]
    assert cold.top([("score", "ascending")], 5, ["score"])["id"].to_pylist() == [r["id"] for r in by_scan]


def test_top_by_index_matches_the_scan_with_nulls(db):
    t = table(db)
    t.upsert(rows([1, 2, 3, 4], ["A"] * 4, [-5.0, None, -9.0, -5.0], [False, True, False, True]))
    for direction in ("ascending", "descending"):
        for n in (1, 2, 4):
            fast = t.top([("score", direction)], n, ["score"])
            slow = t.top([(col("score"), direction)], n, ["score"])  # an Expr: never the index
            assert fast.to_pylist() == slow.to_pylist(), (direction, n)
    assert t.top([("score", "descending")], 2, where=col("pains"))["id"].to_pylist() == \
        t.top([(col("score"), "descending")], 2, where=col("pains"))["id"].to_pylist()


def test_delete_where(db):
    t = table(db)
    t.upsert(rows([1, 2, 3], ["A"] * 3, [-1, -2, -3], [True, False, True]))
    assert t.delete(col("pains")) == 2
    assert [r["mol"] for r in pa.Table.from_batches([*t.scan(["mol"])]).to_pylist()] == [2]
    assert len(t.upsert(rows([1], ["A"], [-4], [False]))) == 1  # a deleted key comes back with a new id
    assert t.count() == 2


def test_sorted_index_answers_isin(tmp_path):
    from ms_flow.table import SortedIndex, col
    import numpy as np
    index = SortedIndex("v", np.array([1, 1, 2, 5, 5, 5, 9]), np.array([10, 3, 4, 7, 1, 2, 8]))
    assert index.answer(col("v").isin([5, 1, 4])).ids().tolist() == [1, 2, 3, 7, 10]
    assert not index.answer(col("v").isin([4]))


def test_rows_without_an_id_are_found_by_key_or_new(db):
    t = table(db)
    keys = lambda ids, mols, sites: pa.table({"id": pa.array(ids, pa.int64()), "mol": mols, "site": sites})  # noqa: E731
    a = t.upsert(keys([None, 900, None], [1, 2, 3], ["A", "A", None]))
    assert a[1] == 900 and len(set(a)) == 3
    b = t.upsert(keys([None] * 5, [1, 2, 3, 3, 4], ["A", "A", None, None, "B"]))
    assert b[0] == a[0] and b[1] == 900  # known keys
    assert len({*a, *b}) == 6  # a key with a null names no row: new each time
    free = Table(db, "free", {"rows": pa.schema([("v", pa.int64())])})
    assert len(set(free.upsert(pa.table({"v": [1, 1]})))) == 2
    assert t.delete([int(a[0]), 123456]) == 1  # only what there was


def test_held_columns_follow_every_change(db, monkeypatch):
    from ms_flow.core.data import container, keyed

    rng = np.random.default_rng(3)
    t = Table(db, "held", {"main": pa.schema([("run", pa.int64()), ("score", pa.float64())]),
                           "extra": pa.schema([("note", pa.string())])}, folder="some/held")
    truth: dict[int, dict] = {}

    def write(ids, **columns):
        t.upsert(pa.table({"id": pa.array(ids, pa.int64()), **columns}))
        for at, i in enumerate(ids):
            truth.setdefault(int(i), {"id": int(i), "run": None, "score": None, "note": None}).update(
                {k: v[at] for k, v in columns.items()})

    def same():
        want = [truth[i] for i in sorted(truth)]
        assert t.read().to_pylist() == want
        assert t.read(["score"], where=col("run") == 2).to_pylist() == [
            {"id": r["id"], "score": r["score"]} for r in want if r["run"] == 2]
        assert len(t.read(ids=t.ids(col("run") == 1))) == sum(r["run"] == 1 for r in want)

    for span in (keyed.SPAN, 0):  # a small table is held whole; of a big one only the tested columns
        monkeypatch.setattr(keyed, "SPAN", span)
        keyed._HELD.clear()
        for step in range(14):
            ids = np.unique(rng.integers(step * 10, 200, 20))
            ids = [int(i) for i in ids if int(i) in truth or span]
            write(ids, run=[int(x) for x in rng.integers(0, 4, len(ids))], score=[float(x) for x in rng.normal(size=len(ids))])
            write(ids[:3], note=[f"n{step}"] * len(ids[:3]))
            same()
            if step == 6 and span:
                gone = sorted(truth)[:5]
                assert t.delete(gone) == 5
                for i in gone:
                    del truth[i]
                same()
    with pytest.raises(RuntimeError), db.publish():  # what a rollback takes back is not held
        write([5000], run=[2], score=[1.0])
        assert len(t.read(where=col("run") == 2)) == sum(r["run"] == 2 for r in truth.values())
        raise RuntimeError
    del truth[5000]
    same()
    t.read()
    monkeypatch.setattr(container, "read_table", None)  # warm: from memory alone
    same()


def test_tidy_joins_a_crowded_range_and_leaves_the_others(db):
    from ms_flow.strata import open_table, tidy_tables

    t = Table(db, "many", {"rows": pa.schema([("v", pa.int64())])}, folder="some/many")
    t.upsert(pa.table({"id": pa.array([1 << 20]), "v": [-1]}))  # another range: one shard
    for i in range(12):
        t.upsert(pa.table({"id": pa.array(range(i * 5, i * 5 + 10)), "v": [i] * 10}))
    t.delete([0])
    want = t.read()
    assert t.store.crowding() == 12 and tidy_tables(db, ["many", "never written"]) == ["many"]
    assert t.store.crowding() == 1 and not t.store.deleted() and tidy_tables(db, ["many"]) == []
    assert t.read().equals(want)
    from ms_flow.core.data import keyed
    keyed._HELD.clear()
    again = open_table(db, "many")
    assert again.read().to_pylist() == want.to_pylist() and again.store.folder == t.store.folder
    assert open_table(db, "never written") is None


def test_library_publishes_committed_parts_by_version(db, tmp_path):
    library = Table.versioned(db, "library")
    assert list(library.files()) == []
    first = library.declare(directory="data/library", policy_json="{}", step="import")
    second = library.new_version(step="repack")
    data = pa.table({"id": [3, 4]})
    part = tmp_path / "worker.arrows"
    Table.write_part(part, data.schema, [(data, {"base_id": 0, "slot_count": 2, "n_records": 2})])
    receipt = Table.part_receipt(part, role="library", generation_id=second, part="chunk-1")
    folder = tmp_path / "committed"
    with library.part_writer(folder, version=second) as writer:
        [result] = writer.commit([receipt], role_mask=2)
        assert writer.commit([receipt])[0]["shards"] == result["shards"]
    assert library.version() == first and library.count() == 0
    library.publish(second, replace_parent=True)
    assert library.version() == second and library.count() == 2
    [row] = library.files(role_mask_any=2)
    file = Table.file(row["path"])
    assert file.read(file.index.to_pylist()).equals(data)


def test_a_library_part_writer_commits_into_its_segment_folder(db, tmp_path):
    """A named segment is a folder of its own under the given one, the same for the same name."""
    from ms_flow.core.data.segments import is_segment, segment_folder

    library = Table.versioned(db, "library")
    version = library.declare(directory="data/library", policy_json="{}", step="import")
    data = pa.table({"id": [3, 4]})
    part = tmp_path / "worker.arrows"
    Table.write_part(part, data.schema, [(data, {"base_id": 0, "slot_count": 2, "n_records": 2})])
    receipt = Table.part_receipt(part, role="library", generation_id=version, part="chunk-1")
    folder = tmp_path / "committed"
    with library.part_writer(folder, version=version, segment="run-1", isolated=True) as writer:
        writer.commit([receipt], role_mask=2)
    [row] = library.files(role_mask_any=2)
    path = Path(Table.file(row["path"]).path)
    assert is_segment(folder, path) and path.parent == segment_folder(folder, "run-1")


def test_snapshot_failed_replace_keeps_previous_table(db, tmp_path):
    snapshots = Table.snapshots(db, key_prefix="test:plot:", role_prefix="plot")
    data = pa.table({"id": [1], "label": ["saved"]}).replace_schema_metadata({b"method": b"test"})
    snapshots.publish("run", data)
    [part] = Table.stage_snapshot(tmp_path, pa.table({"id": [2], "label": ["failed"]}))
    [bad] = Table.stage_snapshot(tmp_path, pa.table({"unknown_column": [2]}))
    with pytest.raises(RuntimeError, match="another schema"):
        snapshots.publish("run", [part, bad])
    assert snapshots.names() == ["run"]
    assert snapshots.read("run", ["label"]).equals(data.select(["label"]), check_metadata=True)

    empty = data.slice(0, 0)
    snapshots.publish("run", empty)
    assert snapshots.read("run").equals(empty, check_metadata=True)
    snapshots.clear("run")
    assert snapshots.read("run") is None
