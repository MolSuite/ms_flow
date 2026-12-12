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
