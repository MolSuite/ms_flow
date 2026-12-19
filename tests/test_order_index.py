"""Order indexes follow every write and match the full sort; a plan's pages read them."""
import numpy as np
import pyarrow as pa
import pytest

from ms_flow.core.data import keyed
from ms_flow.core.data.orders import OrderIndex
from ms_flow.core.data.plan import _TablePlan
from ms_flow.core.database import ProjectStore
from ms_flow.strata import Table
from ms_flow.table import col, lookup, sort_indices

GROUPS = {"main": pa.schema([("mol", pa.int64()), ("rank", pa.int64()), ("score", pa.float64()),
                             ("le", pa.float32()), ("run", pa.int64())])}


@pytest.fixture
def db(tmp_path):
    db = ProjectStore()
    db.connect(tmp_path)
    yield db
    keyed._ORDERS.clear()
    ProjectStore.clear_cached_stores()


def rows(rng, mols):
    n = len(mols)
    score = rng.integers(-12, 0, n).astype(float)
    score[rng.random(n) < 0.02] = np.nan
    return pa.table({"mol": pa.array(mols, pa.int64()), "rank": pa.array(np.ones(n, np.int64)),
                     "score": pa.array(score, mask=rng.random(n) < 0.05),
                     "le": pa.array(rng.random(n).astype(np.float32), mask=rng.random(n) < 0.05),
                     "run": pa.array(rng.integers(0, 4, n))})


ORDER = [(col("score"), "ascending"), (col("le"), "descending")]
WHERE = col("rank") == 1


def expected(t, order=ORDER, where=WHERE):
    data = t.read(["mol", "rank", "score", "le", "run"])
    data = data.filter(where.mask(data))
    return data["id"].to_numpy()[sort_indices(data, [*order, (col("id"), "ascending")]).to_numpy()]


def test_order_index_follows_appends_rewrites_deletes_repacks_and_a_reload(db, monkeypatch):
    rng = np.random.default_rng(1)
    t = Table.declare(db, "results", GROUPS, key=("mol", "rank"))
    t.upsert(rows(rng, np.arange(3000)))
    first = t.ordered(ORDER, WHERE, ["run"])
    assert np.array_equal(first.ids(), expected(t))

    builds = []
    real = OrderIndex.build.__func__
    monkeypatch.setattr(OrderIndex, "build", classmethod(lambda cls, tables, *a: builds.append(1) or real(cls, tables, *a)))
    for step in range(3):  # appends and a rewrite of some old rows: patched, never built whole
        t.upsert(rows(rng, np.r_[np.arange(3000 + 200 * step, 3200 + 200 * step), rng.integers(0, 3000, 50)]))
        assert np.array_equal(t.ordered(ORDER, WHERE, ["run"]).ids(), expected(t))
    for digest, held in t._orders_held():  # the changes file is written at most every second
        held.save(t._order_file(digest), force=True)
    keyed._ORDERS.clear()  # a new process: the base file plus the changes file, nothing to patch
    builds.clear()
    assert np.array_equal(t.ordered(ORDER, WHERE, ["run"]).ids(), expected(t)) and not builds
    gone = t.ordered(ORDER, WHERE, ["run"]).ids()[::7]
    t.delete(gone.tolist())
    index = t.ordered(ORDER, WHERE, ["run"])
    assert np.array_equal(index.ids(), expected(t)) and not np.isin(gone, index.ids()).any()
    assert len(builds) == 1  # one small build per patch: the fresh rows alone

    t.repack()
    builds.clear()
    assert np.array_equal(t.ordered(ORDER, WHERE, ["run"]).ids(), expected(t)) and not builds

    keyed._ORDERS.clear()  # a new process: the file, patched with what came after it
    t.upsert(rows(rng, np.arange(9000, 9100)))
    again = t.ordered(ORDER, WHERE, ["run"])
    assert np.array_equal(again.ids(), expected(t)) and len(builds) == 1
    carried = again.carried(10)
    assert carried["run"].to_pylist() == t.read(["run"], ids=None).to_pandas().set_index("id").loc[again.ids(10), "run"].tolist()

    other = [(col("le"), "ascending"), (col("mol"), "descending")]  # another order: its own index
    assert np.array_equal(t.ordered(other).ids(), expected(t, other, col("id") >= 0))


def test_an_index_of_the_key_alone_follows_appends(db):
    """No filter and no order (a plain count) reads only the key, which no group names: what is
    appended must still enter, from an empty table on and into any group."""
    groups = {"a": pa.schema([("mol", pa.int64()), ("score", pa.float64())]),
              "b": pa.schema([("note", pa.string())])}
    t = Table.declare(db, "results", groups, key=("mol",))
    assert len(t.ordered([]).ids()) == 0
    t.upsert(pa.table({"mol": pa.array([1, 2], pa.int64()), "score": [-7.0, -6.0]}))
    assert sorted(t.ordered([]).ids()) == sorted(t.read(["mol"])["id"].to_pylist())
    t.upsert(pa.table({"mol": pa.array([3], pa.int64()), "note": ["only group b"]}))
    assert len(t.ordered([]).ids()) == 3
    assert len(t.ordered([(col("score"), "ascending")]).ids()) == 3


def test_plan_pages_read_the_index_and_test_lookups_on_carried_columns(db):
    rng = np.random.default_rng(2)
    t = Table.declare(db, "results", GROUPS, key=("mol", "rank"))
    t.upsert(rows(rng, np.arange(20000)))
    runs = pa.table({"id": pa.array([0, 1, 2, 3]), "live": pa.array([True, False, True, None])})

    def load(_db, name, columns, ids=None):
        return runs if name == "runs" else t.read([c for c in (columns or GROUPS["main"].names) if c != "id"])

    plan = _TablePlan(load, by_id=lambda _name: True, lookup=None,
                      table=lambda _db, name: t if name == "results" else None)
    where = WHERE & lookup(col("run"), "runs", "id", "live")
    order = [(col("score"), "descending"), (col("le"), "ascending")]
    for more in (None, np.arange(20000, 21000)):  # then pages from the kept bits, and after a write
        if more is not None:
            t.upsert(rows(rng, more))
        data = t.read(["rank", "score", "le", "run"])
        data = data.filter(pa.compute.fill_null(where.mask(data, {"runs": runs}), False))
        full = data["id"].to_numpy()[sort_indices(data, [*order, (col("id"), "ascending")]).to_numpy()].tolist()
        for offset in (0, 50, 4000, len(full) - 10, 0, 4000):
            assert plan.rows(db, "results", where=where, order=order, pk="id", offset=offset, limit=50,
                             ids_only=True) == full[offset:offset + 50]
        assert plan.rows(db, "results", where=where, order=order, pk="id", ids_only=True) == full
    assert keyed._ORDERS  # read through the index


def test_heads_of_a_patched_index_and_its_compaction_match_the_full_sort():
    rng = np.random.default_rng(3)

    def part(lo, hi):
        n = hi - lo
        return pa.table({"id": pa.array(np.arange(lo, hi)), "score": pa.array(rng.normal(size=n), mask=rng.random(n) < 0.05)})

    order = [(col("score"), "descending")]
    live = part(0, 1000)
    index = OrderIndex.build([live], None, order, ())
    for lo in (1000, 41000):  # 40k rows twice: the second patch merges base and changes into one
        dead = keyed.IdSet.from_ids(rng.choice(lo, 300, replace=False))
        fresh = part(lo, lo + 40000)
        index = index.patched(dead, [fresh], None, order, ())
        live = pa.concat_tables([live.filter(pa.array(~dead.contains(live["id"].to_numpy()))), fresh])
        want = live["id"].to_numpy()[sort_indices(live, [*order, ("id", "ascending")]).to_numpy()]
        assert len(index) == len(want)
        for stop in (1, 50, 5000, None):
            assert np.array_equal(index.ids(stop), want[:stop])
    assert not len(index.added) and not index.gone  # merged by the patch
