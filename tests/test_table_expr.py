import pickle
import sqlite3

import numpy as np
import pyarrow as pa
import pytest

from ms_flow.core.data.idset import IdSet
from ms_flow.table import all_of, any_of, coalesce, col, if_else, lit, scan

ROWS = pa.table({
    "id": pa.array(range(8), pa.int64()),
    "mw": pa.array([100.0, 520.0, None, 480.0, 300.0, None, 610.0, 50.0]),
    "hbd": pa.array([1, 6, 2, None, 0, 7, 3, None], pa.int64()),
    "name": pa.array(["a", "b", None, "d", "e", "f", "g", "h"]),
})

EXPRESSIONS = [
    col("mw") <= 500,
    (col("mw") <= 500) & (col("hbd") <= 5),
    (col("mw") > 500) | (col("hbd") > 5),
    ~(col("mw") <= 500),
    col("mw").is_null(),
    col("hbd").is_valid() & (col("hbd") != 3),
    col("name").isin(["a", "d", "zz"]),
    col("name").isin([]),
    coalesce(col("mw"), 0) <= 200,
    if_else(col("mw").is_valid(), col("mw") <= 500) & if_else(col("hbd").is_valid(), col("hbd") <= 5),
    all_of([]),
    any_of([col("mw") == 100, col("hbd") == 7]),
    col("mw") == lit(None),
    col("name").starts_with("d"),
    col("name").starts_with("D"),
    (col("hbd") > 5) == False,  # noqa: E712
]


def _sqlite_values(expr):
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE t (id INTEGER, mw REAL, hbd INTEGER, name TEXT)")
    con.executemany("INSERT INTO t VALUES (?, ?, ?, ?)", zip(*(ROWS[c].to_pylist() for c in ROWS.column_names)))
    sql, params = expr.to_sql()
    return [None if v is None else bool(v) for (v,) in con.execute(f"SELECT {sql} FROM t ORDER BY id", params)]


@pytest.mark.parametrize("expr", EXPRESSIONS, ids=repr)
def test_arrow_and_sqlite_agree_null_for_null(expr):
    value = expr.evaluate(ROWS)
    arrow = [value.as_py()] * ROWS.num_rows if isinstance(value, pa.Scalar) else value.to_pylist()
    assert arrow == _sqlite_values(expr)


def test_false_and_null_is_false_true_and_null_is_null():
    verdict = (if_else(col("mw").is_valid(), col("mw") <= 500) & (col("hbd") <= 5)).evaluate(ROWS).to_pylist()
    assert verdict[1] is False  # mw 520 fails, whatever hbd says
    assert verdict[2] is None   # mw unknown, hbd passes: unknown
    assert verdict[3] is None   # mw passes, hbd unknown: unknown
    assert verdict[5] is False  # mw unknown, hbd 7 fails: false AND null is false
    assert verdict[0] is True


def test_columns_and_pickle():
    expr = (col("mw") <= 500) & coalesce(col("hbd"), 0).isin([1, 2])
    assert expr.columns == {"mw", "hbd"}
    again = pickle.loads(pickle.dumps(expr))
    assert again.to_sql() == expr.to_sql()
    assert again.evaluate(ROWS).to_pylist() == expr.evaluate(ROWS).to_pylist()


class _Parts:
    def __init__(self, size):
        self.size, self.reads = size, []

    def parts(self):
        return [{"first_id": lo, "last_id": min(lo + self.size, ROWS.num_rows) - 1}
                for lo in range(0, ROWS.num_rows, self.size)]

    def read(self, part, columns):
        self.reads.append((part["first_id"], tuple(columns)))
        return ROWS.slice(part["first_id"], part["last_id"] - part["first_id"] + 1).select(columns)


def test_scan_skips_parts_outside_ids_and_filters_rows():
    source = _Parts(2)
    got = pa.concat_tables(scan(source, ["id"], where=col("mw") <= 500, ids=IdSet.from_ids([0, 3, 7])))
    assert got.column_names == ["id"]
    assert got["id"].to_pylist() == [0, 3, 7]
    assert [first for first, _ in source.reads] == [0, 2, 6]  # the part 4-5 holds none of the ids
    assert set(source.reads[0][1]) == {"id", "mw"}


def test_scan_without_ids_reads_every_part():
    source = _Parts(3)
    got = pa.concat_tables(scan(source, ["id", "name"], where=col("hbd").is_null()))
    assert got["id"].to_pylist() == [3, 7]
    assert len(source.reads) == 3
    assert np.array_equal(got["name"].to_numpy(zero_copy_only=False), np.array(["d", "h"], dtype=object))


# -- F4: values, lookups, order, indexes ---------------------------------------------------------

from ms_flow.table import SortedIndex, ValueIndex, concat, lookup, query, sort_indices, top  # noqa: E402

NAMES = pa.table({"key": pa.array([0, 1, 3, 6], pa.int64()), "label": pa.array(["zero", "one", None, "six"])})


def _sqlite(select, params=()):
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE t (id INTEGER, mw REAL, hbd INTEGER, name TEXT)")
    con.executemany("INSERT INTO t VALUES (?, ?, ?, ?)", zip(*(ROWS[c].to_pylist() for c in ROWS.column_names)))
    con.execute("CREATE TABLE names (key INTEGER, label TEXT)")
    con.executemany("INSERT INTO names VALUES (?, ?)", zip(*(NAMES[c].to_pylist() for c in NAMES.column_names)))
    return [r[0] for r in con.execute(select, params)]


VALUES = [
    col("mw") + col("hbd"),
    col("mw") - 1.5,
    2 * col("hbd"),
    col("mw") / 2.0,
    col("name").contains("D"),
    col("name").contains("D", ignore_case=False),
    col("hbd").as_string().contains("6"),
    concat("#", col("id")),
    concat(col("name"), "-", col("hbd")),
    lookup(col("id"), "names", "key", "label"),
    coalesce(lookup(col("hbd"), "names", "key", "label"), concat("#", col("hbd"))),
]


@pytest.mark.parametrize("expr", VALUES, ids=repr)
def test_values_agree_with_sqlite(expr):
    arrow = expr.evaluate(ROWS, {"names": NAMES}).to_pylist()
    sql, params = expr.to_sql()
    expected = _sqlite(f"SELECT {sql} FROM t ORDER BY id", params)
    assert [None if v is None else (bool(v) if isinstance(a, bool) else v) for a, v in zip(arrow, expected)] == arrow


def test_lookup_columns_and_tables():
    expr = lookup(col("ligand_id"), "molecules", "id", "name") == "x"
    assert expr.columns == {"ligand_id"}
    assert expr.tables == {"molecules"}


@pytest.mark.parametrize("order", [
    [("mw", "ascending")], [("mw", "descending")], [("hbd", "descending"), ("mw", "ascending")],
    [(col("mw") + col("hbd"), "ascending")], [("name", "descending")],
], ids=repr)
def test_sort_matches_sqlite_order_by(order):
    got = ROWS.take(sort_indices(ROWS, order))["id"].to_pylist()
    terms = []
    for expr, direction in order:
        sql, _ = (col(expr) if isinstance(expr, str) else expr).to_sql()
        terms.append(f"{sql} {'DESC' if direction == 'descending' else 'ASC'}")
    assert got == _sqlite(f"SELECT id FROM t ORDER BY {', '.join(terms)}, id")


@pytest.mark.parametrize("direction", ["ascending", "descending"])
@pytest.mark.parametrize("kind", ["float", "nan", "nulls", "ties", "text", "constant", "bool"])
def test_first_rows_are_the_head_of_the_full_sort(kind, direction):
    rng = np.random.default_rng(1)
    x = rng.normal(size=400)
    values = {
        "float": pa.array(x), "nan": pa.array(np.where(x > 1, np.nan, x)),
        "nulls": pa.array(x, mask=x > 0), "ties": pa.array(rng.integers(0, 4, 400)),
        "text": pa.array([f"m{v}" for v in rng.integers(0, 50, 400)]),
        "constant": pa.array(np.ones(400)), "bool": pa.array(x > 0),
    }[kind]
    table = pa.table({"id": pa.array(np.arange(400)), "x": pa.chunked_array([values[:150], values[150:]])})
    for order in ([("x", direction)], [("x", direction), ("id", "descending")], [("x", direction), ("id", "ascending")]):
        full = sort_indices(table, order).to_pylist()
        assert sorted(full) == list(range(400))
        if order[-1] != ("id", "descending"):  # stable: a tie keeps its stored order
            assert full == sort_indices(table, [("x", direction), ("id", "ascending")]).to_pylist()
        for n in (0, 1, 7, 99, 250, 500):
            assert sort_indices(table, order, n=n).to_pylist() == full[:n]


def test_a_lookup_of_few_keys_in_a_big_table_takes_the_first_match():
    big = pa.table({"key": pa.array([None, *range(1000), 5], pa.int64()), "v": pa.array([-1, *range(1000), 77], pa.int64())})
    few = pa.table({"k": pa.array([5, 2000, 0], pa.int64())})
    assert lookup(col("k"), "big", "key", "v").evaluate(few, {"big": big}).to_pylist() == [5, None, 0]


def test_top_over_a_stream_is_the_head_of_the_full_sort():
    order = [("mw", "descending"), ("id", "ascending")]
    full = ROWS.take(sort_indices(ROWS, order))["id"].to_pylist()
    for n in (0, 1, 3, 8, 20):
        stream = (ROWS.slice(i, 3) for i in range(0, ROWS.num_rows, 3))
        got = top(stream, order, n)
        assert ([] if got is None else got["id"].to_pylist()) == full[:n]


def test_query_orders_pages_and_drops_order_columns():
    source = _Parts(3)
    page = query(source, ["id"], where=col("mw").is_valid(), order=[("mw", "ascending")], limit=2, offset=1)
    assert page.column_names == ["id"]
    assert page["id"].to_pylist() == [0, 4]  # mw 50, 100, 300, ...: skip one, take two
    assert query(_Parts(3), ["id"], where=col("mw") > 1e9).num_rows == 0


def test_zone_maps_never_skip_a_matching_part():
    class Zoned(_Parts):
        def parts(self):
            out = []
            for part in super().parts():
                piece = ROWS.slice(part["first_id"], part["last_id"] - part["first_id"] + 1)
                mm = pa.compute.min_max(piece["mw"]).as_py()
                out.append({**part, "stats": {"mw": (mm["min"], mm["max"])}})
            return out

    for expr in [col("mw") <= 100, col("mw") > 500, 600 < col("mw"), col("mw") == 480,
                 col("mw").isin([300.0]), (col("mw") > 500) | (col("hbd") == 1), col("mw") != 300]:
        source = Zoned(2)
        got = pa.concat_tables(list(scan(source, ["id"], where=expr)) or [ROWS.select(["id"]).slice(0, 0)])
        assert got["id"].to_pylist() == ROWS.filter(expr.mask(ROWS))["id"].to_pylist(), expr
    source = Zoned(2)
    list(scan(source, ["id"], where=col("mw") > 600))
    assert [first for first, _ in source.reads] == [6]  # the only part reaching past 600 (610)
    source = Zoned(2)
    list(scan(source, ["id"], where=col("mw") > 1000))
    assert source.reads == []


FLAGS = pa.table({"id": pa.array([2, 3, 5, 8, 9, 40], pa.int64()),
                  "reason": pa.array(["pains", None, "mw", "pains", "mw", "lipinski"]),
                  "flag": pa.array([True, False, None, True, False, True])})


@pytest.mark.parametrize("expr", [
    col("reason") == "pains", col("reason").isin(["mw", "lipinski"]), col("reason").is_null(),
    col("reason").is_valid(), col("flag"), ~col("flag"), col("flag") == False,  # noqa: E712
    (col("reason") == "mw") | (col("reason") == "pains"), col("reason") == "nothing",
], ids=repr)
def test_value_index_answers_like_the_mask(expr):
    column = next(iter(expr.columns))
    index = ValueIndex.build([FLAGS.slice(0, 3), FLAGS.slice(3)], column)
    assert index.answer(expr).ids().tolist() == FLAGS.filter(expr.mask(FLAGS))["id"].to_pylist()


def test_value_index_declines_what_it_cannot_decide():
    index = ValueIndex.build([FLAGS], "reason")
    assert index.answer(col("reason").starts_with("p")) is None
    assert index.answer((col("reason") == "mw") & (col("flag"))) is None
    with pytest.raises(ValueError):
        ValueIndex.build([FLAGS], "id", max_values=3)


def test_sorted_index_ranges_and_first():
    index = SortedIndex.build([ROWS.slice(0, 4), ROWS.slice(4)], "mw")
    assert len(index) == 6
    for expr in [col("mw") <= 300, col("mw") < 300, col("mw") > 480, 480 <= col("mw"), col("mw") == 520,
                 (col("mw") > 60) & (col("mw") < 600)]:
        assert index.answer(expr).ids().tolist() == ROWS.filter(expr.mask(ROWS))["id"].to_pylist(), expr
    assert index.answer(col("mw") != 3) is None
    assert index.first(3).tolist() == [7, 0, 4]
    assert index.first(2, descending=True).tolist() == [6, 1]
    assert index.first(2, within=IdSet.from_ids([0, 1, 3])).tolist() == [0, 3]


def test_sorted_index_descending_ties_keep_ids_ascending():
    table = pa.table({"id": pa.array([1, 2, 3, 4, 5], pa.int64()), "s": pa.array([5.0, 7.0, 5.0, 7.0, 1.0])})
    assert SortedIndex.build([table], "s").first(5, descending=True).tolist() == [2, 4, 1, 3, 5]
    assert SortedIndex.build([table], "s").first(5).tolist() == [5, 1, 3, 2, 4]


def test_a_key_looked_up_as_its_own_value_in_a_big_table():
    # "Does the row exist?": the narrowed table must not hold the key column twice.
    big = pa.table({"id": pa.array(range(1000), pa.int64())})
    few = pa.table({"site": pa.array([5, 2000], pa.int64())})
    assert lookup(col("site"), "big", "id", "id").evaluate(few, {"big": big}).to_pylist() == [5, None]
