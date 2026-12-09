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
