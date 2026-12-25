"""A QuerySpec's filters mean the same as an Expr over Arrow as they do compiled to SQLite."""
import sqlite3

import pyarrow as pa
import pytest

from ms_flow.core.data.idset import IdSet
from ms_flow.query import QuerySpec, filters_expr

ROWS = pa.table({
    "id": pa.array([1, 2, 3, 4, 5, 6], pa.int64()),
    "name": pa.array(["Alpha", "beta", None, "gamma", "ALPHABET", "delta"]),
    "score": pa.array([1.5, None, -2.0, 7.0, 3.0, 0.0]),
    "group_id": pa.array([10, 20, 10, None, 30, 20], pa.int64()),
})
OTHER = pa.table({"group_id": pa.array([10, None, 30], pa.int64())})

FILTERS = [
    {},
    {"id": 3},
    {"name": None},
    {"name__ne": None},
    {"name__ne": "beta"},
    {"score__gt": 1.5, "score__lte": 7.0},
    {"score__gte": 0, "score__lt": 3},
    {"name__contains": "alpha"},
    {"name__startswith": "al"},
    {"name__endswith": "TA"},
    {"name__contains": "a_p"},
    {"id__in": [1, 4, 99]},
    {"id__in": []},
    {"group_id__in": [None, 20]},
    {"group_id__not_in": [10]},
    {"group_id__not_in": []},
    {"score__is_null": True},
    {"score__is_null": False},
    {"score__is_not_null": True},
    {"group_id__in_subquery": QuerySpec(table="other", fields=("group_id",))},
    {"group_id__not_in_subquery": QuerySpec(table="other", fields=("group_id",))},
    {"group_id__in_subquery": [QuerySpec(table="other", fields=("group_id",)),
                               QuerySpec(table="other", fields=("group_id",), filters={"group_id": 30})]},
]


def _sqlite():
    con = sqlite3.connect(":memory:")
    for name, table in (("rows", ROWS), ("other", OTHER)):
        con.execute(f"CREATE TABLE {name} ({', '.join(table.schema.names)})")
        con.executemany(f"INSERT INTO {name} VALUES ({', '.join('?' * table.num_columns)})",
                        [tuple(r.values()) for r in table.to_pylist()])
    return con


def _subquery(spec, as_ids):
    expr = filters_expr(spec.filters)
    table = OTHER if expr is None else OTHER.filter(expr.mask(OTHER))
    values = table[spec.fields[0]].drop_null().to_pylist()
    return IdSet.from_ids(values) if as_ids else values


@pytest.mark.parametrize("as_ids", [False, True])
@pytest.mark.parametrize("filters", FILTERS)
def test_filters_expr_selects_what_sqlite_selects(filters, as_ids):
    sql, params = QuerySpec(table="rows", fields=("id",), filters=filters, order=("id",)).compile()
    expected = [r[0] for r in _sqlite().execute(sql, params)]
    expr = filters_expr(filters, subquery=lambda spec: _subquery(spec, as_ids))
    got = ROWS if expr is None else ROWS.filter(expr.mask(ROWS))
    assert got["id"].to_pylist() == expected


def test_filters_expr_refuses_what_it_cannot_mean():
    with pytest.raises(ValueError):
        filters_expr({"meta->a": 1})
    with pytest.raises(ValueError):
        filters_expr({"name__regex": "a"})
    with pytest.raises(ValueError):
        filters_expr({"id__in_subquery": QuerySpec(table="other", fields=("group_id",))})


def test_in_ids_compiles_to_sqlite():
    expr = filters_expr({"group_id__in_subquery": QuerySpec(table="other", fields=("group_id",))},
                        subquery=lambda spec: IdSet.from_ids([10, 30]))
    sql, params = expr.to_sql()
    got = [r[0] for r in _sqlite().execute(f"SELECT id FROM rows WHERE {sql} ORDER BY id", params)]
    assert got == ROWS.filter(expr.mask(ROWS))["id"].to_pylist() == [1, 3, 5]
