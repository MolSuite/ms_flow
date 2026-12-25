"""Predicates over Arrow batches, and a scan that skips the parts they cannot match.

An :class:`Expr` is a small tree of column references, literals and operations. It knows the columns
it reads (``expr.columns``), evaluates on a batch with eager Arrow kernels (``expr.evaluate(batch)``)
and compiles to SQL for SQLite backends (``expr.to_sql()``). Both sides follow SQL's three-valued
logic: ``false AND null`` is false, ``true AND null`` is null, and a comparison with a null is null.
An expression is plain data, so a job can carry it to a worker.

Also what a worker needs to send Arrow rows (`encode_table`, `pack_table`): nothing here loads SQL.

Eager kernels, not ``pyarrow.dataset`` expressions: on 8192-row batches they evaluate ~4x faster
(no Acero plan per batch), and ~12x faster than registering each batch in DuckDB.
"""
from __future__ import annotations

import json
from typing import Any, Iterable, Iterator, Mapping, Protocol, Sequence

import numpy as np

import pyarrow as pa
import pyarrow.compute as pc

from ms_flow.core.data.container import pack_table, unpack_table  # noqa: F401 - what a worker sends
from ms_flow.core.data.encoded import EncodedTable, encode_table  # noqa: F401
from ms_flow.core.data.idset import IdSet

__all__ = ["EncodedTable", "Expr", "SortedIndex", "Source", "ValueIndex", "all_of", "any_of", "coalesce", "col", "concat",
           "encode_table", "if_else", "lit", "lookup", "pack_table", "query", "scan", "sort_indices", "top", "unpack_table"]

_COMPARE = {
    "<": (pc.less, "<"), "<=": (pc.less_equal, "<="), ">": (pc.greater, ">"),
    ">=": (pc.greater_equal, ">="), "==": (pc.equal, "="), "!=": (pc.not_equal, "!="),
}


_ARITH = {"+": (pc.add, "+"), "-": (pc.subtract, "-"), "*": (pc.multiply, "*"), "/": (pc.divide, "/")}


class Expr:
    """One node: ``op`` and its ``args`` (child expressions, or the name / value of a leaf)."""

    __slots__ = ("op", "args")
    __hash__ = None  # `==` builds an expression, so an Expr is no dict key

    def __init__(self, op: str, *args: Any):
        self.op, self.args = op, args

    def __getstate__(self):
        return self.op, self.args

    def __setstate__(self, state):
        self.op, self.args = state

    def __repr__(self) -> str:
        if self.op in ("col", "lit"):
            return f"{self.op}({self.args[0]!r})"
        return f"{self.op}({', '.join(map(repr, self.args))})"

    # -- building ------------------------------------------------------------------------------

    def _cmp(self, op, other):
        return Expr(op, self, _wrap(other))

    def __lt__(self, other): return self._cmp("<", other)
    def __le__(self, other): return self._cmp("<=", other)
    def __gt__(self, other): return self._cmp(">", other)
    def __ge__(self, other): return self._cmp(">=", other)
    def __eq__(self, other): return self._cmp("==", other)  # type: ignore[override]
    def __ne__(self, other): return self._cmp("!=", other)  # type: ignore[override]
    def __and__(self, other): return Expr("and", self, _wrap(other))
    def __or__(self, other): return Expr("or", self, _wrap(other))
    def __invert__(self): return Expr("not", self)
    def __add__(self, other): return Expr("+", self, _wrap(other))
    def __radd__(self, other): return Expr("+", _wrap(other), self)
    def __sub__(self, other): return Expr("-", self, _wrap(other))
    def __rsub__(self, other): return Expr("-", _wrap(other), self)
    def __mul__(self, other): return Expr("*", self, _wrap(other))
    def __rmul__(self, other): return Expr("*", _wrap(other), self)
    def __truediv__(self, other): return Expr("/", self, _wrap(other))
    def __rtruediv__(self, other): return Expr("/", _wrap(other), self)

    def is_null(self) -> "Expr":
        return Expr("is_null", self)

    def is_valid(self) -> "Expr":
        return Expr("is_valid", self)

    def isin(self, values: Iterable[Any]) -> "Expr":
        return Expr("isin", self, tuple(values))

    def in_ids(self, ids: IdSet) -> "Expr":
        """Whether the (integer) value is in ``ids``: a bitset, for sets too big to list."""
        return Expr("in_ids", self, ids)

    def starts_with(self, prefix: str) -> "Expr":
        """Case-sensitive, on both sides (SQLite's LIKE is not)."""
        return Expr("starts_with", self, str(prefix))

    def contains(self, text: str, *, ignore_case: bool = True) -> "Expr":
        """Whether the value, as text, holds ``text`` (a quick search's ``LIKE '%text%'``)."""
        return Expr("contains", self, str(text), bool(ignore_case))

    def like(self, pattern: str, *, ignore_case: bool = True) -> "Expr":
        """SQL ``LIKE``: ``%`` any run, ``_`` one character. SQLite's ignores (ASCII) case; the
        SQL form always does."""
        return Expr("like", self, str(pattern), bool(ignore_case))

    def as_string(self) -> "Expr":
        return Expr("str", self)

    # -- reading -------------------------------------------------------------------------------

    @property
    def columns(self) -> frozenset[str]:
        """The columns this expression reads."""
        if self.op == "col":
            return frozenset(self.args[:1])
        if self.op == "lit":
            return frozenset()
        if self.op == "lookup":  # the key is this table's; the value column is the other table's
            return self.args[0].columns
        return frozenset().union(*(a.columns for a in self.args if isinstance(a, Expr)))

    @property
    def tables(self) -> frozenset[str]:
        """The other tables this expression looks values up in (:func:`lookup`)."""
        own = frozenset((self.args[1],)) if self.op == "lookup" else frozenset()
        return own.union(*(a.tables for a in self.args if isinstance(a, Expr)))

    def evaluate(self, batch: pa.Table | pa.RecordBatch, tables: Mapping[str, pa.Table] | None = None):
        """The value per row of ``batch`` (an Arrow array, or a scalar for a literal). ``tables``:
        the other tables a :func:`lookup` reads, by name."""
        op, args = self.op, self.args
        if op == "col":
            return batch[args[0]]
        if op == "lit":
            return pa.scalar(args[0])
        if op == "isin":
            value = args[0].evaluate(batch, tables)
            found = pc.is_in(value, value_set=pa.array(args[1], type=value.type))
            return pc.if_else(pc.is_valid(value), found, pa.scalar(None, pa.bool_()))  # null IN (...) is null
        if op == "in_ids":
            value = args[0].evaluate(batch, tables)
            found = pa.array(args[1].contains(pc.fill_null(value, -1).to_numpy(zero_copy_only=False)))
            return pc.if_else(pc.is_valid(value), found, pa.scalar(None, pa.bool_()))
        if op == "starts_with":
            return pc.starts_with(args[0].evaluate(batch, tables), pattern=args[1])
        if op == "contains":
            text = pc.cast(args[0].evaluate(batch, tables), pa.string())
            return pc.match_substring(text, pattern=args[1], ignore_case=args[2])
        if op == "like":
            text = pc.cast(args[0].evaluate(batch, tables), pa.string())
            return pc.match_like(text, pattern=args[1], ignore_case=args[2])
        if op == "str":
            return pc.cast(args[0].evaluate(batch, tables), pa.string())
        if op == "lookup":
            return _lookup(args[0].evaluate(batch, tables), _table(tables, args[1]), args[2], args[3])
        if op == "coalesce":
            return pc.coalesce(*(a.evaluate(batch, tables) for a in args))
        if op == "if_else":  # like SQL CASE: a null condition takes the ELSE branch
            cond = pc.fill_null(args[0].evaluate(batch, tables), False)
            return pc.if_else(cond, args[1].evaluate(batch, tables), args[2].evaluate(batch, tables))
        values = [a.evaluate(batch, tables) for a in args]
        if op in _COMPARE:
            return _COMPARE[op][0](*values)
        if op in _ARITH:
            return _ARITH[op][0](*values)
        if op == "concat":  # SQL ||: null when any part is null
            return pc.binary_join_element_wise(*(pc.cast(v, pa.string()) for v in values), "")
        if op == "and":
            return pc.and_kleene(*values)
        if op == "or":
            return pc.or_kleene(*values)
        if op == "not":
            return pc.invert(values[0])
        if op == "is_null":
            return pc.is_null(values[0])
        if op == "is_valid":
            return pc.is_valid(values[0])
        raise ValueError(f"unknown operation {op!r}")

    def mask(self, batch: pa.Table | pa.RecordBatch, tables: Mapping[str, pa.Table] | None = None):
        """True where the expression is true: null counts as false, as in a SQL WHERE."""
        value = self.evaluate(batch, tables)
        if isinstance(value, pa.Scalar):
            return pa.repeat(pa.scalar(bool(value.as_py())), batch.num_rows)
        return pc.fill_null(value, False)

    def may_match(self, stats: Mapping[str, tuple[Any, Any]]) -> bool:
        """False only when no row of a part whose columns span ``stats`` (``{column: (min, max)}``,
        nulls aside) can make this expression true: a zone map. Anything it cannot reason about
        may match."""
        op, args = self.op, self.args
        if op == "and":
            return all(a.may_match(stats) for a in args)
        if op == "or":
            return any(a.may_match(stats) for a in args)
        if op == "isin" and args[0].op == "col" and args[0].args[0] in stats:
            lo, hi = stats[args[0].args[0]]
            return lo is None or any(v is not None and lo <= v <= hi for v in args[1])
        if op == "in_ids" and args[0].op == "col" and args[0].args[0] in stats:
            lo, hi = stats[args[0].args[0]]
            return lo is None or hi is None or args[1].any(int(lo), int(hi) + 1)
        if op in _COMPARE and len(args) == 2:
            a, b = args
            if a.op == "lit" and b.op == "col":  # 5 < col  ->  col > 5
                a, b, op = b, a, {"<": ">", "<=": ">=", ">": "<", ">=": "<="}.get(op, op)
            if a.op != "col" or b.op != "lit" or a.args[0] not in stats or b.args[0] is None:
                return True
            lo, hi = stats[a.args[0]]
            if lo is None or hi is None:
                return True
            v = b.args[0]
            try:
                return {"<": lo < v, "<=": lo <= v, ">": hi > v, ">=": hi >= v,
                        "==": lo <= v <= hi, "!=": not (lo == hi == v)}[op]
            except TypeError:  # a value its column does not compare with: let the rows decide
                return True
        return True

    def to_sql(self) -> tuple[str, tuple[Any, ...]]:
        """``(sql, params)`` with ``?`` placeholders and double-quoted column names."""
        op, args = self.op, self.args
        if op == "col":
            return _ident(args[0]), ()
        if op == "lit":
            return ("NULL", ()) if args[0] is None else ("?", (args[0],))
        if op == "isin":
            sql, params = args[0].to_sql()
            if not args[1]:
                return f"(CASE WHEN {sql} IS NULL THEN NULL ELSE 0 END)", params
            return f"({sql} IN ({', '.join('?' * len(args[1]))}))", (*params, *args[1])
        if op == "in_ids":
            sql, params = args[0].to_sql()
            ids = json.dumps([int(i) for i in args[1].ids()])
            return f"({sql} IN (SELECT value FROM json_each(?)))", (*params, ids)
        if op == "starts_with":
            sql, params = args[0].to_sql()
            return f"(substr({sql}, 1, {len(args[1])}) = ?)", (*params, args[1])
        if op == "contains":
            sql, params = args[0].to_sql()
            if args[2]:  # ponytail: SQLite lower() folds ASCII only; Arrow folds Unicode
                return f"(instr(lower(CAST({sql} AS TEXT)), lower(?)) > 0)", (*params, args[1])
            return f"(instr(CAST({sql} AS TEXT), ?) > 0)", (*params, args[1])
        if op == "like":  # ponytail: SQLite's LIKE ignores ASCII case either way
            sql, params = args[0].to_sql()
            return f"(CAST({sql} AS TEXT) LIKE ?)", (*params, args[1])
        if op == "str":
            sql, params = args[0].to_sql()
            return f"CAST({sql} AS TEXT)", params
        if op == "lookup":
            sql, params = args[0].to_sql()
            return (f"(SELECT {_ident(args[3])} FROM {_ident(args[1])} WHERE {_ident(args[2])} = {sql} LIMIT 1)",
                    params)
        parts = [a.to_sql() for a in args]
        sqls = [s for s, _ in parts]
        params = tuple(p for _, ps in parts for p in ps)
        if op in _COMPARE:
            return f"({sqls[0]} {_COMPARE[op][1]} {sqls[1]})", params
        if op in _ARITH:
            return f"({sqls[0]} {_ARITH[op][1]} {sqls[1]})", params
        if op == "concat":
            return f"({' || '.join(f'CAST({x} AS TEXT)' for x in sqls)})", params
        if op in ("and", "or"):
            return f"({f' {op.upper()} '.join(sqls)})", params
        if op == "not":
            return f"(NOT {sqls[0]})", params
        if op == "is_null":
            return f"({sqls[0]} IS NULL)", params
        if op == "is_valid":
            return f"({sqls[0]} IS NOT NULL)", params
        if op == "coalesce":
            return f"COALESCE({', '.join(sqls)})", params
        if op == "if_else":
            return f"(CASE WHEN {sqls[0]} THEN {sqls[1]} ELSE {sqls[2]} END)", params
        raise ValueError(f"unknown operation {op!r}")


def _wrap(value: Any) -> Expr:
    return value if isinstance(value, Expr) else Expr("lit", value)


def _ident(name: Any) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def _table(tables: Mapping[str, pa.Table] | None, name: str) -> pa.Table:
    if not tables or name not in tables:
        raise KeyError(f"lookup in table {name!r}, which was not given")
    return tables[name]


def _lookup(keys, table: pa.Table, key_col: str, value_col: str):
    """``table[value_col]`` at the first row whose ``key_col`` equals each key; null where none does."""
    if isinstance(keys, pa.Scalar):
        keys = pa.array([keys.as_py()], type=keys.type)
    values = table[key_col]
    if keys.type != values.type:
        keys = pc.cast(keys, values.type)
    if len(keys) < len(values) // 16:  # a page of a big table: hash the few keys, not every value
        # A key looked up as its own value (does the row exist?) is one column, not two.
        table = table.select(list(dict.fromkeys((key_col, value_col)))).filter(
            pc.is_in(values, value_set=pc.unique(keys)))
        values = table[key_col]
    return pc.take(table[value_col], pc.index_in(keys, value_set=values))


def col(name: str) -> Expr:
    return Expr("col", str(name))


def lit(value: Any) -> Expr:
    return Expr("lit", value)


def lookup(key: Any, table: str, key_column: str, value_column: str) -> Expr:
    """``value_column`` of the row of ``table`` whose ``key_column`` equals ``key`` (the first such
    row), null when none: a join on a key, like SQL ``(SELECT value FROM table WHERE key_column =
    key LIMIT 1)``. ``table`` is a name: the table itself comes with the evaluation (``tables=``)."""
    return Expr("lookup", _wrap(key), str(table), str(key_column), str(value_column))


def concat(*values: Any) -> Expr:
    """The values as text, joined (SQL ``||``): null when any of them is."""
    return Expr("concat", *map(_wrap, values))


def coalesce(*values: Any) -> Expr:
    return Expr("coalesce", *map(_wrap, values))


def if_else(condition: Expr, then: Any, otherwise: Any = None) -> Expr:
    """``then`` where ``condition`` is true, else ``otherwise`` (null by default), like SQL CASE."""
    return Expr("if_else", condition, _wrap(then), _wrap(otherwise))


def all_of(exprs: Iterable[Expr]) -> Expr:
    """AND of ``exprs``; true when there are none."""
    out = None
    for expr in exprs:
        out = expr if out is None else out & expr
    return lit(True) if out is None else out


def any_of(exprs: Iterable[Expr]) -> Expr:
    """OR of ``exprs``; false when there are none."""
    out = None
    for expr in exprs:
        out = expr if out is None else out | expr
    return lit(False) if out is None else out


class Source(Protocol):
    """What :func:`scan` reads. A part may carry ``first_id`` / ``last_id`` (inclusive): the ids it
    can hold, so a part outside the wanted ids is never read."""

    def parts(self) -> Iterable[Any]: ...

    def read(self, part: Any, columns: Sequence[str]) -> pa.Table: ...


def _get(part, name):
    return part.get(name) if isinstance(part, dict) else getattr(part, name, None)


def _bounds(part) -> tuple[int, int] | None:
    first, last = _get(part, "first_id"), _get(part, "last_id")
    return None if first is None or last is None else (int(first), int(last))


def scan(source: Source, columns: Sequence[str], *, where: Expr | None = None, ids=None,
         key: str = "id", lookups: Mapping[str, pa.Table] | None = None) -> Iterator[pa.Table]:
    """The rows of ``source`` that are in ``ids`` (an ``IdSet``) and match ``where``, projected
    to ``columns``, one table per part that has any. Parts whose id bounds miss ``ids`` are skipped,
    and so are parts whose ``stats`` (``{column: (min, max)}``, a zone map) rule ``where`` out.
    ``lookups``: the tables ``where``'s :func:`lookup` reads."""
    columns = list(dict.fromkeys(columns))
    wanted = set(columns) | (where.columns if where is not None else set()) | ({key} if ids is not None else set())
    read_columns = columns + sorted(wanted - set(columns))
    for part in source.parts():
        bounds = _bounds(part)
        if ids is not None and bounds is not None and not ids.any(bounds[0], bounds[1] + 1):
            continue
        stats = _get(part, "stats")
        if where is not None and stats and not where.may_match(stats):
            continue
        table = source.read(part, read_columns)
        if ids is not None and table.num_rows:
            table = table.filter(pa.array(ids.contains(table[key].to_numpy())))
        if where is not None and table.num_rows:
            table = table.filter(where.mask(table, lookups))
        if table.num_rows:
            yield table.select(columns)


# -- order --------------------------------------------------------------------------------------

Order = Sequence[tuple[Any, str]]  # (column name or Expr, "ascending" | "descending")


def sort_indices(table: pa.Table, order: Order, tables: Mapping[str, pa.Table] | None = None,
                 n: int | None = None) -> pa.Array:
    """The row order of ``table`` by ``order``, stable (ties keep their stored order); ``n``: its
    first ``n`` rows only, without sorting the others. Nulls go first ascending and last descending,
    SQL's default in either direction: ``ORDER BY x`` and ``ORDER BY x DESC`` list them where SQLite does."""
    keys: list[tuple[pa.Array, str]] = []
    for expr, direction in order:
        if direction not in ("ascending", "descending"):
            raise ValueError(f"direction must be 'ascending' or 'descending', not {direction!r}")
        value = (col(expr) if isinstance(expr, str) else expr).evaluate(table, tables)
        if isinstance(value, pa.Scalar) or value.null_count == len(value):  # a constant orders nothing
            continue
        if isinstance(value, pa.ChunkedArray):  # contiguous: sorted in half the time
            value = value.combine_chunks()
        if pa.types.is_boolean(value.type):
            value = value.cast(pa.uint8())
        if not value.null_count and pa.types.is_primitive(value.type):
            low, high = pc.min_max(value).values()
            if low.equals(high):
                continue
        keys.append((value, direction))
    if keys and not keys[-1][0].null_count and keys[-1][1] == "ascending" and pa.types.is_integer(keys[-1][0].type):
        tail = keys[-1][0].to_numpy()  # the rows come in this order (an id): a stable sort keeps it
        if (tail[1:] >= tail[:-1]).all():
            keys.pop()
    stop = table.num_rows if n is None else max(0, min(int(n), table.num_rows))
    if not keys or not stop:
        return pa.array(np.arange(stop))
    rows = _first_rows(*keys[0], stop) if stop < table.num_rows // 4 else None
    if rows is not None:
        keys = [(value.take(rows), direction) for value, direction in keys]
    if len(keys) == 1 and not keys[0][0].null_count:
        at = pc.sort_indices(keys[0][0], sort_keys=[("", keys[0][1])])
    else:
        named, sort_keys = {}, []
        for i, (value, direction) in enumerate(keys):
            if value.null_count:  # valid=false sorts nulls first ascending
                named[f"__n{i}"] = pc.is_valid(value)
                sort_keys.append((f"__n{i}", direction))
            named[f"__v{i}"] = value
            sort_keys.append((f"__v{i}", direction))
        at = pc.sort_indices(pa.table(named), sort_keys=sort_keys)
    return (at if rows is None else rows.take(at))[:stop]


def _first_rows(value: pa.Array, direction: str, n: int) -> pa.Array | None:
    """The rows that can be among the first ``n`` by ``value`` (ties of the last one included), in
    stored order; None when that is not known cheaply."""
    nulls = value.null_count
    if direction == "ascending" and nulls >= n:
        return pc.indices_nonzero(pc.is_null(value))
    known, k = value.drop_null(), n - nulls if direction == "ascending" else n
    if k >= len(known):
        return None
    last = known[pc.select_k_unstable(known, k, sort_keys=[("", direction)])[-1].as_py()]
    if pa.types.is_floating(value.type) and last.as_py() != last.as_py():  # NaN compares with nothing
        return None
    hit = pc.less_equal(value, last) if direction == "ascending" else pc.greater_equal(value, last)
    return pc.indices_nonzero(pc.fill_null(hit, direction == "ascending"))


def top(tables: Iterable[pa.Table], order: Order, n: int, *,
        lookups: Mapping[str, pa.Table] | None = None) -> pa.Table | None:
    """The first ``n`` rows by ``order`` of a stream of tables (a :func:`scan`), holding at most
    ``n`` rows plus one table at a time. Ties keep the stream's order. None when the stream is empty."""
    best = None
    for table in tables:
        if n <= 0:
            return table.slice(0, 0)
        best = table if best is None else pa.concat_tables([best, table], promote_options="default")
        if best.num_rows > n:
            best = best.take(sort_indices(best, order, lookups, n))
    return None if best is None else best.take(sort_indices(best, order, lookups))


def query(source: "Source", columns: Sequence[str], *, where: "Expr | None" = None, ids=None,
          order: Order = (), limit: int | None = None, offset: int = 0, key: str = "id",
          lookups: Mapping[str, pa.Table] | None = None) -> pa.Table:
    """Rows of ``source`` as one table: :func:`scan`, then ``order`` (top ``offset + limit`` only),
    then the ``limit`` rows from ``offset``. Columns ``order`` reads are read too, then dropped."""
    columns = list(dict.fromkeys(columns))
    order = [(col(e) if isinstance(e, str) else e, d) for e, d in order]
    extra = sorted(set().union(*(e.columns for e, _ in order)) - set(columns)) if order else []
    stream = scan(source, columns + extra, where=where, ids=ids, key=key, lookups=lookups)
    stop = None if limit is None else int(offset) + int(limit)
    if order:
        out = top(stream, order, stop, lookups=lookups) if stop is not None else _all(stream, order, lookups)
    else:
        out = _first(stream, stop)
    if out is None:
        return _empty(source, columns)
    out = out.slice(int(offset), None if limit is None else int(limit))
    return out.select(columns)


def _all(stream, order, lookups):
    tables = list(stream)
    if not tables:
        return None
    table = pa.concat_tables(tables, promote_options="default")
    return table.take(sort_indices(table, order, lookups))


def _first(stream, stop):
    tables, rows = [], 0
    for table in stream:
        tables.append(table)
        rows += table.num_rows
        if stop is not None and rows >= stop:
            break
    return pa.concat_tables(tables, promote_options="default") if tables else None


def _empty(source, columns):
    schema = getattr(source, "schema", None)
    if schema is not None:
        return pa.schema([schema.field(c) for c in columns]).empty_table()
    return pa.table({c: pa.array([], pa.null()) for c in columns})


# -- indexes ------------------------------------------------------------------------------------

class ValueIndex:
    """``value -> IdSet`` of one column: the ids holding each value. For columns of few values
    (a reason, a role, a set, a flag): ``col == v`` / ``col.isin(...)`` / a bool column become
    bitset unions, no rows read. Built by one scan of the key and the column."""

    __slots__ = ("column", "sets", "nulls")

    def __init__(self, column: str, sets: Mapping[Any, IdSet], nulls: IdSet | None = None):
        self.column, self.sets, self.nulls = column, dict(sets), nulls or IdSet()

    @classmethod
    def build(cls, tables: Iterable[pa.Table], column: str, *, key: str = "id",
              max_values: int = 4096) -> "ValueIndex":
        """From a stream of tables holding ``key`` and ``column``. ponytail: ids gathered per value
        then one IdSet each; a column past ``max_values`` distinct values is no index (ValueError)."""
        parts: dict[Any, list] = {}
        for table in tables:
            if not table.num_rows:
                continue
            ids, values = table[key].combine_chunks(), table[column].combine_chunks()
            grouped = pa.table({"k": ids, "v": values}).group_by("v", use_threads=False).aggregate([("k", "list")])
            for value, members in zip(grouped["v"].to_pylist(), grouped["k_list"]):
                parts.setdefault(value, []).append(members.values.to_numpy())
                if len(parts) > max_values:
                    raise ValueError(f"column {column!r} has more than {max_values} values")
        nulls = parts.pop(None, None)
        sets = {v: IdSet.from_ids(np.concatenate(a)) for v, a in parts.items()}
        return cls(column, sets, IdSet.from_ids(np.concatenate(nulls)) if nulls else IdSet())

    def ids(self, value: Any) -> IdSet:
        return self.sets.get(value, IdSet()) if value is not None else IdSet()

    def isin(self, values: Iterable[Any]) -> IdSet:
        out = IdSet()
        for value in set(values):
            out = out | self.ids(value)
        return out

    def counts(self) -> dict[Any, int]:
        return {value: len(ids) for value, ids in self.sets.items()}

    def answer(self, expr: Expr) -> IdSet | None:
        """The ids where ``expr`` is true when this index alone decides it, else None:
        ``col == v``, ``col.isin(...)``, ``col.is_null()``, ``col.is_valid()``, a bool ``col``
        and ``~col`` / ``col == False``, ``&`` / ``|`` of those."""
        op, args = expr.op, expr.args
        mine = lambda e: e.op == "col" and e.args[0] == self.column  # noqa: E731
        if mine(expr):
            return self.ids(True)
        if op == "not" and mine(args[0]):
            return self.ids(False)
        if op == "==" and mine(args[0]) and args[1].op == "lit":
            return self.ids(args[1].args[0])
        if op == "isin" and mine(args[0]):
            return self.isin(args[1])
        if op == "is_null" and mine(args[0]):
            return self.nulls
        if op == "is_valid" and mine(args[0]):
            return self.isin(self.sets)
        if op in ("and", "or"):
            sides = [self.answer(a) for a in args]
            if any(side is None for side in sides):
                return None
            return sides[0] & sides[1] if op == "and" else sides[0] | sides[1]
        return None


class SortedIndex:
    """One numeric column sorted, with the id of each value: ranges (``lo <= col <= hi``) and the
    first ``n`` ids by the column, without reading the rows. Nulls are not held."""

    __slots__ = ("column", "values", "ids")

    def __init__(self, column: str, values: np.ndarray, ids: np.ndarray):
        self.column, self.values, self.ids = column, values, ids

    @classmethod
    def build(cls, tables: Iterable[pa.Table], column: str, *, key: str = "id") -> "SortedIndex":
        values, ids = [], []
        for table in tables:
            valid = pc.is_valid(table[column])
            values.append(table[column].filter(valid).to_numpy())
            ids.append(table[key].filter(valid).to_numpy())
        values = np.concatenate(values) if values else np.zeros(0)
        ids = np.concatenate(ids).astype(np.int64) if ids else np.zeros(0, np.int64)
        order = np.lexsort((ids, values))  # by value, ties by id
        return cls(column, values[order], ids[order])

    def __len__(self) -> int:
        return len(self.values)

    def range(self, lo: Any = None, hi: Any = None, *, lo_inclusive: bool = True,
              hi_inclusive: bool = True) -> IdSet:
        a = 0 if lo is None else int(np.searchsorted(self.values, lo, "left" if lo_inclusive else "right"))
        b = len(self.values) if hi is None else int(np.searchsorted(self.values, hi, "right" if hi_inclusive else "left"))
        return IdSet.from_ids(self.ids[a:b]) if b > a else IdSet()

    def first(self, n: int, *, descending: bool = False, within: IdSet | None = None) -> np.ndarray:
        """The ids of the ``n`` lowest values (highest when ``descending``), ties by id ascending,
        among ``within`` when given."""
        if descending:  # highest value first, and ids ascending within a value
            ids = self.ids[::-1][_desc_ties(self.values[::-1])]
        else:
            ids = self.ids
        if within is not None:
            ids = ids[within.contains(ids)]
        return ids[:max(0, int(n))]

    def answer(self, expr: Expr) -> IdSet | None:
        """The ids where a comparison of this column with a literal (or ``&`` of two) is true;
        None when this index does not decide it."""
        op, args = expr.op, expr.args
        if op == "and":
            sides = [self.answer(a) for a in args]
            return None if any(s is None for s in sides) else sides[0] & sides[1]
        if op == "isin" and args[0].op == "col" and args[0].args[0] == self.column:
            wanted = np.unique(np.asarray([v for v in args[1] if v is not None]))
            if not len(wanted):
                return IdSet()
            a = np.searchsorted(self.values, wanted, "left")
            b = np.searchsorted(self.values, wanted, "right")
            hit = b > a
            if not hit.any():
                return IdSet()
            a, n = a[hit], (b - a)[hit]  # one run [a, a + n) of the sorted ids per value found
            pos = np.repeat(a, n) + np.arange(int(n.sum())) - np.repeat(np.cumsum(n) - n, n)
            return IdSet.from_ids(np.sort(self.ids[pos]))
        if op not in _COMPARE or op == "!=" or len(args) != 2:
            return None
        a, b = args
        if a.op == "lit" and b.op == "col":
            a, b, op = b, a, {"<": ">", "<=": ">=", ">": "<", ">=": "<="}.get(op, op)
        if a.op != "col" or a.args[0] != self.column or b.op != "lit" or b.args[0] is None:
            return None
        v = b.args[0]
        return {"<": lambda: self.range(hi=v, hi_inclusive=False), "<=": lambda: self.range(hi=v),
                ">": lambda: self.range(lo=v, lo_inclusive=False), ">=": lambda: self.range(lo=v),
                "==": lambda: self.range(v, v)}[op]()


def _desc_ties(values_desc: np.ndarray) -> np.ndarray:
    """Positions of a descending array reordered so equal values keep ascending ids: the reversed
    array holds each block of ties in descending id order; reverse each block."""
    n = len(values_desc)
    if not n:
        return np.zeros(0, np.int64)
    starts = np.flatnonzero(np.r_[True, values_desc[1:] != values_desc[:-1]])
    ends = np.r_[starts[1:], n]
    block = np.repeat(np.arange(len(starts)), ends - starts)
    pos = np.arange(n)
    return (ends[block] - 1 - (pos - starts[block])).astype(np.int64)
