"""Arrow table plans over an application's declared table sources."""
from __future__ import annotations

import pickle
import threading
from collections import OrderedDict
from typing import Any, Iterable, Mapping

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from ms_flow import table as table_protocol
from ms_flow.core.database import resolve_project_store


# What was worked out of a project's tables and still holds: (project db, what) -> (its
# `change_stamp`, the value), the last used last.
_KEPT: "OrderedDict[tuple, tuple[Any, Any]]" = OrderedDict()
_KEPT_BYTES = 128 << 20
_KEPT_LOCK = threading.Lock()
_BUILDING: dict[tuple, threading.Lock] = {}


def cached_read(project_db, what: tuple, build):
    """``build()`` (an array or a table), kept until anything is written to the project."""
    store = resolve_project_store(project_db)
    if (stamp := store.change_stamp()) is None:  # inside a publication
        return build()
    key = (str(store.db_path), *what)
    with _KEPT_LOCK:
        building = _BUILDING.setdefault(key, threading.Lock())
    with building:  # one build per key: readers asking at once wait for it
        with _KEPT_LOCK:
            if (hit := _KEPT.get(key)) is not None and hit[0] == stamp:
                _KEPT.move_to_end(key)
                return hit[1]
        value = build()
    with _KEPT_LOCK:
        _BUILDING.pop(key, None)
        _KEPT[key] = stamp, value
        _KEPT.move_to_end(key)
        while sum(kept.nbytes for _stamp, kept in _KEPT.values()) > _KEPT_BYTES:
            _KEPT.popitem(last=False)
    return value


def kept(project_db, what: tuple):
    """What `cached_read` keeps under ``what`` and still holds, or None: nothing is built."""
    store = resolve_project_store(project_db)
    if (stamp := store.change_stamp()) is None:
        return None
    with _KEPT_LOCK:
        hit = _KEPT.get((str(store.db_path), *what))
    return hit[1] if hit is not None and hit[0] == stamp else None


KEY = "id"


def _reads(expr) -> frozenset[str]:
    return frozenset((expr,)) if isinstance(expr, str) else expr.columns


def _and_terms(expr) -> list:
    if expr is None:
        return []
    return [t for a in expr.args for t in _and_terms(a)] if expr.op == "and" else [expr]


def _walk(expr):
    yield expr
    for arg in expr.args:
        if isinstance(arg, table_protocol.Expr):
            yield from _walk(arg)


class _TablePlan:
    def __init__(self, load, *, by_id, lookup, narrow=(), table=None):
        self.load = load
        self.by_id = by_id
        self.lookup = lookup or self._load_lookup
        self.narrow = frozenset(narrow)
        # (project_db, name) -> the keyed `Table` that `load` reads for ``name``, or None: its
        # order indexes answer the ids of a filter and order, kept up to date across writes.
        self.table = table

    def _load_lookup(self, project_db, name, columns, keys, base):
        return self.load(project_db, name, columns)

    def _lookups(self, project_db, exprs, base: pa.Table) -> dict[str, pa.Table]:
        """Load the tables referenced by lookup expressions."""
        wanted: dict[str, set[str]] = {}
        keys: dict[str, list] = {}
        for expr in exprs:
            for node in _walk(expr):
                if node.op == "lookup":
                    name, key_col, value_col = node.args[1:]
                    wanted.setdefault(name, set()).update((key_col, value_col))
                    keys.setdefault(name, []).append(node.args[0])
        return {name: self.lookup(project_db, name, columns, keys[name], base)
                for name, columns in wanted.items()}

    def count(self, project_db, table: str, where=None, columns: Iterable[str] = ()) -> int:
        if self.by_id(table):
            return len(self._ids(project_db, table, where))
        return self.frame(project_db, table, where, need=columns)[0].num_rows

    def frame(self, project_db, table, where=None, order=(), need: Iterable[str] | None = None):
        """``table`` filtered by ``where`` (an ``Expr``) and the lookup tables it and ``order`` read.
        ``need``: only ``id``, these columns and what ``where`` and ``order`` read; None: every stored
        column unless the source opts into narrow reads."""
        exprs = [e for e in (where, *(e for e, _ in order)) if e is not None]
        columns = set(need or ()).union(*(e.columns for e in exprs))
        base = self.load(project_db, table, {"id", *columns} if need is not None or table in self.narrow else None)
        lookups = self._lookups(project_db, exprs, base)
        if where is not None and base.num_rows:
            base = base.filter(where.mask(base, lookups))
        return base, lookups

    def scan(self, project_db, tables, columns, *, where=None):
        """Filter and project an iterable of Arrow tables without combining its batches."""
        for table in tables:
            if where is not None and table.num_rows:
                lookups = self._lookups(project_db, (where,), table)
                table = table.filter(where.mask(table, lookups))
            if table.num_rows:
                yield table.select(columns)

    def _ids(self, project_db, table: str, where=None, order=(), n: int | None = None, *,
             indexed: bool = True) -> np.ndarray:
        """The ids of the rows of ``table`` where ``where`` holds, by ``order``: what the count of a
        table view and every page of it share. ``n``: at least the first ``n`` of them, without
        sorting the rest (a page near the top after each write, at millions of rows).
        ``indexed=False``: no order index (a one-off filter, as a keyset jump's)."""
        if indexed and (found := self._indexed_ids(project_db, table, where, order, n)) is not None:
            return found
        what = (self, table, pickle.dumps((where, tuple(order))))
        if n is not None and order:
            if (full := kept(project_db, what)) is not None:
                return full
            # Pages ask for growing n: one partial order serves every page up to a power of two.
            n = 1 << max(10, int(n - 1).bit_length())
            what = (*what, n)

        def build():
            frame, lookups = self.frame(project_db, table, where, order, need=())
            ids = frame["id"].to_numpy()
            return ids[table_protocol.sort_indices(frame, order, lookups, n).to_numpy()] if order and len(ids) else ids

        return cached_read(project_db, what, build)

    def _indexed_ids(self, project_db, table: str, where, order, n: int | None) -> np.ndarray | None:
        """`_ids` from the keyed table's order index: the terms of ``where`` on its own columns
        and the whole ``order`` go into the index; the others (they look values up in other
        tables) are tested on the carried columns of as many of the first ids as a page needs.
        None when there is no keyed table or the index cannot take the order."""
        from ms_flow.core.data.orders import Unsupported

        source = self.table(project_db, table) if self.table is not None else None
        if source is None or getattr(source, "ordered", None) is None:
            return None
        names = set(source.schema.names)
        if any(_reads(e) - names or not isinstance(e, str) and e.tables for e, _ in order):
            return None
        own, rest = [], []
        for term in _and_terms(where):
            (rest if term.tables else own).append(term)
        carry = sorted(set().union(*(t.columns for t in rest)))
        if set().union(*(t.columns for t in own)) - names or set(carry) - names:
            return None
        try:
            index = source.ordered(order, table_protocol.all_of(own) if own else None, carry)
        except Unsupported:
            return None
        if not rest:
            return index.ids(n)
        test = table_protocol.all_of(rest)

        def passing(stop: int) -> np.ndarray:
            carried = index.carried(stop).append_column(KEY, pa.array(index.ids(stop)))
            keep = pc.fill_null(test.mask(carried, self._lookups(project_db, (test,), carried)), False)
            return keep.to_numpy(zero_copy_only=False)

        what = (self, table, pickle.dumps((where, tuple(order))), "indexed")
        if (bits := kept(project_db, what)) is None:
            stop = len(index) if n is None else max(4 * int(n), 4096)
            while stop < len(index):  # a page: the first ids until ``n`` of them pass
                if int((keep := passing(stop)).sum()) >= n:
                    return index.ids(stop)[keep]
                stop *= 4
            # Every id tested: kept as one bit per index position (a count, deep pages and
            # readers asking at once share it until the next write).
            bits = cached_read(project_db, what, lambda: np.packbits(passing(len(index))))
        stop = len(index)
        if n is not None:  # a page: only the positions up to its last id
            stop = min(stop, 8 * (int(np.searchsorted(np.cumsum(np.bitwise_count(bits), dtype=np.int64), n)) + 1))
        return index.ids(stop)[np.unpackbits(bits, count=stop).view(bool)]

    def rows(self, project_db, table: str, *, where=None, order=(), pk: str | None = None,
             columns: Mapping[str, Any] | None = None, offset: int = 0, limit: int | None = None,
             after=None, after_id: int | None = None, ids_only: bool = False) -> list:
        """The rows of ``table`` matching ``where`` (an ``Expr``), sorted by ``order`` (``(Expr,
        direction)`` pairs), from ``offset``, or the one after row ``after_id`` (``after``, an ``Expr``,
        tells where to go on when that row is gone), at most ``limit``: every stored column plus each of
        ``columns`` (``{name: Expr}``) evaluated on the page only. ``ids_only``: the page's ``pk``
        values, no row read."""
        if self.by_id(table) and not (ids_only and pk != "id"):
            near_top = None if after is not None or limit is None else int(offset) + int(limit)
            ids = self._ids(project_db, table, where, order, near_top)
            if after is not None:
                at = np.flatnonzero(ids == after_id) if after_id is not None else ()
                if len(at):
                    offset = int(at[0]) + 1
                else:
                    left = np.isin(ids, self._ids(project_db, table, after if where is None else where & after,
                                                  indexed=False))
                    offset = int(np.argmax(left)) if left.any() else len(ids)
            ids = ids[int(offset):None if limit is None else int(offset) + int(limit)]
            if ids_only:
                return ids.tolist()
            page = self.load(project_db, table, None, ids=ids.tolist())
            if len(ids):
                at = pc.index_in(pa.array(ids), value_set=page["id"])
                page = page.take(at.drop_null())
            return self.columns(project_db, page, columns).to_pylist()
        need = None
        if ids_only:
            need = set(after.columns if after is not None else ())
            if pk:
                need.add(pk)
        frame, lookups = self.frame(project_db, table, where, order, need)
        if order and frame.num_rows:
            near_top = None if after is not None or limit is None else int(offset) + int(limit)
            frame = frame.take(table_protocol.sort_indices(frame, order, lookups, near_top))
        if after is not None:
            hits = np.flatnonzero(after.mask(frame, lookups).to_numpy(zero_copy_only=False))
            offset = int(hits[0]) if len(hits) else frame.num_rows
        page = frame.slice(int(offset), limit)
        if ids_only:
            return page[pk].to_pylist()
        return self.columns(project_db, page, columns).to_pylist()

    def columns(self, project_db, page: pa.Table, columns: Mapping[str, Any] | None) -> pa.Table:
        """``page`` with each of ``columns`` (``{name: Expr}``) evaluated on it, looking up what they read."""
        columns = dict(columns or {})
        if columns and page.num_rows:
            page_lookups = self._lookups(project_db, columns.values(), page)
            values = {name: expr.evaluate(page, page_lookups) for name, expr in columns.items()}
            for name, value in values.items():  # a column may show something else under a stored name
                value = pa.repeat(value, page.num_rows) if isinstance(value, pa.Scalar) else value
                at = page.schema.get_field_index(name)
                page = page.set_column(at, name, value) if at >= 0 else page.append_column(name, value)
        return page
