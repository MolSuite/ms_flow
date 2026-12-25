"""`Table`: the one data table of ms_flow. The app declares its groups, natural key and indexes;
Arrow goes in (`upsert`), Arrow comes out (`scan`), ids come back as `IdSet`.

A thin layer over `GroupedTable` (appends, groups, repack, places). What it adds: ids resolved
from a natural key, columns held in memory (`read`), and indexes (`"value"`: a bitset per value, for flags and small enums;
`"sorted"`: a column sorted with its ids, for ranges and ORDER BY ... LIMIT) kept as sidecar files
and brought up to date from the writes since, so a read after a write does not rebuild them.
"""
from __future__ import annotations

import hashlib
import json
import os
import pickle
import threading
import time
from collections import OrderedDict
from functools import partial
from pathlib import Path
from typing import Any, Iterator, Mapping, Sequence

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from ms_flow.core.data import catalog, container
from ms_flow.core.data.versioned import _TableFile, _VersionedTable, merge_files, part_writer, write_batches, write_part
from ms_flow.core.data.plan import _TablePlan, cached_read
from ms_flow.core.data.snapshots import _Snapshots, stage_snapshot
from ms_flow.core.data.sql_table import STORAGE_MODES, StorageMode, _SQLiteTable, open_sql_table
from ms_flow.core.data.groups import DOMAIN, KEY, SPAN, GroupedTable, _root
from ms_flow.core.data.held import ram
from ms_flow.core.data.idset import IdSet
from ms_flow.core.data.orders import OrderIndex
from ms_flow.table import Expr, Order, SortedIndex, ValueIndex, all_of, sort_indices
from ms_flow.table import top as _top

KINDS = {"value": ValueIndex, "sorted": SortedIndex}
_LOADED: dict[tuple, tuple] = {}  # (root, table, column) -> (version json, index): one per process
_LOCK = threading.Lock()

ORDER_FILES = 16  # per table on disk, the least recently written go
_ORDERS: "OrderedDict[tuple, _Order]" = OrderedDict()  # (root, table, spec digest) -> its state
_ORDER_LOCKS: dict[tuple, threading.Lock] = {}
_HELD: "OrderedDict[tuple[str, str], tuple[tuple, pa.Table]]" = OrderedDict()  # (root, table) -> (version, id + columns)


def _hold(slot: tuple[str, str], version: tuple, table: pa.Table) -> None:
    """Hold a table's columns, counted by `ram`; more than its limit is not kept."""
    fits = table.nbytes <= ram.limit
    with _LOCK:
        _HELD.pop(slot, None)
        if fits:
            _HELD[slot] = (version, table)
    if fits:
        ram.keep(("table", *slot), table.nbytes, partial(_let_go, _HELD, slot))
    else:
        ram.forget(("table", *slot))


def _let_go(held: OrderedDict, slot: tuple) -> None:
    with _LOCK:
        held.pop(slot, None)


def _aligned(ids: np.ndarray, table: pa.Table) -> pa.Table:
    """``table``'s rows (sorted ids) for exactly ``ids``, null where it has none."""
    have = table[KEY].to_numpy()
    if np.array_equal(have, ids):
        return table
    at = np.searchsorted(have, ids)
    found = at < len(have)
    found[found] = have[at[found]] == ids[found]
    if not len(have):
        return pa.table([pa.array(ids, pa.int64()), *(pa.nulls(len(ids), f.type) for f in list(table.schema)[1:])],
                        schema=table.schema)
    rows = table.take(pa.array(np.where(found, at, 0), mask=~found))
    return rows.set_column(0, table.schema.field(0), pa.array(ids, pa.int64()))


def _terms(expr: Expr | None) -> list[Expr]:
    if expr is None:
        return []
    return [t for a in expr.args for t in _terms(a)] if expr.op == "and" else [expr]


class Table:
    """A declared table: ``groups`` ({group: schema}, columns written together), an int64 ``id``,
    an optional natural ``key`` (columns whose values name a row: `upsert` finds its id, or
    allocates one), and ``indexes`` ({column: "value" | "sorted"})."""

    def __init__(self, project, name: str, groups: Mapping[str, pa.Schema | Sequence[pa.Field]], *,
                 key: Sequence[str] = (), indexes: Mapping[str, str] | None = None, folder: str | None = None,
                 join_after: int | None = None):
        self.store = GroupedTable(project, name, groups, folder=folder, join_after=join_after)
        self.db, self.name, self.key = self.store.db, self.store.name, tuple(key)
        self.indexes = dict(indexes or {})
        for name_ in (*self.key, *self.indexes):
            if name_ not in self.store.group_of:
                raise ValueError(f"{name_!r} is not a column of {self.name}")
        for name_, kind in self.indexes.items():
            if kind not in KINDS:
                raise ValueError(f"index of {name_!r}: {kind!r} is not one of {sorted(KINDS)}")

    @classmethod
    def declare(cls, project, name, groups, *, mode: StorageMode = "strata", key=(), indexes=None, folder=None,
                join_after=None):
        """Declare an Arrow table on Strata, SQLite, or SQLite with binary columns in volumes."""
        if mode == "strata":
            return cls(project, name, groups, key=key, indexes=indexes, folder=folder, join_after=join_after)
        if mode not in STORAGE_MODES:
            raise ValueError(f"unsupported storage mode {mode!r}; expected one of {STORAGE_MODES}")
        if folder is not None:
            raise ValueError("folder is only used by Strata tables")
        if join_after is not None:
            raise ValueError("join_after is only used by Strata tables")
        layout = GroupedTable(project, name, groups)
        return _SQLiteTable(layout.db, layout.name, layout.schema, mode=mode, key=key, indexes=indexes)._declare()

    @staticmethod
    def grouped(project, name, groups, *, folder=None, span=SPAN, join_after=None):
        """Open a Strata table for explicit writes to its declared column groups. ``join_after``:
        join an id range spread over more shards than this while it is written."""
        return GroupedTable(project, name, groups, folder=folder, span=span, join_after=join_after)

    @staticmethod
    def versioned(project, name):
        """Open a versioned table of immutable Arrow shards."""
        return _VersionedTable(project, name)

    @staticmethod
    def file(path, *, sidecar=None):
        """Open an indexed Arrow part or a committed table file."""
        return _TableFile(path, sidecar)

    @staticmethod
    def names(project):
        """Names of the keyed tables with committed storage in the project."""
        from ms_flow.core.database import resolve_project_store

        with resolve_project_store(project).engine.connect() as conn:
            rows = conn.exec_driver_sql(
                "SELECT name, domain FROM ms_collections WHERE domain IN (?, 'table')", (DOMAIN,)
            ).all()
        return sorted({name.split(":", 1)[0] if domain == DOMAIN else name for name, domain in rows})

    @staticmethod
    def snapshots(project, *, key_prefix, role_prefix):
        """Open named versioned snapshots in the given namespace."""
        return _Snapshots(project, key_prefix=key_prefix, role_prefix=role_prefix)

    @staticmethod
    def query_plan(load, *, by_id, lookup=None, narrow=(), table=None):
        """Build Arrow query plans over an application's table loader. ``table(project_db, name)``:
        the keyed `Table` behind ``name`` (or None), whose order indexes then answer its pages."""
        return _TablePlan(load, by_id=by_id, lookup=lookup, narrow=narrow, table=table)

    cached_read = staticmethod(cached_read)
    stage_snapshot = staticmethod(stage_snapshot)
    part_writer = staticmethod(part_writer)
    write_part = staticmethod(write_part)
    write_batches = staticmethod(write_batches)
    part_receipt = staticmethod(catalog.file_row)
    merge_files = staticmethod(merge_files)

    @property
    def schema(self) -> pa.Schema:
        return self.store.schema

    # -- writes --------------------------------------------------------------------------------

    def upsert(self, data: pa.Table | pa.RecordBatch, *, segment: str = "") -> np.ndarray:
        """Write ``data``'s columns (any subset; the others keep their values). A row names its id
        in ``id``; one that does not (no such column, or null) is found by the natural key, and is
        a new row when the key is unknown, has a null, or the table has none. Returns the ids, in order."""
        table = pa.table(data) if isinstance(data, pa.RecordBatch) else data
        if not table.num_rows:
            return np.zeros(0, np.int64)
        given = KEY in table.column_names
        ids = (table[KEY].cast(pa.int64()).fill_null(-1).to_numpy().copy() if given
               else np.full(table.num_rows, -1, np.int64))
        new = ids < 0
        if segment and (self.key or not new.all() or set(table.column_names) - {KEY} != set(self.schema.names) - {KEY}):
            raise ValueError("a segment requires complete rows and newly allocated IDs")
        if new.any() and self.key:
            self.store.flush()  # keys held in a buffered write must be seen
            self._held(self.key)  # kept: the read below is inside the publication, which keeps nothing
        with self.db.publish():  # every group or none; a key is looked up and written under one lock
            if new.any():
                ids[new] = self._resolve(table if new.all() else table.filter(pa.array(new)))
                column = pa.array(ids, pa.int64())
                table = table.set_column(table.column_names.index(KEY), KEY, column) if given else table.append_column(KEY, column)
            for group, schema in self.store.groups.items():
                names = [n for n in table.column_names if n in schema.names]
                if names:
                    self.store.write(group, table.select([KEY, *names]), segment=segment)
        return ids

    def _resolve(self, table: pa.Table) -> np.ndarray:
        """The id of each row's key: the stored one, or new ones (one per distinct new key)."""
        from ms_flow.strata import allocate

        n = table.num_rows
        if not self.key:
            return np.arange(n, dtype=np.int64) + allocate(self.db, n)
        if missing := [k for k in self.key if k not in table.column_names]:
            raise ValueError(f"{self.name}: the key columns {missing} are missing")
        rows = table.select(list(self.key)).append_column("__row", pa.array(np.arange(n)))
        rows = rows.cast(pa.schema([*(self.schema.field(k) for k in self.key), rows.schema.field("__row")]))
        known = self._held(self.key)
        for name in self.key:  # only the rows that can match go into the join
            known = known.filter(pc.is_in(known[name], value_set=pc.unique(rows[name])))
        found = rows.join(known.select([*self.key, KEY]), list(self.key), join_type="left outer", use_threads=False)
        ids = np.full(n, -1, np.int64)
        ids[found["__row"].to_numpy()] = found[KEY].fill_null(-1).to_numpy()
        new = ids < 0
        whole = np.ones(n, bool)  # a null in the key: no other row is the same one
        for name in self.key:
            whole &= pc.is_valid(rows[name]).to_numpy()
        if (shared := new & whole).any():
            fresh = rows.filter(pa.array(shared)).group_by(list(self.key), use_threads=False).aggregate([("__row", "list")])
            sizes = pc.list_value_length(fresh["__row_list"]).to_numpy()
            ids[pc.list_flatten(fresh["__row_list"]).to_numpy()] = np.repeat(
                np.arange(fresh.num_rows) + allocate(self.db, fresh.num_rows), sizes)
        if (alone := new & ~whole).any():
            ids[alone] = np.arange(int(alone.sum())) + allocate(self.db, int(alone.sum()))
        return ids

    def delete(self, ids: IdSet | Sequence[int] | Expr) -> int:
        """Delete rows by id, or those ``where`` (an Expr) holds. How many there were."""
        self.store.flush()
        if not isinstance(ids, (Expr, IdSet)):
            ids = IdSet.from_ids(np.asarray(list(ids), dtype=np.int64))
        return self.store.delete(self.ids(ids) if isinstance(ids, Expr) else ids & self.store.ids())

    # -- indexes -------------------------------------------------------------------------------

    def _sidecar(self, column: str) -> Path:
        return _root(self.db) / self.store.folder / "indexes" / f"{column}.arrow"

    def index(self, column: str):
        """``column``'s declared index, up to date: loaded from its sidecar, patched with the
        writes since its version, rebuilt (and saved) after a repack."""
        version = self.store.version()
        tag = json.dumps(version)
        slot = (str(_root(self.db)), self.name, column)
        with _LOCK:
            hit = _LOADED.get(slot)
        if hit is None:
            hit = _read(self._sidecar(column), column, self.indexes[column])
        if hit is not None and hit[0] == tag:
            index = hit[1]
        else:
            changed = None if hit is None else self.store.written_since(_untag(hit[0]), [column], deletes=True)
            if changed is None:
                index = KINDS[self.indexes[column]].build(self.store.batches([column]), column)
            else:
                index = _patch(hit[1], changed | self.store.deleted(), self.store.batches([column], ids=changed))
            if self.db.publication is None:  # a version seen inside one may still roll back
                _write(self._sidecar(column), tag, index)
        if self.db.publication is None:
            with _LOCK:
                _LOADED[slot] = (tag, index)
        return index

    def _narrow(self, where: Expr | None, ids: IdSet | None) -> tuple[IdSet | None, Expr | None]:
        """``where``'s terms the indexes decide, as ids; the rest stays an expression."""
        rest = []
        for term in _terms(where):
            answer = None
            for column in term.columns & set(self.indexes):
                if len(term.columns) == 1 and (answer := self.index(column).answer(term)) is not None:
                    break
            if answer is None:
                rest.append(term)
            else:
                ids = answer if ids is None else ids & answer
        return ids, all_of(rest) if rest else None

    # -- order indexes -------------------------------------------------------------------------

    def ordered(self, order: Order, where: Expr | None = None, carry: Sequence[str] = ()) -> OrderIndex:
        """The ids where ``where`` holds by ``order`` (then id), with ``carry`` alongside: kept per
        process and in a file of the table's (one per filter and order), brought up to date with
        the rows written since by a binary search per row, built again only after a repack or a
        write too big to merge. ``where``, ``order`` and ``carry`` read this table's columns only.
        Raises `orders.Unsupported` for an order key that is not a number, a bool or a time."""
        spec = pickle.dumps((where, [(e, d) for e, d in order], list(carry)))
        digest = hashlib.sha1(spec).hexdigest()[:24]
        slot = (str(_root(self.db)), self.name, digest)
        columns = sorted({KEY, *(where.columns if where is not None else ()), *carry,
                          *(n for e, _ in order for n in ([e] if isinstance(e, str) else e.columns))})
        with _LOCK:
            lock = _ORDER_LOCKS.setdefault(slot, threading.Lock())
        with lock:  # one build or patch of an index at a time; the others wait for it
            version = self.store.version()
            tag = json.dumps(version)
            with _LOCK:
                held = _ORDERS.get(slot)
            ram.touch(("order", *slot))
            if held is None:
                held = _Order.load(self._order_file(digest), spec)
            if held is not None and held.tag == tag:
                return held.index
            index = None
            if held is not None:
                before = _untag(held.tag)
                changed = self.store.written_since(before, columns, deletes=True)
                if changed is not None:
                    dead = changed | self.store.deleted() if before[-1] != version[-1] else changed
                    fresh = changed & self.store.ids()
                    batches = self.store.batches(columns, ids=fresh) if fresh else ()
                    index = held.index.patched(dead, batches, where, order, carry)
            if index is None:
                index = OrderIndex.build(self.store.batches(columns), where, order, carry)
            if self.db.publication is not None:  # a version seen inside one may still roll back
                return index
            held = _Order(tag, index, spec, held)
            held.save(self._order_file(digest))
            with _LOCK:
                _ORDERS[slot] = held
            # Whatever its size: it is the view on screen.
            ram.keep(("order", *slot), index.nbytes, partial(_let_go, _ORDERS, slot))
            return index

    def _order_file(self, digest: str) -> Path:
        return _root(self.db) / self.store.folder / "indexes" / "orders" / f"{digest}.arrow"

    def _orders_held(self) -> list[tuple[str, "_Order"]]:
        root = str(_root(self.db))
        with _LOCK:
            return [(slot[2], held) for slot, held in _ORDERS.items() if slot[:2] == (root, self.name)]

    # -- reads ---------------------------------------------------------------------------------

    def _held(self, columns: Sequence[str]) -> pa.Table:
        """``id`` and (at least) ``columns`` of every live row, in id order, from memory: kept per
        process, patched with the writes since, a column read the first time it is asked for."""
        slot = (str(_root(self.db)), self.name)
        with _LOCK:
            hit = _HELD.get(slot)
        ram.touch(("table", *slot))
        for _ in range(3):  # a write landing between two reads: again, so every column is of one version
            version = self.store.version()
            if hit is None or hit[0] != version:
                hit = (version, self._patched(hit))
            elif set(columns) <= set(hit[1].column_names):
                return hit[1]
            table = hit[1]
            if more := [n for n in dict.fromkeys(columns) if n not in table.column_names]:
                got = _aligned(table[KEY].to_numpy(), self.store.read(more))
                for name in more:
                    table = table.append_column(self.schema.field(name), got[name])
            hit = (version, table)
            if self.store.version() == version:
                break
        if self.db.publication is None:  # a version seen inside one may still roll back
            _hold(slot, *hit)
        return hit[1]

    def _warm(self, columns: Sequence[str]) -> bool:
        """Whether `_held` answers for little: the columns are there already, or the table is small."""
        with _LOCK:
            hit = _HELD.get((str(_root(self.db)), self.name))
        return (hit is not None and set(columns) <= set(hit[1].column_names)) or len(self.store.ids()) <= SPAN

    def _patched(self, hit: tuple[tuple, pa.Table] | None) -> pa.Table:
        changed = None if hit is None else self.store.written_since(hit[0], self.schema.names[1:], deletes=True)
        if changed is None:
            names = [] if hit is None else hit[1].column_names[1:]
            live = self.store.ids().ids()
            return _aligned(live, self.store.read(names)) if names else pa.table({KEY: pa.array(live, pa.int64())})
        old = hit[1]
        dead = changed | self.store.deleted()
        if dead:
            gone = dead.contains(old[KEY].to_numpy())
            old = old.filter(pa.array(~gone)) if gone.any() else old
        if not (fresh := changed & self.store.ids()):
            return old
        table = pa.concat_tables([old, _aligned(fresh.ids(), self.store.read(old.column_names[1:], ids=fresh))])
        ids = table[KEY].to_numpy()
        if (np.diff(ids) < 0).any():
            return table.take(pa.array(np.argsort(ids)))
        return table.combine_chunks() if table[KEY].num_chunks > 16 else table

    def read(self, columns: Sequence[str] | None = None, *, where: Expr | None = None,
             ids: IdSet | None = None) -> pa.Table:
        """`scan` as one table, for the columns that fit in memory: those of a whole read, of
        ``where`` and of a small table are held (`held.ram`, all tables together), so the next
        read costs no file; a narrow read of a big table reads only its rows."""
        names = [n for n in (self.schema.names[1:] if columns is None else columns) if n != KEY]
        ids, rest = self._narrow(where, ids)
        tested = sorted(rest.columns - {KEY}) if rest is not None else []
        if not ((ids is None and rest is None) or self._warm(names)):
            if rest is not None:
                held = self._held(tested)
                found = IdSet.from_ids(held.filter(rest.mask(held))[KEY].to_numpy())
                ids = found if ids is None else found & ids
            return self.store.read(names, ids=ids)
        held = self._held([*names, *tested])
        if ids is not None:
            held = held.filter(pa.array(ids.contains(held[KEY].to_numpy())))
        if rest is not None:
            held = held.filter(rest.mask(held))
        return held.select([KEY, *names])

    def _tables(self, columns: Sequence[str], where: Expr | None, ids: IdSet | None) -> Iterator[pa.Table]:
        ids, rest = self._narrow(where, ids)
        if ids is not None and not ids:
            return
        names = [n for n in columns if n != KEY]
        extra = sorted(rest.columns - {KEY, *names}) if rest is not None else []
        for table in self.store.batches([*names, *extra], ids=ids):
            if rest is not None:
                table = table.filter(rest.mask(table))
            if table.num_rows:
                yield table.select([KEY, *names]) if extra else table

    def scan(self, columns: Sequence[str] | None = None, *, where: Expr | None = None,
             ids: IdSet | None = None) -> pa.RecordBatchReader:
        """``id`` and ``columns`` (all by default) of the rows in ``ids`` where ``where`` holds,
        in id order, streamed a shard at a time."""
        names = [n for n in (self.schema.names[1:] if columns is None else columns) if n != KEY]
        schema = pa.schema([self.schema.field(KEY), *(self.schema.field(n) for n in names)])
        batches = (b for t in self._tables(names, where, ids) for b in t.to_batches())
        return pa.RecordBatchReader.from_batches(schema, batches)

    def ids(self, where: Expr | None = None, *, ids: IdSet | None = None) -> IdSet:
        """The live ids where ``where`` holds (all of them when None)."""
        found, rest = self._narrow(where, ids)
        if rest is None:
            live = self.store.ids()
            return live if found is None else found & live
        if self._warm(tested := sorted(rest.columns)):
            held = self._held([n for n in tested if n != KEY])
            out = IdSet.from_ids(held.filter(rest.mask(held))[KEY].to_numpy())
            return out if found is None else out & found
        out = IdSet()
        for table in self._tables([], where, ids):
            out = out | IdSet.from_ids(table[KEY].to_numpy())
        return out

    def count(self, where: Expr | None = None, *, ids: IdSet | None = None) -> int:
        return len(self.ids(where, ids=ids))

    def top(self, order: Order, n: int, columns: Sequence[str] | None = None, *,
            where: Expr | None = None, ids: IdSet | None = None) -> pa.Table:
        """The first ``n`` rows by ``order`` (``[(column, "ascending" | "descending"), ...]``).
        One column with a sorted index and a ``where`` the indexes decide: only those rows are read."""
        names = [n for n in (self.schema.names[1:] if columns is None else columns) if n != KEY]
        (first, direction), *more = order
        if not more and isinstance(first, str) and self.indexes.get(first) == "sorted":
            within, rest = self._narrow(where, ids)
            if rest is None:
                index = self.index(first)  # it holds live ids only
                wanted, values = _first(index, n, direction == "descending", within)
                # nulls are not in the index: they come last descending, first ascending (SQL)
                if len(wanted) == n and (direction == "descending" or len(index) == len(self.store.ids())):
                    if set(names) <= {first}:  # the index holds every column asked for
                        return pa.table({KEY: pa.array(wanted, pa.int64()),
                                         **({first: pa.array(values, self.schema.field(first).type)} if names else {})})
                    got = pa.concat_tables([*self.store.batches(list(dict.fromkeys([*names, first])), ids=IdSet.from_ids(wanted))])
                    got = got.take(sort_indices(got, [(first, direction), (KEY, "ascending")]))
                    return got.select([KEY, *names])
        extra = sorted({c for e, _ in order for c in ([e] if isinstance(e, str) else e.columns)} - {KEY, *names})
        best = _top(self._tables([*names, *extra], where, ids), order, n)
        if best is None:
            return self.schema.empty_table().select([KEY, *names])
        return best.select([KEY, *names])

    # -- the rest of GroupedTable --------------------------------------------------------------

    def buffered(self):
        """`GroupedTable.buffered`: many small upserts committed together."""
        return self.store.buffered()

    def flush(self) -> None:
        self.store.flush()

    def version(self) -> tuple:
        return self.store.version()

    def written_since(self, version: tuple, columns: Sequence[str]) -> IdSet | None:
        return self.store.written_since(version, columns)

    def places(self, column: str, ids: IdSet) -> dict[int, tuple[str, int, int]]:
        return self.store.places(column, ids)

    def repack(self, *, crowded: int | None = None) -> list[str]:
        """`GroupedTable.repack`; the indexes are brought up to date first and keep their
        content (a repack moves rows, it changes no value), tagged with the new version. The held
        columns stay too."""
        indexes = {column: self.index(column) for column in self.indexes}
        orders = [(digest, pickle.loads(held.spec)) for digest, held in self._orders_held()]
        orders = [(digest, self.ordered(order, where, carry)) for digest, (where, order, carry) in orders]
        slot = (str(_root(self.db)), self.name)
        with _LOCK:
            hit = _HELD.get(slot)
        held = self._held(hit[1].column_names[1:]) if hit is not None else None
        done = self.store.repack(crowded=crowded)
        if not done or self.db.publication is not None:
            return done
        version = self.store.version()
        tag = json.dumps(version)
        for column, index in indexes.items():
            _write(self._sidecar(column), tag, index)
            with _LOCK:
                _LOADED[(*slot, column)] = (tag, index)
        if held is not None:
            _hold(slot, version, held)
        for digest, index in orders:  # a repack moves rows, it changes no value
            with _LOCK:
                previous = _ORDERS.get((*slot, digest))
            if previous is not None:
                kept = _Order(tag, index, previous.spec, None)
                kept.save(self._order_file(digest), force=True)
                with _LOCK:
                    _ORDERS[(*slot, digest)] = kept
                ram.keep(("order", *slot, digest), index.nbytes, partial(_let_go, _ORDERS, (*slot, digest)))
        return done

    def tidy(self, shards: int = 8) -> list[str]:
        """For idle time: `repack` when an id range is spread over more than ``shards`` shards
        (they become one) or more than that hold rows no read can see.
        Tables with job segments fold only those segments. Returns the groups rewritten."""
        local = [group for group in self.store.groups if self.store.has_segments(group)]
        if local:
            return [group for group in local if self.store.compact_segments(group)]
        if self.store.crowding() > shards or any(self.store.deltas(g) > shards for g in self.store.groups):
            return self.repack(crowded=shards)
        return []


def open_table(project_db, name: str) -> Table | _SQLiteTable | None:
    """Open a declared SQLite table or a Strata table with committed groups."""
    import pyarrow.ipc as ipc

    from ms_flow.strata_layout import resolve_path

    prefix, marks = f"{name}:", ",".join("?" * len(catalog.LIVE))
    groups: dict[str, list[pa.Field]] = {}
    folder = None
    with project_db.engine.connect() as conn:
        found = conn.exec_driver_sql(
            "SELECT name, directory FROM ms_collections WHERE domain=? AND substr(name, 1, ?)=? ORDER BY id",
            (DOMAIN, len(prefix), prefix)).all()
        if not found:
            row = conn.exec_driver_sql(
                "SELECT mode, spec_json FROM ms_collections WHERE name=? AND domain='table'"
                " AND mode IN ('sqlite', 'sqlite+volumes')", (name,)
            ).mappings().first()
            return open_sql_table(project_db, name, row) if row is not None else None
    for role, directory in found:
        group, version = role[len(prefix):], catalog.active_version_id(project_db, role)
        if group.startswith("#") or version is None:
            continue
        with project_db.engine.connect() as conn:
            first = conn.exec_driver_sql(
                f"SELECT path FROM ms_containers WHERE role=? AND generation_id=? AND status IN ({marks})"
                " ORDER BY id LIMIT 1", (role, int(version), *catalog.LIVE)).first()
        if first is None:
            continue
        path = resolve_path(project_db, first[0])
        stored = ipc.read_schema(ipc.read_message(container.read_head(path, container.read_index(path)[0])))
        groups[group], folder = [f for f in stored if f.name != KEY], Path(directory).parent
    return Table(project_db, name, groups, folder=str(folder)) if groups else None


def tidy_tables(project_db, names: Sequence[str]) -> list[str]:
    """`Table.tidy` of each of ``names`` that holds something. Returns the tables rewritten."""
    tables = ((name, open_table(project_db, name)) for name in names)
    return [name for name, table in tables if isinstance(table, Table) and table.tidy()]


def tidy_groups(tables, *, min_deltas: int = 9) -> list[str]:
    """Fold grouped tables once a column group has enough published increments."""
    changed = []
    for table in tables:
        normal = []
        for group in table.groups:
            if table.has_segments(group):
                if table.compact_segments(group):
                    changed.append(f"{table.name}:{group}")
                continue
            while table.join_after is not None and table.join_crowded(group)[1]:
                pass  # ranges crowded before the table was declared to join them
            if table.deltas(group) >= min_deltas:
                normal.append(group)
        if normal:
            changed.extend(f"{table.name}:{group}" for group in table.repack(normal))
    return changed


def container_usage(project_db) -> tuple[int, int]:
    """Files and bytes occupied by Strata containers in a project."""
    from ms_flow.core.database import resolve_project_store

    root = Path(resolve_project_store(project_db).db_path).parent
    files = size = 0
    for path in root.rglob("*.arrows"):
        try:
            size += path.stat().st_size
        except FileNotFoundError:
            continue
        files += 1
    return files, size


def _first(index: SortedIndex, n: int, descending: bool, within: IdSet | None) -> tuple[np.ndarray, np.ndarray]:
    """Ids and values of the ``n`` first of ``index`` (ties by id ascending), among ``within``."""
    values, ids = index.values, index.ids
    if within is not None:
        keep = within.contains(ids)
        values, ids = values[keep], ids[keep]
    n = max(0, min(int(n), len(ids)))
    if not descending or not n:
        return ids[:n], values[:n]
    lo = int(np.searchsorted(values, values[len(values) - n], "left"))  # the tail and its boundary ties
    order = np.lexsort((ids[lo:], -values[lo:]))[:n]
    return ids[lo:][order], values[lo:][order]


class _Order:
    """An order index held: its version ``tag``, its ``spec`` (what made it) and what of it is
    in its files: the base (``saved_base``, of version ``saved_tag``), rewritten now and then, and
    the changes since it, a small file written at most every second."""

    def __init__(self, tag: str, index: OrderIndex, spec: bytes, before: "_Order | None"):
        self.tag, self.index, self.spec = tag, index, spec
        self.saved_tag, self.saved_base, self.saved_at, self.save_cost, self.changes_at = (
            (before.saved_tag, before.saved_base, before.saved_at, before.save_cost, before.changes_at)
            if before is not None else (None, None, 0.0, 0.0, 0.0))

    def save(self, path: Path, *, force: bool = False) -> None:
        """The changes since the base file when that file is still the base; else the whole
        index, now and then: a big index is not rewritten at every write (a process that starts
        again patches the files from their version)."""
        now = time.monotonic()
        changes = path.with_suffix(".changes")
        if self.saved_tag == self.tag:
            return
        if self.saved_base is not None and self.index._state[0] is self.saved_base:
            if force or now - self.changes_at >= 1.0:  # ponytail: at most every second
                self.index.write_changes(changes, {"version": self.tag, "base": self.saved_tag})
                self.changes_at = now
            return
        # ponytail: at most every 30 s (10x the write's own time when longer).
        if not force and self.saved_tag is not None and now - self.saved_at < max(30.0, 10 * self.save_cost):
            return
        self.index.write(path, {"version": self.tag, "spec": self.spec.hex()})  # merges the changes in
        changes.unlink(missing_ok=True)
        self.saved_tag, self.saved_base = self.tag, self.index._state[0]
        self.saved_at, self.save_cost = time.monotonic(), time.monotonic() - now
        files = sorted(path.parent.glob("*.arrow"), key=lambda p: p.stat().st_mtime)
        for old in files[:-ORDER_FILES]:
            old.unlink(missing_ok=True)
            old.with_suffix(".changes").unlink(missing_ok=True)

    @classmethod
    def load(cls, path: Path, spec: bytes) -> "_Order | None":
        found = OrderIndex.read(path)
        if found is None or found[0].get("spec") != spec.hex():
            return None
        meta, index = found
        held = cls(meta["version"], index, spec, None)
        held.saved_tag, held.saved_base, held.saved_at = held.tag, index._state[0], time.monotonic()
        changes = index.with_changes(path.with_suffix(".changes"))
        if changes is not None and changes[0].get("base") == held.tag:
            held.tag, held.index = changes[0]["version"], changes[1]
        return held


def _untag(tag: str) -> tuple:
    def tup(v):
        return tuple(tup(x) for x in v) if isinstance(v, list) else v
    return tup(json.loads(tag))


def _patch(index, dead: IdSet, tables) -> Any:
    """``index`` without ``dead`` (rewritten or deleted ids), plus the rows of ``tables``."""
    if isinstance(index, ValueIndex):
        new = ValueIndex.build(tables, index.column)
        sets = {v: s - dead for v, s in index.sets.items()}
        for v, s in new.sets.items():
            sets[v] = sets.get(v, IdSet()) | s
        return ValueIndex(index.column, {v: s for v, s in sets.items() if s}, (index.nulls - dead) | new.nulls)
    keep = ~dead.contains(index.ids)
    new = SortedIndex.build(tables, index.column)
    values = np.concatenate([index.values[keep], new.values])
    ids = np.concatenate([index.ids[keep], new.ids])
    order = np.lexsort((ids, values))
    return SortedIndex(index.column, values[order], ids[order])


def _write(path: Path, tag: str, index) -> None:
    """The index as one Arrow file, its version in the metadata; atomic, not synced (a lost
    sidecar is rebuilt)."""
    if isinstance(index, ValueIndex):
        values = [*index.sets, None]
        sets = [*index.sets.values(), index.nulls]
        table = pa.table({"value": pa.array([json.dumps(v) for v in values]),
                          "base": pa.array([s.base for s in sets], pa.int64()),
                          "bits": pa.array([s.bits.tobytes() for s in sets], pa.large_binary())})
    else:
        table = pa.table({"value": index.values, KEY: index.ids})
    table = table.replace_schema_metadata({"version": tag})
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with pa.OSFile(str(tmp), "wb") as sink, pa.ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    os.replace(tmp, path)


def _read(path: Path, column: str, kind: str) -> tuple[str, Any] | None:
    try:
        with pa.memory_map(str(path)) as source:
            table = pa.ipc.open_file(source).read_all()
    except (OSError, pa.ArrowInvalid):
        return None
    tag = (table.schema.metadata or {}).get(b"version", b"").decode()
    if kind == "sorted":
        return tag, SortedIndex(column, table["value"].to_numpy(), table[KEY].to_numpy())
    sets = {json.loads(v): IdSet(np.frombuffer(b, np.uint8).copy(), base)
            for v, base, b in zip(table["value"].to_pylist(), table["base"].to_pylist(), table["bits"].to_pylist())}
    nulls = sets.pop(None, IdSet())
    return tag, ValueIndex(column, sets, nulls)


__all__ = ["Table", "open_table", "tidy_tables"]
