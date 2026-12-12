"""`Table`: the one data table of ms_flow. The app declares its groups, natural key and indexes;
Arrow goes in (`upsert`), Arrow comes out (`scan`), ids come back as `IdSet`.

A thin layer over `GroupedTable` (appends, groups, repack, places). What it adds: ids resolved
from a natural key, and indexes (`"value"`: a bitset per value, for flags and small enums;
`"sorted"`: a column sorted with its ids, for ranges and ORDER BY ... LIMIT) kept as sidecar files
and brought up to date from the writes since, so a read after a write does not rebuild them.
"""
from __future__ import annotations

import json
import os
import threading
from pathlib import Path
from typing import Any, Iterator, Mapping, Sequence

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from ms_flow.core.data.groups import KEY, GroupedTable, _root
from ms_flow.core.data.idset import IdSet
from ms_flow.table import Expr, Order, SortedIndex, ValueIndex, all_of, sort_indices
from ms_flow.table import top as _top

KINDS = {"value": ValueIndex, "sorted": SortedIndex}
_LOADED: dict[tuple, tuple] = {}  # (root, table, column) -> (version json, index): one per process
_LOCK = threading.Lock()


def _terms(expr: Expr | None) -> list[Expr]:
    if expr is None:
        return []
    return [t for a in expr.args for t in _terms(a)] if expr.op == "and" else [expr]


class Table:
    """A declared table: ``groups`` ({group: schema}, columns written together), an int64 ``id``,
    an optional natural ``key`` (columns whose values name a row: `upsert` finds its id, or
    allocates one), and ``indexes`` ({column: "value" | "sorted"})."""

    def __init__(self, project, name: str, groups: Mapping[str, pa.Schema | Sequence[pa.Field]], *,
                 key: Sequence[str] = (), indexes: Mapping[str, str] | None = None):
        self.store = GroupedTable(project, name, groups)
        self.db, self.name, self.key = self.store.db, self.store.name, tuple(key)
        self.indexes = dict(indexes or {})
        for name_ in (*self.key, *self.indexes):
            if name_ not in self.store.group_of:
                raise ValueError(f"{name_!r} is not a column of {self.name}")
        for name_, kind in self.indexes.items():
            if kind not in KINDS:
                raise ValueError(f"index of {name_!r}: {kind!r} is not one of {sorted(KINDS)}")
        self._keys: tuple | None = None  # (version, key table with id)

    declare = classmethod(lambda cls, *args, **kwargs: cls(*args, **kwargs))

    @property
    def schema(self) -> pa.Schema:
        return self.store.schema

    # -- writes --------------------------------------------------------------------------------

    def upsert(self, data: pa.Table | pa.RecordBatch) -> np.ndarray:
        """Write ``data``'s columns (any subset; the others keep their values). Rows name their id
        in ``id``, or by the natural key: an unknown key gets a new id. Returns the ids, in order."""
        table = pa.table(data) if isinstance(data, pa.RecordBatch) else data
        if KEY in table.column_names:
            ids = table[KEY].cast(pa.int64()).to_numpy()
        elif self.key:
            ids = self._resolve(table)
            table = table.append_column(KEY, pa.array(ids, pa.int64()))
        else:
            raise ValueError(f"{self.name}: rows need an {KEY!r} or the key {self.key}")
        with self.db.publish():  # every group or none
            for group, schema in self.store.groups.items():
                names = [n for n in table.column_names if n in schema.names]
                if names:
                    self.store.write(group, table.select([KEY, *names]))
        return ids

    def _resolve(self, table: pa.Table) -> np.ndarray:
        """The id of each row's key: the stored one, or new ones (one per distinct new key)."""
        from ms_flow.strata import allocate

        self.store.flush()  # keys held in a buffered write must be seen
        if missing := [k for k in self.key if k not in table.column_names]:
            raise ValueError(f"{self.name}: the key columns {missing} are missing")
        rows = table.select(list(self.key)).append_column("__row", pa.array(np.arange(table.num_rows)))
        known = self._key_table()
        found = rows.join(known, list(self.key), join_type="left outer", use_threads=False)
        ids = np.full(table.num_rows, -1, np.int64)
        at = found["__row"].to_numpy()
        ids[at] = found[KEY].fill_null(-1).to_numpy()
        if (new := ids < 0).any():
            fresh = rows.filter(pa.array(new)).group_by(list(self.key), use_threads=False).aggregate([("__row", "list")])
            first = allocate(self.db, fresh.num_rows)
            for n, members in enumerate(fresh["__row_list"].to_pylist()):
                ids[members] = first + n
        return ids

    def _key_table(self) -> pa.Table:
        """``key columns + id`` of every live row, kept up to date from the writes since."""
        version = self.store.version()
        if self._keys is not None and self._keys[0] == version:
            return self._keys[1]
        names = list(self.key)
        changed = None if self._keys is None else self.store.written_since(self._keys[0], names, deletes=True)
        if changed is None:
            parts = [*self.store.batches(names)]
            known = pa.concat_tables(parts) if parts else self.store.schema.empty_table().select([KEY, *names])
        else:
            old = self._keys[1]
            dead = changed | self.store.deleted()
            old = old.filter(pa.array(~dead.contains(old[KEY].to_numpy())))
            known = pa.concat_tables([old, *(t.select([*names, KEY]) for t in self.store.batches(names, ids=changed))])
        known = known.select([*names, KEY])
        self._keys = (version, known)
        return known

    def delete(self, ids: IdSet | Sequence[int] | Expr) -> int:
        """Delete rows by id, or those ``where`` (an Expr) holds. How many."""
        return self.store.delete(self.ids(ids) if isinstance(ids, Expr) else ids)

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
            _write(self._sidecar(column), tag, index)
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

    # -- reads ---------------------------------------------------------------------------------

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

    def repack(self) -> list[str]:
        """`GroupedTable.repack`; the indexes are brought up to date first and keep their
        content (a repack moves rows, it changes no value), tagged with the new version."""
        indexes = {column: self.index(column) for column in self.indexes}
        done = self.store.repack()
        tag = json.dumps(self.store.version())
        for column, index in indexes.items():
            _write(self._sidecar(column), tag, index)
            with _LOCK:
                _LOADED[(str(_root(self.db)), self.name, column)] = (tag, index)
        return done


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


__all__ = ["Table"]
