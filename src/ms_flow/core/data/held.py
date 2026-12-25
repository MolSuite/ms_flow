"""What a process keeps in RAM of the project's data, all of it under one limit.

`ram` counts everything held (the columns of keyed tables, order indexes, the columns of
`HeldColumns`) and drops the least recently used first. The limit is `MSFLOW_CACHE_MB`; without it, a
tenth of the machine's memory (512 MB at least) in a process that runs a `Workspace`, and 512 MB in any
other: the workers are many.

`HeldColumns` answers a filter over some columns of any source keyed by an integer ``id``. The
source belongs to the app, which says how to read it and which ids changed; nothing here knows what the
columns mean.
"""
from __future__ import annotations

import os
import threading
from collections import OrderedDict, defaultdict
from functools import partial
from typing import Any, Callable, Iterable, Sequence

import numpy as np
import pyarrow as pa

from ms_flow.core.data.idset import IdSet

KEY = "id"
SPAN = 1 << 16  # ids per piece: what a changed row makes again
_LEAST = 512 << 20


class Ram:
    """The things a process holds, the least recently used dropped once they pass ``limit``."""

    def __init__(self):
        given = os.environ.get("MSFLOW_CACHE_MB")
        self._fixed = given is not None
        self.limit = int(given or 0) << 20 if self._fixed else _LEAST
        self._held: OrderedDict[tuple, tuple[int, Callable[[], None]]] = OrderedDict()
        self._lock = threading.Lock()

    def share_of_machine(self, memory_mb: int) -> None:
        """This process runs a workspace: it may hold a tenth of the machine's ``memory_mb``."""
        if not self._fixed:
            self.limit = max(_LEAST, (memory_mb << 20) // 10)

    @property
    def used(self) -> int:
        with self._lock:
            return sum(size for size, _ in self._held.values())

    def keep(self, key: tuple, nbytes: int, drop: Callable[[], None]) -> None:
        """``key`` holds ``nbytes`` and is the last one used. Others go, by their ``drop()``, until
        all fit; the caller decides about one that is larger than the limit by itself."""
        gone = []
        with self._lock:
            self._held.pop(key, None)
            self._held[key] = int(nbytes), drop
            total = sum(size for size, _ in self._held.values())
            while total > self.limit and len(self._held) > 1:
                _old, (size, forget) = self._held.popitem(last=False)
                total -= size
                gone.append(forget)
        for forget in gone:
            forget()

    def resize(self, key: tuple, nbytes: int) -> None:
        """``key`` holds ``nbytes`` now; the next `keep` makes room for it."""
        with self._lock:
            if key in self._held:
                self._held[key] = int(nbytes), self._held[key][1]

    def touch(self, key: tuple) -> None:
        with self._lock:
            if key in self._held:
                self._held.move_to_end(key)

    def forget(self, key: tuple) -> None:
        with self._lock:
            self._held.pop(key, None)


ram = Ram()


class _Source:
    __slots__ = ("lock", "version", "ids", "columns", "refused", "doomed")

    def __init__(self):
        self.lock = threading.RLock()
        self.version: Any = None
        self.ids: dict[int, np.ndarray] = {}  # range -> its ids, sorted
        self.columns: dict[str, dict[int, pa.Array]] = {}  # name -> range -> values, one per id
        self.refused: set[str] = set()  # columns larger than the limit: not tried again
        self.doomed: list[str] = []  # columns `ram` dropped while another thread read them

    def drop(self, name: str) -> None:
        """Let ``name`` go, now or when the thread that uses the source ends (it calls `sweep`)."""
        self.doomed.append(name)
        self.sweep()

    def sweep(self) -> None:
        while self.doomed and self.lock.acquire(blocking=False):
            try:
                while self.doomed:
                    self.columns.pop(self.doomed.pop(), None)
            finally:
                self.lock.release()


class HeldColumns:
    """Columns held in RAM per source, to filter them again and again while the source grows.

    `ids` is the only call. The first one reads the source and keeps what it read; the next ones
    cost no file. After a write only the ids ``changed`` names are read again. A column larger
    than the limit is not kept: it is read each time.
    """

    def __init__(self):
        self._sources: dict[Any, _Source] = {}
        self._lock = threading.Lock()

    def holds(self, key, columns: Sequence[str]) -> bool:
        """Whether `ids` over ``columns`` needs no full read (it may read what changed)."""
        with self._lock:
            source = self._sources.get(key)
        return source is not None and set(columns) <= source.columns.keys()

    def ids(self, key, version, columns: Sequence[str], predicate: Callable[[pa.Table], pa.Array], *,
            load: Callable[[tuple[str, ...], IdSet | None], Iterable[pa.Table]],
            changed: Callable[[Any, tuple[str, ...]], IdSet | None] = lambda _version, _columns: None,
            progress: Callable[[int, Callable[[], IdSet]], None] | None = None) -> IdSet:
        """The ids of source ``key`` whose row passes ``predicate(table)`` (a mask over ``id`` +
        ``columns``).

        ``version``: what the source is at now, read before this call; any value that compares.
        ``load(columns, ids)``: tables with ``id`` and ``columns``, of ``ids`` or of every row (None).
        ``changed(version, columns)``: the ids added, removed or written in ``columns`` since that
        version (more of them is allowed), or None when it cannot tell and all is read again.
        ``progress(rows, found)``: called as a full read goes, ``found()`` the ids that passed."""
        columns = tuple(dict.fromkeys(name for name in columns if name != KEY))
        with self._lock:
            source = self._sources.setdefault(key, _Source())
        try:
            with source.lock:
                if source.version != version and source.columns:
                    self._patch(key, source, load, changed)
                source.version = version
                if not set(columns) <= source.columns.keys():
                    return self._read(key, source, columns, predicate, load, progress)
                pieces = [(ids, {name: source.columns[name][k] for name in columns})
                          for k, ids in source.ids.items()]
        finally:
            source.sweep()
        for name in columns:
            ram.touch((id(self), key, name))
        found = [ids[_mask(predicate, pa.table({KEY: ids, **values}))] for ids, values in pieces]
        return IdSet.from_ids(np.concatenate(found)) if found else IdSet()

    def _patch(self, key, source: _Source, load, changed) -> None:
        names = tuple(source.columns)
        ids = changed(source.version, names)
        held = sum(map(len, source.ids.values()))
        if ids is None or 2 * len(ids) > held:
            for name in names:
                ram.forget((id(self), key, name))
            source.ids, source.columns = {}, {}
            return
        if not ids:
            return
        fresh = _by_range(load(names, ids))
        for k in range(ids.base // SPAN, (ids.end - 1) // SPAN + 1):
            if not ids.any(k * SPAN, (k + 1) * SPAN):
                continue
            parts = fresh.get(k, [])
            if k in source.ids:
                old = pa.table({KEY: source.ids[k], **{name: source.columns[name][k] for name in names}})
                parts = [old.filter(pa.array(~ids.contains(source.ids[k]))), *parts]
            keys, values = _piece(parts, names)
            if len(keys):
                source.ids[k] = keys
            else:
                source.ids.pop(k, None)
            for name in names:
                if len(keys):
                    source.columns[name][k] = values[name]
                else:
                    source.columns[name].pop(k, None)
        for name in names:
            ram.resize((id(self), key, name), sum(array.nbytes for array in source.columns[name].values()))

    def _read(self, key, source: _Source, columns, predicate, load, progress) -> IdSet:
        """The answer from a full read, keeping the columns it did not have while they fit."""
        missing = [name for name in columns if name not in source.columns]
        keep = [name for name in missing if name not in source.refused]
        size = dict.fromkeys(keep, 0)
        parts: dict[int, list] = defaultdict(list)
        passed: list[np.ndarray] = []
        rows = 0
        for table in load(columns, None):
            passed.append(table[KEY].to_numpy()[_mask(predicate, table)])
            rows += table.num_rows
            if progress is not None:
                progress(rows, lambda: IdSet.from_ids(np.concatenate(passed)))
            for name in keep:
                size[name] += table[name].nbytes
            while keep and sum(size[name] for name in keep) > ram.limit:
                widest = max(keep, key=size.__getitem__)
                if size[widest] > ram.limit:
                    source.refused.add(widest)
                keep.remove(widest)
                parts = defaultdict(list, {k: [part.select([KEY, *keep]) for part in held]
                                           for k, held in parts.items() if keep})
            if keep:
                for k, part in _ranges(table.select([KEY, *keep])):
                    parts[k].append(part)
        if keep:
            fresh = {}
            for k in list(parts):
                fresh[k] = _piece(parts.pop(k), keep)
            if not source.columns:
                source.ids = {k: keys for k, (keys, _) in fresh.items()}
            for name in keep:
                source.columns[name] = {k: _along(ids, *fresh.get(k, (ids[:0], {})), name, fresh)
                                        for k, ids in source.ids.items()}
            for name in keep:
                nbytes = sum(array.nbytes for array in source.columns[name].values())
                ram.keep((id(self), key, name), nbytes, partial(source.drop, name))
        return IdSet.from_ids(np.concatenate(passed)) if passed else IdSet()


def _mask(predicate, table: pa.Table) -> np.ndarray:
    """``predicate``'s answer, a null as False."""
    mask = predicate(table)
    mask = mask.combine_chunks() if isinstance(mask, pa.ChunkedArray) else mask
    return mask.fill_null(False).to_numpy(zero_copy_only=False)


def _ranges(table: pa.Table):
    """``(range, its rows)`` of ``table``, in id order."""
    keys = table[KEY].to_numpy()
    if (keys[1:] < keys[:-1]).any():
        table = table.take(pa.array(np.argsort(keys, kind="stable")))
        keys = table[KEY].to_numpy()
    if not len(keys):
        return
    k = keys // SPAN
    starts = np.flatnonzero(np.append(True, k[1:] != k[:-1]))
    for a, b in zip(starts, np.append(starts[1:], len(keys))):
        yield int(k[a]), table.slice(int(a), int(b - a))


def _by_range(tables) -> dict[int, list[pa.Table]]:
    out: dict[int, list] = defaultdict(list)
    for table in tables:
        for k, part in _ranges(table):
            out[k].append(part)
    return out


def _piece(parts: Sequence[pa.Table], names: Sequence[str]) -> tuple[np.ndarray, dict[str, pa.Array]]:
    """The rows of ``parts`` in id order, one array per column, sharing no memory with them."""
    if not parts:
        return np.zeros(0, np.int64), {}
    table = pa.concat_tables([part.select([KEY, *names]) for part in parts], promote_options="default")
    keys = table[KEY].to_numpy()
    table = table.take(pa.array(np.argsort(keys, kind="stable"))).combine_chunks()
    return table[KEY].to_numpy(), {name: _one(table[name]) for name in names}


def _one(column: pa.ChunkedArray) -> pa.Array:
    return column.chunk(0) if column.num_chunks == 1 else pa.concat_arrays(column.chunks)


def _along(ids, keys, values, name, fresh) -> pa.Array:
    """``values[name]`` (of the sorted ``keys``) for ``ids``: a row written between two reads may be
    in one and not in the other, and is null until the next patch, which names it."""
    if not len(keys):
        kind = next(iter(fresh.values()))[1][name].type if fresh else pa.null()
        return pa.nulls(len(ids), kind)
    if len(keys) == len(ids) and np.array_equal(keys, ids):
        return values[name]
    at = np.minimum(np.searchsorted(keys, ids), len(keys) - 1)
    return values[name].take(pa.array(at, mask=keys[at] != ids))


__all__ = ["HeldColumns", "Ram", "ram"]
