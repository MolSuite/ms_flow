"""Order indexes: the ids of a table's rows where a filter holds, in an order (``ORDER BY``
any keys, then ``id``), kept as records whose fields compare like the order. A write since adds
its rows with a binary search instead of sorting everything again.

Each key becomes up to three unsigned fields: valid (nulls first ascending, last descending, as
SQL and `sort_indices` put them), NaN (after every number either way, as Arrow does) and the
value, its bits made to compare as unsigned (inverted when descending), big-endian. ``id`` comes
after the keys (big-endian too), so no two records tie and a record compares as its bytes: a
search is a ``memcmp``, without the GIL. The carried columns (what the rest of a filter reads to
look values up elsewhere) ride after it, read but never compared.
"""
from __future__ import annotations

import json
import os
import threading
from pathlib import Path
from typing import Iterable, Sequence

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from ms_flow.core.data.idset import IdSet
from ms_flow.table import Expr, Order, col, sort_indices

KEY = "id"
_SIGN = np.uint64(1 << 63)


class Unsupported(ValueError):
    """An order key whose values do not fit a fixed-width field (text, nested): no index."""


def _number(value: pa.Array) -> pa.Array:
    if pa.types.is_boolean(value.type):
        return value.cast(pa.uint8())
    if pa.types.is_temporal(value.type) and not pa.types.is_time(value.type):
        return value.cast(pa.int64() if not pa.types.is_date32(value.type) else pa.int32())
    if pa.types.is_dictionary(value.type):
        return _number(value.dictionary_decode())
    if pa.types.is_integer(value.type) or pa.types.is_floating(value.type) or pa.types.is_time(value.type):
        return value
    raise Unsupported(f"no order index on {value.type}")


def _fields(i: int, value: pa.Array, descending: bool) -> list[tuple[str, np.ndarray]]:
    """The fields of key ``i``: they compare (ascending, unsigned) like ``value`` does by its direction."""
    value = _number(value.combine_chunks() if isinstance(value, pa.ChunkedArray) else value)
    valid = pc.is_valid(value).to_numpy(zero_copy_only=False)
    out = [(f"v{i}", (~valid if descending else valid).astype(np.uint8))]
    if pa.types.is_floating(value.type):
        raw = pc.fill_null(value.cast(pa.float64()), 0.0).to_numpy(zero_copy_only=False) + 0.0  # -0.0 ties 0.0
        nan = np.isnan(raw)
        out.append((f"n{i}", nan.astype(np.uint8)))
        bits = np.where(nan, 0.0, raw).view(np.uint64)
        bits = np.where(bits & _SIGN, ~bits, bits | _SIGN)
    elif pa.types.is_unsigned_integer(value.type):
        bits = pc.fill_null(value, 0).to_numpy(zero_copy_only=False).astype(np.uint64)
    else:
        bits = pc.fill_null(value, 0).to_numpy(zero_copy_only=False).astype(np.int64).view(np.uint64) ^ _SIGN
    out.append((f"k{i}", (~bits if descending else bits).astype(">u8")))
    return out


def _carried(name: str, value: pa.Array) -> list[tuple[str, np.ndarray]]:
    value = value.combine_chunks() if isinstance(value, pa.ChunkedArray) else value
    if not (pa.types.is_integer(value.type) or pa.types.is_floating(value.type) or pa.types.is_boolean(value.type)):
        raise Unsupported(f"cannot carry {name!r} ({value.type})")
    data = pc.fill_null(value, False if pa.types.is_boolean(value.type) else 0).to_numpy(zero_copy_only=False)
    return [(f"c:{name}", data), (f"m:{name}", pc.is_valid(value).to_numpy(zero_copy_only=False))]


def records(table: pa.Table, order: Order, carry: Sequence[str] = ()) -> np.ndarray:
    """One record per row of ``table`` (which holds ``id``), in its row order."""
    fields: list[tuple[str, np.ndarray]] = []
    for i, (expr, direction) in enumerate(order):
        value = (col(expr) if isinstance(expr, str) else expr).evaluate(table)
        if isinstance(value, pa.Scalar):
            continue  # a constant orders nothing
        fields += _fields(i, value, direction == "descending")
    fields.append((KEY, table[KEY].to_numpy().astype(">i8")))  # ids are >= 0: big-endian compares as bytes
    for name in carry:
        fields += _carried(name, table[name])
    out = np.empty(table.num_rows, [(name, data.dtype) for name, data in fields])
    for name, data in fields:
        out[name] = data
    return out


class OrderIndex:
    """Sorted ``records`` and how they were made (``carry``: column -> Arrow type), as a big
    ``base`` that a write leaves alone, the rows ``added`` since (sorted, few) and the base ids
    taken out since (``gone``): a write costs what it brings, not the size of the index, until
    the changes reach 1/64 of the base and both are merged into a new one."""

    def __init__(self, base: np.ndarray, carry: dict[str, pa.DataType], added: np.ndarray | None = None,
                 gone: IdSet | None = None, held: IdSet | None = None):
        held = held if held is not None else IdSet.from_ids(_ids(base))  # the base's ids
        self._state = (base, base[:0] if added is None else added, gone if gone is not None else IdSet(), held)
        self.carry = carry
        self._len = len(base) - len(self._state[2]) + len(self._state[1])
        self._lock = threading.Lock()
        self._ids = None

    @property
    def records(self) -> np.ndarray:
        """Every record, in order: the changes merged into the base, once (in place)."""
        base, added, gone, held = self._state
        if not (len(added) or gone):
            return base
        with self._lock:
            base, added, gone, held = self._state
            if len(added) or gone:
                base = _merge(base[~gone.contains(_ids(base))] if gone else base, added)
                self._state = (base, base[:0], IdSet(), (held - gone) | IdSet.from_ids(_ids(added)))
        return base

    @property
    def added(self) -> np.ndarray:
        return self._state[1]

    @property
    def gone(self) -> IdSet:
        return self._state[2]

    @property
    def nbytes(self) -> int:
        base, added, _gone, _held = self._state
        return base.nbytes + added.nbytes + (0 if self._ids is None else self._ids.nbytes)

    def __len__(self) -> int:
        return self._len

    def head(self, stop: int | None = None) -> np.ndarray:
        """The first ``stop`` records, merging only the changes that land among them."""
        base, added, gone, _held = self._state
        if stop is None or stop >= self._len or not (len(added) or gone):
            return self.records[:stop]
        k = min(len(base), stop)
        while True:  # the first live base records, at least ``stop`` of them
            part = base[:k]
            if gone:
                part = part[~gone.contains(_ids(part))]
            if len(part) >= stop or k == len(base):
                break
            k = min(len(base), 2 * k + 1024)
        if k < len(base) and len(part):  # the added records past the last of them land past ``stop``
            added = added[:np.searchsorted(_bytes(added), _bytes(part[-1:]), side="right")[0]]
        return _merge(part, added)[:stop]

    def ids(self, stop: int | None = None) -> np.ndarray:
        """The ids in order (the first ``stop``): contiguous int64, the whole of them kept."""
        if self._ids is None and stop is not None and stop < self._len:
            return _ids(self.head(stop))
        if self._ids is None:
            self._ids = _ids(self.records)
        return self._ids if stop is None else self._ids[:stop]

    def carried(self, stop: int | None = None) -> pa.Table:
        """The carried columns of the first ``stop`` records, as Arrow."""
        recs = self.head(stop)
        return pa.table({name: pa.array(np.ascontiguousarray(recs[f"c:{name}"]), type, mask=~recs[f"m:{name}"])
                         for name, type in self.carry.items()})

    @classmethod
    def build(cls, tables: Iterable[pa.Table], where: Expr | None, order: Order, carry: Sequence[str]) -> "OrderIndex":
        """From the rows of ``tables`` (in id order) where ``where`` holds."""
        kept = [t.filter(where.mask(t)) if where is not None else t for t in tables]
        kept = [t for t in kept if t.num_rows]
        if not kept:
            empty = pa.table({KEY: pa.array([], pa.int64()), **{
                c: pa.array([], pa.int64()) for c in {n for e, _ in order for n in _names(e)} | set(carry)}})
            return cls(records(empty, order, carry), {c: pa.int64() for c in carry})
        table = pa.concat_tables(kept, promote_options="default")
        # ponytail: Arrow sorts (no GIL held; np.sort of the bytes is as fast but holds it ~3 %)
        recs = records(table, order, carry)[sort_indices(table, [*order, (KEY, "ascending")]).to_numpy()]
        return cls(recs, {c: table.schema.field(c).type for c in carry})

    def patched(self, dead: IdSet | None, tables: Iterable[pa.Table], where: Expr | None, order: Order,
                carry: Sequence[str]) -> "OrderIndex | None":
        """Without ``dead`` (ids rewritten or deleted), plus the rows of ``tables`` where ``where``
        holds; None when so many come that sorting all of them again is cheaper."""
        fresh = OrderIndex.build(tables, where, order, carry).records
        if len(fresh) > max(self._len // 4, 1 << 16) or (len(fresh) and fresh.dtype != self._state[0].dtype):
            return None  # a big write, or a carried column changed type: build again
        base, added, gone, held = self._state
        if dead:
            if len(added):
                added = added[~dead.contains(_ids(added))]
            gone = gone | (dead & held)
        if len(fresh):
            added = _merge(added, fresh) if len(added) else fresh
        if added is self._state[1] and gone is self._state[2]:
            return self
        changed = OrderIndex(base, self.carry, added, gone, held)
        if len(added) + len(gone) > max(1 << 16, len(base) // 64):  # ponytail: 1/64, amortized O(n)
            changed.records  # noqa: B018 -- merged now, by the writer, not by the next page
        return changed

    # -- the file ------------------------------------------------------------------------------

    def write(self, path: Path, meta: dict) -> None:
        """One Arrow file: the records' bytes (merged) as one fixed-size binary column; atomic,
        not synced (a lost file is built again)."""
        recs = np.ascontiguousarray(self.records)
        size = recs.dtype.itemsize
        column = pa.FixedSizeBinaryArray.from_buffers(pa.binary(size), len(recs), [None, pa.py_buffer(recs.view(np.uint8))])
        meta = {**meta, "dtype": json.dumps(recs.dtype.descr),
                "carry": json.dumps({name: str(type) for name, type in self.carry.items()})}
        _write(path, pa.table({"records": column}).replace_schema_metadata(meta))

    def write_changes(self, path: Path, meta: dict) -> None:
        """The changes since the base (``added``, ``gone``) as one small file: what a process
        that starts again adds to the base file it reads."""
        _base, added, gone, _held = self._state
        _write(path, pa.table({"added": pa.array([np.ascontiguousarray(added).tobytes()], pa.large_binary()),
                               "gone_base": pa.array([gone.base], pa.int64()),
                               "gone_bits": pa.array([gone.bits.tobytes()], pa.large_binary())}
                              ).replace_schema_metadata(meta))

    def with_changes(self, path: Path) -> tuple[dict, "OrderIndex"] | None:
        """``(metadata, this index plus the changes in path)``, or None."""
        try:
            with pa.memory_map(str(path)) as source:
                table = pa.ipc.open_file(source).read_all()
            meta = {k.decode(): v.decode() for k, v in (table.schema.metadata or {}).items()}
            base, _added, _gone, held = self._state
            added = np.frombuffer(table["added"][0].as_py(), base.dtype)
            gone = IdSet(np.frombuffer(table["gone_bits"][0].as_py(), np.uint8), table["gone_base"][0].as_py())
        except (OSError, KeyError, ValueError, TypeError, IndexError, pa.ArrowInvalid):
            return None
        return meta, OrderIndex(base, self.carry, added, gone, held)

    @classmethod
    def read(cls, path: Path) -> tuple[dict, "OrderIndex"] | None:
        """``(metadata, index)`` from ``path``, mapped (no copy), or None."""
        try:
            with pa.memory_map(str(path)) as source:
                table = pa.ipc.open_file(source).read_all()
            meta = {k.decode(): v.decode() for k, v in (table.schema.metadata or {}).items()}
            dtype = np.dtype([tuple(f) for f in json.loads(meta["dtype"])])
            column = table["records"].combine_chunks()
            recs = np.frombuffer(column.buffers()[1], dtype, count=len(column), offset=column.offset * dtype.itemsize)
            carry = {name: _type(text) for name, text in json.loads(meta["carry"]).items()}
        except (OSError, KeyError, ValueError, TypeError, pa.ArrowInvalid):
            return None
        return meta, cls(recs, carry)


def _write(path: Path, table: pa.Table) -> None:
    """Atomic, not synced (a lost file is built again)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    with pa.OSFile(str(tmp), "wb") as sink, pa.ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    os.replace(tmp, path)


def _merge(recs: np.ndarray, more: np.ndarray) -> np.ndarray:
    """Two sorted record arrays as one (no two records tie: ``id`` is among the fields)."""
    if not len(more):
        return recs
    raw = np.dtype((np.void, recs.dtype.itemsize))
    return np.insert(recs.view(raw), np.searchsorted(_bytes(recs), _bytes(more)), more.view(raw)).view(recs.dtype)


def _bytes(recs: np.ndarray) -> np.ndarray:
    """The records as fixed-width bytes: numpy compares them with ``memcmp`` (no GIL held)."""
    return np.ascontiguousarray(recs).view(f"S{recs.dtype.itemsize}")


def _ids(recs: np.ndarray) -> np.ndarray:
    return recs[KEY].astype(np.int64)


def _names(expr) -> frozenset[str]:
    return frozenset((expr,)) if isinstance(expr, str) else expr.columns


def _type(text: str) -> pa.DataType:
    return pa.bool_() if text == "bool" else pa.type_for_alias(text)


__all__ = ["OrderIndex", "Unsupported", "records"]
