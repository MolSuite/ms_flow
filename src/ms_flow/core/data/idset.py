"""Sets of non-negative integer ids as dense bitsets.

Unions, intersections and counts over millions of ids take milliseconds, and a set takes a few MB
(33.6M ids in 4.2 MB, whatever the number of members). It is stored as one zstd Arrow IPC file,
where a sparse set compresses to almost nothing.

Dense on purpose: the ids a project numbers (the records of an import, the rows of a table) are
nearly contiguous. Bit ``k`` of byte ``i`` stands for id ``base + 8*i + k``.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any, Iterable, Iterator

import numpy as np
import pyarrow as pa

# ponytail: dense only. Ids spread over far more than their count (packed ids) stay sorted
# arrays; a roaring bitmap if that is ever needed.
MAX_SPAN = 1 << 34  # bits, 2 GiB of bitset: past it the ids are not a dense numbering
_ORDER = "little"
_KIND = b"ms_flow.idset"


def _as_ids(ids: Any) -> np.ndarray:
    if isinstance(ids, (pa.Array, pa.ChunkedArray)):
        ids = ids.to_numpy()
    elif not isinstance(ids, np.ndarray):
        ids = np.fromiter((int(v) for v in ids), dtype=np.int64)
    return ids.astype(np.int64, copy=False)


def is_dense(ids: Iterable[int] | np.ndarray | pa.Array, ratio: int = 64) -> bool:
    """Whether a bitset of ``ids`` takes at most ~``ratio/8`` bytes an id (plus 128 KiB)."""
    ids = _as_ids(ids)
    return not len(ids) or int(ids.max()) - int(ids.min()) <= ratio * len(ids) + (1 << 20)


class IdSet:
    """A set of ids: ``bits`` (uint8, little bit order) from ``base``, a multiple of 8."""

    __slots__ = ("bits", "base")

    def __init__(self, bits: np.ndarray | None = None, base: int = 0):
        if int(base) % 8:
            raise ValueError("base must be a multiple of 8")
        self.bits = np.zeros(0, dtype=np.uint8) if bits is None else np.asarray(bits, dtype=np.uint8)
        self.base = int(base)

    @property
    def end(self) -> int:
        """One past the last id the bits can stand for."""
        return self.base + 8 * len(self.bits)

    @classmethod
    def from_ids(cls, ids: Iterable[int] | np.ndarray | pa.Array) -> "IdSet":
        ids = _as_ids(ids)
        if not len(ids):
            return cls()
        lo, hi = int(ids.min()), int(ids.max()) + 1
        if lo < 0:
            raise ValueError("ids must be non-negative")
        lo &= ~7
        if hi - lo > MAX_SPAN:
            raise ValueError(f"ids span {hi - lo} slots: too sparse for a dense id set")
        if hi - lo <= 8 * len(ids) + (1 << 20):  # a bool per slot: fast, temp memory = span bytes
            mask = np.zeros(hi - lo, dtype=bool)
            mask[ids - lo] = True
            return cls(np.packbits(mask, bitorder=_ORDER), lo)
        off = ids - lo  # sparse: set the bits in place, memory = the bitset only (4x slower)
        bits = np.zeros((hi - lo + 7) >> 3, dtype=np.uint8)
        np.bitwise_or.at(bits, off >> 3, np.left_shift(1, off & 7).astype(np.uint8))
        return cls(bits, lo)

    @classmethod
    def from_mask(cls, mask: np.ndarray, base: int = 0) -> "IdSet":
        """The ids ``base + i`` where ``mask[i]`` is true."""
        mask = np.asarray(mask, dtype=bool)
        pad = int(base) % 8
        if pad:
            mask = np.concatenate([np.zeros(pad, dtype=bool), mask])
        return cls(np.packbits(mask, bitorder=_ORDER), int(base) - pad)

    def _on(self, lo: int, n: int) -> np.ndarray:
        """The ``n`` bytes of bits from id ``lo`` (a multiple of 8), zeros outside this set."""
        out = np.zeros(n, dtype=np.uint8)
        start, stop = max(lo, self.base), min(lo + 8 * n, self.end)
        if stop > start:
            out[(start - lo) >> 3:(stop - lo) >> 3] = self.bits[(start - self.base) >> 3:(stop - self.base) >> 3]
        return out

    def __or__(self, other: "IdSet") -> "IdSet":
        if not len(other.bits):
            return self
        if not len(self.bits):
            return other
        lo, hi = min(self.base, other.base), max(self.end, other.end)
        n = (hi - lo) >> 3
        return IdSet(self._on(lo, n) | other._on(lo, n), lo)

    def __and__(self, other: "IdSet") -> "IdSet":
        lo, hi = max(self.base, other.base), min(self.end, other.end)
        if hi <= lo:
            return IdSet()
        n = (hi - lo) >> 3
        return IdSet(self._on(lo, n) & other._on(lo, n), lo)

    def __sub__(self, other: "IdSet") -> "IdSet":
        return IdSet(self.bits & ~other._on(self.base, len(self.bits)), self.base)

    def __len__(self) -> int:
        return int(np.bitwise_count(self.bits).sum(dtype=np.int64))

    def __bool__(self) -> bool:
        return bool(self.bits.any())

    def __eq__(self, other: object) -> bool:
        return isinstance(other, IdSet) and np.array_equal(self.ids(), other.ids())

    def __repr__(self) -> str:
        return f"IdSet({len(self)} ids in [{self.base}, {self.end}))"

    def _window(self, lo: int | None, hi: int | None) -> tuple[np.ndarray, int]:
        """The bytes covering ``lo <= id < hi`` with the bits outside masked, and their first id."""
        lo = self.base if lo is None else max(int(lo), self.base)
        hi = self.end if hi is None else min(int(hi), self.end)
        if hi <= lo:
            return np.zeros(0, dtype=np.uint8), lo
        first, last = (lo - self.base) >> 3, (hi - self.base + 7) >> 3
        chunk = self.bits[first:last]
        head, tail = (lo - self.base) & 7, (hi - self.base) & 7
        if head or tail:
            chunk = chunk.copy()
            chunk[0] &= (0xFF << head) & 0xFF
            if tail:
                chunk[-1] &= (1 << tail) - 1
        return chunk, self.base + 8 * first

    def count(self, lo: int | None = None, hi: int | None = None) -> int:
        """How many ids in ``lo <= id < hi`` (all by default)."""
        chunk, _ = self._window(lo, hi)
        return int(np.bitwise_count(chunk).sum(dtype=np.int64))

    def counts(self, lo, hi) -> np.ndarray:
        """How many ids in each ``lo[i] <= id < hi[i]``, vectorized over the ranges."""
        bits = np.append(self.bits, np.uint8(0))  # a byte past the end: clipped offsets land on it
        before = np.concatenate([[0], np.cumsum(np.bitwise_count(self.bits), dtype=np.int64)])

        def below(x):  # ids < x
            off = np.clip(np.asarray(x, dtype=np.int64) - self.base, 0, 8 * len(self.bits))
            low = (np.left_shift(1, off & 7) - 1).astype(np.uint8)
            return before[off >> 3] + np.bitwise_count(bits[off >> 3] & low)

        return np.maximum(below(hi) - below(lo), 0)

    def any(self, lo: int | None = None, hi: int | None = None) -> bool:
        return bool(self._window(lo, hi)[0].any())

    def ids(self, lo: int | None = None, hi: int | None = None) -> np.ndarray:
        """The ids in ``lo <= id < hi``, sorted, as int64."""
        chunk, start = self._window(lo, hi)
        return np.flatnonzero(np.unpackbits(chunk, bitorder=_ORDER)).astype(np.int64) + start

    def batches(self, width: int = 8192) -> Iterator[np.ndarray]:
        """Sorted IDs in bounded windows of the bitset's ID range."""
        width = max(8, int(width))
        for start in range(self.base, self.end, width):
            ids = self.ids(start, start + width)
            if len(ids):
                yield ids

    def contains(self, ids: Iterable[int] | np.ndarray | pa.Array) -> np.ndarray:
        """A bool per id: whether it is in this set."""
        ids = _as_ids(ids)
        off = ids - self.base
        inside = (off >= 0) & (off < 8 * len(self.bits))
        out = np.zeros(len(ids), dtype=bool)
        at = off[inside]
        out[inside] = (self.bits[at >> 3] >> (at & 7).astype(np.uint8)) & 1
        return out

    # -- storage: one row (base, bits) in a zstd Arrow IPC file --------------------------------

    def to_table(self) -> pa.Table:
        schema = pa.schema([("base", pa.int64()), ("bits", pa.large_binary())], metadata={b"kind": _KIND})
        return pa.table({"base": [self.base], "bits": [self.bits.tobytes()]}, schema=schema)

    @classmethod
    def from_table(cls, table: pa.Table) -> "IdSet":
        """An id set from `to_table`, or from a column of sorted ids (``entity_id`` or ``id``)."""
        if "bits" in table.column_names:
            out = cls()
            for base, bits in zip(table["base"].to_pylist(), table["bits"].combine_chunks()):
                out = out | cls(np.frombuffer(bits.as_buffer(), dtype=np.uint8), base)
            return out
        for name in ("entity_id", "id"):
            if name in table.column_names:
                return cls.from_ids(table[name])
        raise ValueError(f"not an id set: columns {table.column_names}")

    def write(self, path: str | Path) -> Path:
        """Write atomically (temp file, fsync, rename)."""
        from ms_flow.core.data.exclusions import _write_ipc

        _write_ipc(Path(path), self.to_table())
        return Path(path)

    @classmethod
    def read(cls, path: str | Path) -> "IdSet":
        with pa.OSFile(str(path), "rb") as source:
            return cls.from_table(pa.ipc.open_file(source).read_all())


__all__ = ["IdSet", "MAX_SPAN", "is_dense"]
