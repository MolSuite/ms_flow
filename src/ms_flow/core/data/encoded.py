"""Rows of a column group encoded where they are made, ready to append.

A worker returns `encode_table(rows, group=..., span=...)`: shards of the very bytes the group's
container holds, compressed there. The process that stores them checks what they are and appends
them (`GroupedTable.write_encoded`); it decodes and compresses nothing. No SQL here: a worker loads it.
"""
from __future__ import annotations

import json
from typing import Mapping, Sequence

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from ms_flow.core.data import container

KEY = "id"
BATCH_BYTES = 64 << 10  # of raw data per batch inside a shard: what one point read decodes
BATCH_ROWS = 4096  # most rows per batch (narrow columns)


def in_order(table: pa.Table) -> pa.Table:
    """``table`` by id, each id once: its last row."""
    keys = table[KEY].to_numpy()
    if len(keys) > 1 and not (keys[1:] > keys[:-1]).all():
        table = table.take(pc.sort_indices(table[KEY]))  # stable: the last of equal keys stays last
        keys = table[KEY].to_numpy()
        last = np.append(keys[1:] != keys[:-1], True)
        if not last.all():
            table, keys = table.filter(pa.array(last)), keys[last]
    if len(keys) and keys[0] < 0:
        raise ValueError("ids must be non-negative")
    return table


def encode_ranges(table: pa.Table, span: int, columns: Sequence[str] | None = None, *,
                  joined: Mapping[str, int] | None = None) -> list[tuple[dict, bytes]]:
    """``table`` (`in_order`) as encoded shards, one per range of ``span`` ids, each in batches of
    about BATCH_BYTES. ``columns``: the ones it names (None: all). ``joined``: the shards of the
    range they stand for."""
    keys = table[KEY].to_numpy()
    shard = keys // span
    starts = np.flatnonzero(np.append(True, shard[1:] != shard[:-1]))
    bounds = np.append(starts, len(keys))
    names = None if columns is None else sorted(columns)
    entries = []
    per_row = max(1, table.nbytes // max(1, table.num_rows))
    step = int(min(BATCH_ROWS, max(1, BATCH_BYTES // per_row)))
    for a, b in zip(bounds[:-1], bounds[1:]):
        chunk = table.slice(int(a), int(b - a)).combine_chunks()
        meta = {"k": int(shard[a]), "columns": names}
        if joined:
            meta["joined"] = dict(joined)
        entries.append(container.encode(table.schema, chunk.to_batches(max_chunksize=step), dict(
            base_id=int(keys[a]), slot_count=int(b - a), n_records=int(b - a), meta=json.dumps(meta),
            stat_min=float(keys[a]), stat_max=float(keys[b - 1])), batch_min=keys[a:b:step]))
    return entries


class EncodedTable:
    """Rows of the column group ``group`` as shards ready to append. It travels by pickle."""

    __slots__ = ("group", "span", "schema", "keys", "entries")

    def __init__(self, group: str, span: int, schema: bytes, keys: np.ndarray, entries: list[tuple[dict, bytes]]):
        self.group, self.span, self.schema, self.keys, self.entries = group, span, schema, keys, entries

    @property
    def num_rows(self) -> int:
        return len(self.keys)

    def table(self) -> pa.Table:
        """The rows, decoded: for a later step of the same worker, or a test."""
        return pa.ipc.open_stream(self.schema + b"".join(data for _, data in self.entries)).read_all()


def encode_table(table: pa.Table, *, group: str, span: int) -> EncodedTable:
    """``table`` (`id` and every column of ``group``, with the types it was declared with) encoded
    as the group stores it. ``span``: the table's, its ids per shard."""
    if KEY not in table.column_names or table.schema.field(KEY).type != pa.int64():
        raise ValueError("an encoded table needs its int64 ids")
    table = in_order(table.select([KEY, *(name for name in table.column_names if name != KEY)])
                     .replace_schema_metadata(None))
    entries = encode_ranges(table, int(span)) if table.num_rows else []
    return EncodedTable(str(group), int(span), table.schema.serialize().to_pybytes(),
                        table[KEY].to_numpy().copy(), entries)
