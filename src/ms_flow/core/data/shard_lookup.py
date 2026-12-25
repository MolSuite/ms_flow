"""Look up ids across indexed Strata shards without loading the whole file."""
from __future__ import annotations

import json
from bisect import bisect_left, bisect_right
from collections import OrderedDict
from itertools import accumulate

import pyarrow as pa
import pyarrow.compute as pc

from ms_flow.core.data import container


def encode_shard(table, *, base_id=0, meta=None):
    facts = dict(meta or {})
    if table.num_rows:
        bounds = pc.min_max(table["id"]).as_py()
        facts.update(first_id=bounds["min"], last_id=bounds["max"])
    return container.encode(table.schema, table.to_batches(), {
        "base_id": base_id, "slot_count": table.num_rows, "n_records": table.num_rows,
        "meta": json.dumps(facts, separators=(",", ":")),
    })


def decode_shard(schema, data, columns=None):
    """Read encoded shard messages, decompressing only the requested columns."""
    head = schema.serialize()
    fields = container._fields(head, "encoded shard", columns)
    stream = bytearray(head)
    stream.extend(data)
    with pa.ipc.open_stream(stream, options=container._read_options(fields)) as reader:
        table = reader.read_all()
    return table if columns is None else table.select(columns)


class ShardLookup:
    """Use exact ID ranges in the Strata index and cache just the last few shards."""

    def __init__(self, path, *, include=lambda _meta: True):
        self.path = path
        self.info, rows = container.read_index(path)
        self.head = container.read_head(path, self.info)
        self.schema = container.read_schema(path, self.info)
        ranges = []
        for row in rows:
            if row["n_records"] and not row["retired"]:
                meta = json.loads(row["meta"])
                if include(meta):
                    ranges.append((meta["first_id"], meta["last_id"], row))
        self.ranges = sorted(ranges, key=lambda entry: entry[0])
        self.starts = [low for low, _, _ in self.ranges]
        self.ends = list(accumulate((high for _, high, _ in self.ranges), max))
        self.cache = OrderedDict()

    def overlaps(self, low, high):
        return bisect_left(self.ends, low) < bisect_right(self.starts, high)

    def lookup(self, ids):
        bounds = pc.min_max(ids).as_py()
        low, high = bounds["min"], bounds["max"]
        if low is None:
            return self.schema.empty_table()
        first = bisect_left(self.ends, low)
        last = bisect_right(self.starts, high)
        tables = []
        for at in range(first, last):
            _, end, row = self.ranges[at]
            if end < low:
                continue
            key = row["shard"]
            table = self.cache.get(key)
            if table is None:
                table = container.read_table(self.path, self.info, [row], head=self.head)
                self.cache[key] = table
                if len(self.cache) > 4:
                    self.cache.popitem(last=False)
            else:
                self.cache.move_to_end(key)
            tables.append(table.filter(pc.is_in(table["id"], value_set=ids)))
        return pa.concat_tables(tables) if tables else self.schema.empty_table()
