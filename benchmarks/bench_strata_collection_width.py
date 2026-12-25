"""Compare an int32 and int64 logical scope using the IPC writer and proposed collection API."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import tempfile
from time import perf_counter

import numpy as np
import pyarrow as pa
from pydantic import BaseModel

from ms_flow.collection_schema import Int32, Int64, UInt32
from ms_flow.core.data import container as ipc
from strata_collection_prototype import CollectionStore


class Scope32(BaseModel):
    scope: Int32
    ordinal: UInt32


class Scope64(BaseModel):
    scope: Int64
    ordinal: UInt32


def actual_indices(folder, inputs, bits):
    then = perf_counter()
    expected, actual, total = [], 0, 0
    for n, (info, table) in enumerate(inputs):
        source = folder / f"copy{n}.arrows"
        field = pa.field("scope", pa.int32() if bits == 32 else pa.int64())
        modified = table.set_column(table.schema.get_field_index("scope"), field, table["scope"].cast(field.type))
        ipc._save_index(source, info, modified)
        expected.append((source, table))
        actual += ipc.index_path(source).stat().st_size
        total += table.num_rows
    write = (perf_counter() - then) * 1000
    then = perf_counter()
    loaded = [ipc.read_index_table(path)[1]["scope"] for path, _ in expected]
    read = (perf_counter() - then) * 1000
    for arr, (_, table) in zip(loaded, expected, strict=True):
        assert arr.cast(pa.int64()).equals(table["scope"])
    return dict(case="existing_index", bits=bits, rows=total, index_bytes=actual,
                open_ms=round(read, 3), write_ms=round(write, 3))


def per_row(folder, scopes, ordinals, bits, case):
    store = CollectionStore(folder, "ipc")
    collection = store.create_collection("entries", model=Scope32 if bits == 32 else Scope64,
                                         key=("scope", "ordinal"), records_per_shard=256)
    table = pa.Table.from_arrays([pa.array(scopes, type=collection.schema.field("scope").type),
                                  pa.array(ordinals)], schema=collection.schema)
    then = perf_counter()
    collection.append(table)
    write = (perf_counter() - then) * 1000
    then = perf_counter()
    projected = collection.read(["scope"])
    read = (perf_counter() - then) * 1000
    assert np.array_equal(projected["scope"].to_numpy(), scopes)
    return dict(case=case, bits=bits, rows=len(table), decoded_scope_bytes=projected.nbytes,
                data_bytes=collection.path.stat().st_size, index_bytes=ipc.index_path(collection.path).stat().st_size,
                write_ms=round(write, 3), read_scope_ms=round(read, 3))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("containers", nargs="+", type=Path)
    parser.add_argument("--repeat", type=int, default=3)
    options = parser.parse_args()
    inputs = [ipc.read_index_table(path) for path in sorted(options.containers)]
    scopes = np.concatenate([
        np.repeat(rows["scope"].to_numpy(), rows["n_records"].to_numpy().astype(np.int64))
        for _, rows in inputs
    ])
    mixed = np.random.default_rng(71).integers(1, 100001, size=len(scopes), dtype=np.int32)
    ordinals = np.arange(len(scopes), dtype=np.uint32)
    for rep in range(options.repeat):
        for bits in ((32, 64) if rep % 2 else (64, 32)):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                cases = [actual_indices(root, inputs, bits),
                         per_row(root / "clustered", scopes, ordinals, bits, "scope_per_row_clustered"),
                         per_row(root / "mixed", mixed, ordinals, bits, "scope_per_row_mixed")]
            for result in cases:
                print(json.dumps(dict(rep=rep, **result)), flush=True)


if __name__ == "__main__":
    main()
