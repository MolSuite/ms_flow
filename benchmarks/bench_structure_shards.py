"""Measure grouped binary structures against point-addressable volumes."""
from __future__ import annotations

import argparse
from bisect import bisect_right
from collections import Counter
import json
from pathlib import Path
import random
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter

import numpy as np
import pyarrow as pa

from ms_flow.core.data import container as ipc
from ms_flow.core.database import ProjectStore
from ms_flow.payloads import Payload

MIB = 1 << 20
SCHEMA = pa.schema([("entity_id", pa.int64()), ("model_id", pa.int32()),
                    ("name", pa.string()), ("structure", pa.large_binary())])
META = pa.schema(list(SCHEMA)[:-1])


def ms(fn, *args):
    start = perf_counter()
    result = fn(*args)
    return (perf_counter() - start) * 1000, result


def percentile(values):
    return [round(float(p), 3) for p in np.percentile(values, [50, 95])]


def split(items, rows, byte_cap):
    offset, used = 0, 0
    for at, (_, data) in enumerate(items):
        if at > offset and (at - offset == rows or used + len(data) > byte_cap):
            yield offset, items[offset:at], used
            offset, used = at, 0
        used += len(data)
    if offset < len(items):
        yield offset, items[offset:], used


def encoded(schema, groups):
    for offset, group, _ in groups:
        batch = pa.record_batch(
            [pa.array(range(offset, offset + len(group)), pa.int64()),
             pa.array([1] * len(group), pa.int32()),
             pa.array([name for name, data in group]),
             *([pa.array([data for name, data in group], pa.large_binary())] if len(schema) == 4 else [])],
            schema=schema,
        )
        yield ipc.encode(schema, [batch], dict(base_id=offset, slot_count=len(group), n_records=len(group)))


def bench_ipc(root, items, positions, rows, cap):
    root.mkdir()
    path = root / "models.arrows"
    groups = list(split(items, rows, cap))
    def store():
        app = ipc.Appender.create(path, SCHEMA)
        for start in range(0, len(groups), 32):
            app.commit(encoded(SCHEMA, groups[start:start + 32]))
    write, _ = ms(store)
    info, index = ipc.read_index(path)
    starts = [r["base_id"] for r in index]
    timings = []
    raw_read = []
    for pos in positions:
        i = bisect_right(starts, pos) - 1
        row = index[i]
        read, table = ms(ipc.read_table, path, info, [row], ["structure"])
        elapsed, value = ms(lambda: table["structure"][pos - row["base_id"]].as_py())
        timings.append(read + elapsed)
        raw_read.append(groups[i][2] / MIB)
        assert value == items[pos][1]
    check = lambda path, info, index, cols: sum(t.num_rows for t in ipc.iter_tables(
        path, info, index, cols, max_bytes=8 * MIB))
    scan, total = ms(check, path, info, index, ["structure"])
    assert total == len(items)
    projected, total = ms(check, path, info, index, ["entity_id", "name"])
    assert total == len(items)
    sizes = [size for _, _, size in groups]
    return dict(mode="ipc", rows_target=rows, cap_mib=round(cap / MIB, 2), shards=len(index),
                max_rows=max(r["n_records"] for r in index), mean_rows=round(len(items)/len(index), 2),
                max_raw_mib=round(max(sizes)/MIB, 3),
                read_raw_mib=percentile(raw_read), bytes=path.stat().st_size + ipc.index_path(path).stat().st_size,
                write_ms=round(write, 3), point_ms=percentile(timings), scan_ms=round(scan, 3),
                projected_ms=round(projected, 3))


def bench_volumes(root, items, positions):
    db = ProjectStore()
    db.connect(root)
    try:
        store = db.payloads
        ids = []
        def write():
            for start in range(0, len(items), 64):
                with db.get_session() as s:
                    ids.extend(store.put(s, [Payload(data, kind="pdb", series="structures", codec="zstd")
                                             for _, data in items[start:start + 64]]))
                    s.commit()
        write_ms, _ = ms(write)
        timings = []
        for pos in positions:
            duration, value = ms(store.get, ids[pos])
            assert value == items[pos][1]
            timings.append(duration)
        scan, count = ms(lambda: sum(1 for _, data in store.iter_bytes(ids)))
        assert count == len(items)
        return dict(mode="volumes", write_ms=round(write_ms, 3), point_ms=percentile(timings), scan_ms=round(scan, 3),
                    bytes=sum(p.stat().st_size for p in (root / "volumes").glob("*.vol")))
    finally:
        db.disconnect()


def write_metadata(root, items):
    path = root / "metadata.arrows"
    app = ipc.Appender.create(path, META)
    app.commit(encoded(META, split(items, 256, 1 << 60)))
    info, index = ipc.read_index(path)
    samples = []
    for _ in range(30):
        dt, table = ms(ipc.read_table, path, info, index, ["entity_id", "name"])
        assert table.num_rows == len(items)
        samples.append(dt)
    return dict(mode="metadata", rows=len(items), scan_ms=percentile(samples),
                bytes=path.stat().st_size + ipc.index_path(path).stat().st_size)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--points", type=int, default=100)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--config", nargs="+", metavar="ROWS:MIB")
    args = parser.parse_args()
    items = [(path.stem, path.read_bytes()) for path in sorted(args.folder.rglob("*.pdb"))]
    if not items:
        parser.error("no .pdb files")
    sizes = [len(data) for _, data in items]
    counts = Counter(max(1, data.count(b"\nMODEL ")) for _, data in items)
    print(json.dumps(dict(mode="corpus", count=len(items), bytes=sum(sizes), models=dict(sorted(counts.items())),
                          sizes_b=list(map(int, np.percentile(sizes, [0, 50, 95, 100]))))), flush=True)
    configurations = [(n, 1 << 60) for n in (1, 4, 8, 16, 32, 64, 128, 256)]
    configurations += [(n, size * MIB) for n, size in ((8, 4), (8, 8), (16, 4), (16, 8), (32, 16))]
    if args.config:
        configurations = [(int(rows), int(cap) * MIB) for rows, cap in (x.split(":") for x in args.config)]
    for rep in range(args.repeat):
        rng = random.Random(74 + rep)
        positions = rng.sample(range(len(items)), min(args.points, len(items)))
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            print(json.dumps(dict(rep=rep, **write_metadata(root, items))), flush=True)
            print(json.dumps(dict(rep=rep, **bench_volumes(root / "volumes-reference", items, positions))), flush=True)
            order = configurations.copy()
            rng.shuffle(order)
            for rows, cap in order:
                with TemporaryDirectory(dir=root) as tmp2:
                    result = bench_ipc(Path(tmp2) / "test", items, positions, rows, cap)
                if cap > (1 << 30):
                    result["cap_mib"] = None
                print(json.dumps(dict(rep=rep, **result)), flush=True)
    if args.config:
        return
    short = sorted(items, key=lambda pair: len(pair[1]))[:len(items) // 5]
    positions = random.Random(198).sample(range(len(short)), min(args.points, len(short)))
    for rows in (16, 32, 64, 128):
        with TemporaryDirectory() as tmp:
            result = bench_ipc(Path(tmp) / "short", short, positions, rows, 4 * MIB)
        print(json.dumps(dict(profile="smallest_fifth", rows=len(short), **result)), flush=True)


if __name__ == "__main__":
    main()
