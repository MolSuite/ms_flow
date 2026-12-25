"""`ShardPages` and `ShardLookup` against the rows themselves: every answer is what a scan would give."""
import json
import random

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pytest

from ms_flow.core.data import container
from ms_flow.strata import IdSet, ShardLookup, ShardPages, decode_shard, encode_shard, shards_with_ids

SCHEMA = pa.schema([("id", pa.int64()), ("kind", pa.string()), ("value", pa.int64())])


class Pages(ShardPages):
    """Rows of one kind. A shard's facets are `[kind, how many]`."""

    def __init__(self, files, kind=None):
        super().__init__()
        self.kind = kind
        self.opened = []
        self.loaded = self._load_shards(files, lambda facet: sum(n for k, n in facet if kind in (None, k)))
        if self.loaded is not None:
            self._set_shards(self.loaded[0])

    def _scan(self, sources, columns=None):
        for _cid, file, entries in sources:
            for entry in entries:
                self.opened.append((str(file.path), entry["shard"]))
                table = file.read([entry])
                if self.kind is not None:
                    table = table.filter(pc.equal(table["kind"], self.kind))
                yield table if columns is None else table.select(["id", *columns])


def make_file(path, shards, *, compact=False):
    """A container of `shards` (lists of rows) and its catalog row."""
    out = container.Appender.create(path, SCHEMA)
    for at, rows in enumerate(shards):
        table = pa.Table.from_pylist(rows, schema=SCHEMA)
        kinds = pc.value_counts(table["kind"].combine_chunks()).to_pylist()
        facts = {"first_id": rows[0]["id"], "last_id": rows[-1]["id"],
                 "facets": [[k["values"], k["counts"]] for k in kinds]}
        meta = json.dumps(facts, separators=(",", ":") if compact else None)
        out.commit([container.encode(SCHEMA, table.to_batches(), {
            "base_id": at, "slot_count": len(rows), "n_records": len(rows), "meta": meta})])
    return {"id": hash(str(path)) & 0xFFFF, "path": str(path), "location": "", "ready": True, "n_retired": 0,
            "n_rows": len(shards), "n_records": sum(map(len, shards))}


@pytest.fixture(params=[False, True], ids=["common layout", "any other JSON"])
def data(request, tmp_path):
    """Shards of consecutive id ranges, some with holes, dealt out of order to two containers."""
    rng = random.Random(7)
    shards, at = [], 1
    for _ in range(12):
        ids = range(at, at + rng.randint(3, 20))
        at = ids[-1] + rng.randint(1, 5)
        holes = rng.random() < 0.5
        shards.append([{"id": i, "kind": rng.choice("ab"), "value": i * 10}
                       for i in ids if not (holes and ids[0] < i < ids[-1] and rng.random() < 0.4)])
    rows = [row for shard in shards for row in shard]
    rng.shuffle(shards)
    files = [make_file(tmp_path / "one.arrows", shards[:7], compact=request.param),
             make_file(tmp_path / "two.arrows", shards[7:], compact=request.param)]
    return files, rows


@pytest.mark.parametrize("kind", [None, "a"])
def test_pages_counts_and_ids_are_those_of_a_scan(data, kind):
    files, rows = data
    rng = random.Random(3)
    rows = [row for row in rows if kind in (None, row["kind"])]
    ids = [row["id"] for row in rows]
    drop, keep = (set(rng.sample(ids, len(ids) // 3)) for _ in range(2))
    pages = Pages(files, kind)
    for index, left in (
        (pages, rows),
        (pages.without(IdSet.from_ids(drop)), [r for r in rows if r["id"] not in drop]),
        (pages.within(IdSet.from_ids(keep)), [r for r in rows if r["id"] in keep]),
        (pages.without(IdSet.from_ids(drop)).within(IdSet.from_ids(keep)), [r for r in rows if r["id"] in keep - drop]),
        (pages.within(IdSet.from_ids(keep)).without(IdSet.from_ids(drop)), [r for r in rows if r["id"] in keep - drop]),
    ):
        assert index.total == len(left)
        for offset in (0, 1, 13, len(left) - 1, len(left), len(left) + 5):
            assert index.page(offset, 9) == left[offset:offset + 9]
        assert index.ids().ids().tolist() == [r["id"] for r in left]
        for identifier in (0, ids[0], ids[len(ids) // 2], ids[-1], ids[-1] + 9):
            assert index.offset_after(identifier) == sum(r["id"] <= identifier for r in left)
    assert sorted((r for t in pages.batches(["value"]) for r in t.to_pylist()), key=lambda r: r["id"]) == [
        {"id": r["id"], "value": r["value"]} for r in rows]


def test_ids_with_a_predicate_with_progress_and_from_a_few(data):
    files, rows = data
    pages = Pages(files)
    big = [r["id"] for r in rows if r["value"] > 400]
    said = []
    found = pages.ids(columns=("value",), predicate=lambda t: pc.greater(t["value"], 400),
                      progress=lambda done, total, partial: said.append((done, total, len(partial()))))
    assert found.ids().tolist() == big
    assert said[-1] == (len(rows), len(rows), len(big))
    few = IdSet.from_ids(big[::5])  # a short `keep` takes its own path
    assert pages.ids(keep=few, columns=("value",), predicate=lambda t: pc.greater(t["value"], 400)).ids().tolist() == big[::5]
    assert not Pages([]).ids() and Pages([]).total == 0 and Pages([]).page(0, 5) == []


def test_a_dense_shard_is_answered_without_being_read(tmp_path):
    rows = [[{"id": i, "kind": "a", "value": i} for i in range(at, at + 5)] for at in (1, 6, 11)]
    pages = Pages([make_file(tmp_path / "x.arrows", rows)])
    assert pages.ids().ids().tolist() == list(range(1, 16))
    assert pages.opened == []
    assert [r["id"] for r in pages.page(6, 3)] == [7, 8, 9]
    assert len(pages.opened) == 1


def test_a_page_reads_the_neighbours_of_a_container_in_one_go(tmp_path):
    shards = [[{"id": i, "kind": "a", "value": i} for i in range(at, at + 4)] for at in range(1, 25, 4)]
    files = [make_file(tmp_path / "one.arrows", [shards[0], shards[1], shards[4], shards[5]]),
             make_file(tmp_path / "two.arrows", shards[2:4])]
    pages, runs = Pages(files), []
    scan = pages._scan
    def spy(sources, columns=None):
        for source in sources:
            runs.append(len(source[2]))
            yield from scan([source], columns)
    pages._scan = spy
    assert [row["id"] for row in pages.page(0, 24)] == list(range(1, 25))
    assert runs == [2, 2, 2]


def test_the_shards_of_a_few_ids_are_those_whose_range_holds_them(tmp_path):
    spans = [(20, 24), (1, 4), (10, 14)]
    row = make_file(tmp_path / "one.arrows", [[{"id": i, "kind": "a", "value": i} for i in range(a, b + 1)]
                                              for a, b in spans])
    for ids in ([4], [5, 9, 15], [1, 24], [0, 12, 30], []):
        assert shards_with_ids(row, np.array(ids, dtype=np.int64)).tolist() == [
            at for at, (a, b) in enumerate(spans) if any(a <= i <= b for i in ids)]


def test_an_index_that_cannot_page_is_refused(tmp_path):
    rows = [[{"id": i, "kind": "a", "value": i} for i in range(at, at + 5)] for at in (1, 4)]
    overlap = make_file(tmp_path / "overlap.arrows", rows)
    assert Pages([overlap]).loaded is None
    alone = make_file(tmp_path / "alone.arrows", rows[:1])
    assert Pages([{**alone, "location": "far"}]).loaded is None  # not on this machine
    assert Pages([{**alone, "ready": False}]).loaded is None
    out = container.Appender.create(tmp_path / "bare.arrows", SCHEMA)
    out.commit([container.encode(SCHEMA, pa.Table.from_pylist(rows[0], schema=SCHEMA).to_batches(),
                                 {"base_id": 0, "slot_count": 5, "n_records": 5})])
    assert Pages([{**alone, "path": str(tmp_path / "bare.arrows")}]).loaded is None  # names no facets


def test_a_retired_shard_leaves_the_pages(tmp_path):
    path = tmp_path / "x.arrows"
    file = make_file(path, [[{"id": i, "kind": "a", "value": i} for i in range(at, at + 5)] for at in (1, 6)])
    assert Pages([file]).total == 10
    out = container.Appender(path)
    out.retire([0])
    assert [r["id"] for r in Pages([{**file, "n_retired": 1}]).page(0, 50)] == [6, 7, 8, 9, 10]


def test_lookup_reads_only_the_shards_that_hold_the_ids(tmp_path, monkeypatch):
    path = tmp_path / "x.arrows"
    table = lambda ids: pa.table({"id": list(ids), "kind": ["a"] * len(ids), "value": [i * 10 for i in ids]}, schema=SCHEMA)
    out = container.Appender.create(path, SCHEMA)
    # the third overlaps the first two; the last is empty
    out.commit([encode_shard(table(ids), base_id=n, meta={"stage": n})
                for n, ids in enumerate((range(0, 100, 2), range(200, 300), [1, 250, 401], []))])
    read = []
    real = container.read_table
    monkeypatch.setattr(container, "read_table", lambda *a, **k: read.append(a[2][0]["shard"]) or real(*a, **k))
    lookup = ShardLookup(path)
    assert sorted(lookup.lookup(pa.array([4, 5, 401]))["id"].to_pylist()) == [4, 401]
    assert sorted(read) == [0, 1, 2]
    assert lookup.lookup(pa.array([6]))["value"].to_pylist() == [60]
    assert len(read) == 3  # held
    assert lookup.lookup(pa.array([], pa.int64())).num_rows == lookup.lookup(pa.array([999])).num_rows == 0
    assert lookup.overlaps(150, 200) and not lookup.overlaps(402, 900)
    only = ShardLookup(path, include=lambda meta: meta["stage"] == 1)
    assert only.lookup(pa.array([4, 250]))["id"].to_pylist() == [250]


def test_an_encoded_shard_travels_and_is_read_by_columns():
    table = pa.table({"id": [3, 9], "kind": ["a", "b"], "value": [1, None]}, schema=SCHEMA)
    attrs, data = encode_shard(table, base_id=5, meta={"k": 1})
    assert json.loads(attrs["meta"]) == {"k": 1, "first_id": 3, "last_id": 9}
    assert decode_shard(SCHEMA, data) == table
    assert decode_shard(SCHEMA, data, ["value"]) == table.select(["value"])
