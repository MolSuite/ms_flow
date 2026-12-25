"""Pages and id sets over non-overlapping ranges in Strata shard indexes."""
from __future__ import annotations

import copy
import json
from collections import OrderedDict, defaultdict
from itertools import chain, groupby
from threading import Lock
from typing import Self

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from ms_flow.core.data.idset import IdSet
from ms_flow.core.data.versioned import _TableFile


# Parse the common layout in Arrow. Other JSON layouts go through the object parser.
_META_FIELDS = ('{"first_id": ', '"last_id": ', '"facets": ')


def _shard_facts(index: pa.Table):
    """``(first, last, facets)`` of each row of a container index: two int64 arrays and the facets
    as JSON text. None when a shard names no facets. Vectorized (string kernels, no regex): an
    index holds thousands of shards and this runs on a reader thread that shares the GIL with the GUI."""
    meta = pc.fill_null(index["meta"], "")
    parts = pc.split_pattern(meta, ", ", max_splits=2)
    fields = []
    if pc.all(pc.equal(pc.list_value_length(parts), 3)).as_py() and pc.all(pc.ends_with(meta, "}")).as_py():
        for at, prefix in enumerate(_META_FIELDS):
            part = pc.list_element(parts, at)
            if not pc.all(pc.starts_with(part, prefix)).as_py():
                break
            fields.append(pc.utf8_slice_codeunits(part, len(prefix)))
    if len(fields) == 3:
        try:
            first, last = (pc.cast(field, pa.int64()).to_numpy(zero_copy_only=False) for field in fields[:2])
        except pa.ArrowInvalid:
            pass
        else:
            return first, last, pc.utf8_slice_codeunits(fields[2], 0, -1)
    first, last, facets = [], [], []
    for text in meta.to_pylist():
        summary = json.loads(text or "{}")
        if "facets" not in summary:
            return None
        first.append(summary["first_id"])
        last.append(summary["last_id"])
        facets.append(json.dumps(summary["facets"]))
    return np.array(first, dtype=np.int64), np.array(last, dtype=np.int64), pa.chunked_array([facets], pa.string())


_PARSED: OrderedDict = OrderedDict()  # (index file as on disk, n_rows, n_retired) -> its live shards as arrays
_PARSED_LOCK = Lock()
_PARSED_MAX = 1024  # ponytail: ~4k shards x 7 int64 each (~230 KB) a container; ~230 MB at 1024


def _container_shards(path, n_rows, n_retired):
    """A container's first ``n_rows`` index rows: the live ones as arrays (index row, id bounds,
    facet code into ``texts``, counts), or None when a shard names no facets. Kept while the index
    file is unchanged, so a container is parsed once, not at every table refresh; the index itself
    is read again only for the shards a page reads."""
    file = _TableFile(path)
    stat = file.sidecar.stat()
    key = (str(path), stat.st_ino, stat.st_mtime_ns, stat.st_size, int(n_rows), int(n_retired or 0))
    with _PARSED_LOCK:
        if key in _PARSED:
            _PARSED.move_to_end(key)
            return _PARSED[key]
    index = file.index.slice(0, n_rows)
    retired = index["retired"]
    retired = (pc.fill_null(retired, False) if retired.null_count else retired).to_numpy()
    live = np.flatnonzero(~retired)
    shards = {name: np.zeros(0, np.int64) for name in ("first", "last", "shard", "n_records", "n_dropped", "code")}
    shards["row"], shards["texts"] = live, []
    if len(live):
        index = index if len(live) == index.num_rows else index.take(live)
        facts = _shard_facts(index)
        if facts is None:
            shards = None
        else:
            shards["first"], shards["last"] = facts[0], facts[1]
            encoded = facts[2].dictionary_encode()
            offsets = np.cumsum([0, *(len(chunk.dictionary) for chunk in encoded.chunks)])
            shards["texts"] = [text for chunk in encoded.chunks for text in chunk.dictionary.to_pylist()]
            shards["code"] = np.concatenate([offset + chunk.indices.to_numpy(zero_copy_only=False)
                                             for offset, chunk in zip(offsets, encoded.chunks)]).astype(np.int64)
            for name in ("shard", "n_records", "n_dropped"):
                column = index[name]
                shards[name] = (pc.fill_null(column, 0) if column.null_count else column).to_numpy().astype(np.int64)
    with _PARSED_LOCK:
        _PARSED[key] = shards
        while len(_PARSED) > _PARSED_MAX:
            _PARSED.popitem(last=False)
    return shards


def shards_with_ids(row, ids: np.ndarray) -> np.ndarray | None:
    """The index rows of the live shards of a container (its `Table.files` row) whose id range holds
    one of ``ids`` (sorted), in file order; None when a shard does not say its range. The ranges are
    kept parsed: a lookup of a few ids does not go over the whole index again."""
    try:
        shards = _container_shards(row["path"], row["n_rows"], row["n_retired"])
    except KeyError:
        shards = None
    if shards is None:
        return None
    return shards["row"][np.searchsorted(ids, shards["first"]) < np.searchsorted(ids, shards["last"], "right")]


class ShardPages:
    """ID-ordered pages. A subclass provides the Arrow scan and the count for each facet."""

    def __init__(self):
        self._drop: IdSet | None = None
        self._keep: IdSet | None = None

    def _load_shards(self, files, count, *, allow_overlaps=False):
        """Build an index from each live shard's id bounds and application-defined facets."""
        containers, columns = [], defaultdict(list)
        codes: dict[str, int] = {}  # facet list (JSON text) -> its position in `facets`
        for row in files:
            if not row["n_records"]:
                continue
            if row["location"] or not row["ready"]:
                return None
            parsed = _container_shards(row["path"], row["n_rows"], row["n_retired"])
            if parsed is None:
                return None
            if not len(parsed["row"]):
                continue
            local = np.array([codes.setdefault(text, len(codes)) for text in parsed["texts"]], dtype=np.int64)
            columns["facet"].append(local[parsed["code"]])
            for name in ("first", "last", "row", "shard", "n_records", "n_dropped"):
                columns[name].append(parsed[name])
            columns["container"].append(np.full(len(parsed["row"]), len(containers)))
            columns["cid"].append(np.full(len(parsed["row"]), row["id"], dtype=np.int64))
            containers.append((row["id"], row["path"]))
        self._containers = containers
        if not containers:
            return {name: np.zeros(0, np.int64) for name in (
                "first", "last", "container", "row", "cid", "shard", "n_records", "n_dropped", "count")}, []
        shards = {name: np.concatenate(parts) for name, parts in columns.items()}
        facets = [json.loads(text) for text in codes]
        shards["count"] = np.array([count(facet) for facet in facets], dtype=np.int64)[shards["facet"]]
        order = np.argsort(shards["first"], kind="stable")
        shards = {name: values[order] for name, values in shards.items()}
        if not allow_overlaps and np.any(shards["last"][:-1] >= shards["first"][1:]):
            return None
        return shards, facets

    def _set_shards(self, shards):
        self._shards = shards
        self.last_ids = shards["last"]
        self.ends = np.cumsum(shards["count"])
        self.total = int(self.ends[-1]) if len(self.ends) else 0

    def ids(self, keep=None, columns=(), predicate=None, progress=None) -> IdSet:
        """The ids passing the filters, ``keep``, and the optional ``predicate`` over ``columns``.
        A shard whose every row passes and whose ids are dense is a range: it
        is not read unless ``predicate`` needs its columns. ``progress(done, total, found)``: rows
        read, and ``found()`` the ids that passed so far (an IdSet, built when called)."""
        shards = self._shards
        first, last, n = shards["first"], shards["last"], shards["n_records"]
        if not len(first):
            return IdSet()
        if self._keep is not None:
            keep = self._keep if keep is None else keep & self._keep
        hit = np.ones(len(first), dtype=bool) if keep is None else keep.counts(first, last + 1) > 0
        whole = hit & (predicate is None) & (shards["n_dropped"] == 0) & (last - first + 1 == n) & (shards["count"] == n)
        read = np.flatnonzero(hit & ~whole)
        if keep is not None and len(keep) <= 4096 and progress is None:
            picked = keep.ids()
            positions = np.searchsorted(last, picked)
            valid = positions < len(first)
            picked, positions = picked[valid], positions[valid]
            matches = [picked[whole[positions] & (first[positions] <= picked)]]
            for table in self._filtered(self._sources(read), columns=columns):
                if predicate is not None:
                    table = table.filter(predicate(table))
                ids = table["id"].to_numpy()
                matches.append(ids[keep.contains(ids)])
            return IdSet.from_ids(np.concatenate(matches))
        lo = int(first[0])
        mask = np.zeros(int(last[-1]) + 1 - lo, dtype=bool)
        for start, stop in zip(first[whole], last[whole]):
            mask[start - lo:stop - lo + 1] = True
        total, done = int(shards["count"][read].sum()), 0
        for table in self._filtered(self._sources(read), columns=columns):
            done += table.num_rows
            if predicate is not None:
                table = table.filter(predicate(table))
            mask[table["id"].to_numpy() - lo] = True
            if progress is not None:
                progress(done, total, lambda: IdSet.from_mask(mask.copy(), lo))
        found = IdSet.from_mask(mask, lo)
        return found if keep is None else found & keep

    def batches(self, columns):
        """Every row of the index (``id`` + ``columns``) as Arrow batches, one container after another:
        ids ascend inside a shard, not from one batch to the next."""
        return self._filtered(self._sources(range(len(self._shards["first"]))), columns=tuple(columns))

    def _sources(self, ks):
        """Shards at positions ``ks`` as page sources, each container's index read once."""
        rows = defaultdict(list)
        for k in ks:
            rows[int(self._shards["container"][k])].append(int(self._shards["row"][k]))
        for at, picked in rows.items():
            cid, path = self._containers[at]
            file = _TableFile(path)
            yield cid, file, file.index.take(picked).to_pylist()

    def _source_of(self, shards, k):
        """The shard at position ``k`` as a page source; its index entry is built here."""
        cid, path = self._containers[shards["container"][k]]
        file = _TableFile(path)
        return cid, file, file.index.slice(int(shards["row"][k]), 1).to_pylist()

    def _filtered(self, sources, columns=None):
        for table in self._scan(sources, columns):
            if self._drop is not None or self._keep is not None:
                ids = table["id"].to_numpy()
                keep = np.ones(len(ids), dtype=bool) if self._keep is None else self._keep.contains(ids)
                if self._drop is not None:
                    keep &= ~self._drop.contains(ids)
                table = table.filter(pa.array(keep))
            yield table

    def without(self, drop: IdSet) -> Self:
        """This index less the ids in ``drop``: per-shard counts from the bitsets, pages filtered by it."""
        if not drop:
            return self
        out = copy.copy(self)
        out._drop = drop if self._drop is None else self._drop | drop
        shards = dict(self._shards)
        # Only the shards ``drop`` touches are looked at; a shard whose rows all pass is a range.
        gone = self.ids(keep=drop).counts(shards["first"], shards["last"] + 1)
        shards["count"] = shards["count"] - gone
        out._set_shards(shards)
        return out

    def within(self, keep: IdSet) -> Self:
        """This index cut to the ids of ``keep`` it holds: per-shard counts from the bitset."""
        out = copy.copy(self)
        out._keep = keep if self._keep is None else self._keep & keep
        if self._drop is not None:
            out._keep = out._keep - self._drop
        shards = dict(self._shards)
        shards["count"] = out._keep.counts(shards["first"], shards["last"] + 1)
        out._set_shards(shards)
        return out

    def offset_after(self, identifier: int) -> int:
        at = int(np.searchsorted(self.last_ids, identifier, "right"))
        offset = int(self.ends[at - 1]) if at else 0
        if at == len(self.last_ids):
            return offset
        if identifier >= self._shards["first"][at]:
            for table in self._filtered([self._source_of(self._shards, at)]):
                offset += pc.sum(pc.less_equal(table["id"], identifier)).as_py() or 0
        return offset

    def page(self, offset: int, size: int) -> list[dict] | None:
        if offset >= self.total:
            return []
        at = int(np.searchsorted(self.ends, offset, "right"))
        leading = offset - (int(self.ends[at - 1]) if at else 0)
        wanted = []
        available = -leading
        for k in range(at, len(self.ends)):
            if not (count := int(self._shards["count"][k])):
                continue  # a filter's few rows: a short last page must not read every empty shard
            wanted.append(k)
            available += count
            if available >= size:
                break

        # Neighbours of one container are read together: what a read costs besides its rows (the
        # app's overlays, above all) is paid once, not per shard.
        runs = groupby(wanted, key=self._shards["container"].__getitem__)
        rows = []
        remaining = size
        for table in self._filtered(chain.from_iterable(self._sources(list(run)) for _, run in runs)):
            used = min(leading, table.num_rows)
            leading -= used
            page = table.slice(used, remaining)
            rows.extend(page.to_pylist())
            remaining -= page.num_rows
            if not remaining:
                break
        return rows if len(rows) == min(size, max(0, self.total - offset)) else None
