"""Keyed tables made of column groups: the columns written together are stored together.

A table is keyed by a non-negative integer ``id``. Its columns are split into declared groups. Each
group is a Strata collection: a write appends its rows to the group's open container, one shard
per id range (``span`` ids per shard, the same ranges in every group), with the shard number and
the columns it names in the shard's meta. A write adds to a few big files and never makes one of
its own. A read of several groups merges them shard by shard over sorted keys, with no hash join,
with memory bounded by one shard and one file open at a time.

The latest write wins per id and per column: a write that does not name a column leaves that
column as it was. Which ids a group holds is the union of its shards' keys, read once and then
only for the shards appended since. Deleted ids are rows of a tombstone collection: reads hide
them, and `repack` purges them. Writing an id that is still tombstoned is an error.

Small writes leave a range spread over many shards, and a read of it opens them all. A table
declared with ``join_after`` joins them while they are written (`GroupedTable.join_crowded`): once
a range is spread over more shards than that, its rows are appended as one shard that stands for
them. Nothing is rewritten in place, so a rollback leaves the shards as they were; the next
`repack` frees the bytes. It looks only at shards and bytes, never at what the columns mean.

Each group keeps a protocol, the app's JSON, which stays opaque here. `compare` says what changed
between two protocols, so the app can warn that results may be recalculated.
"""
from __future__ import annotations

import json
import logging
import os
import re
import threading
import zlib
from collections import OrderedDict, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from functools import partial
from pathlib import Path
from typing import Any, Iterator, Mapping, Sequence

import numpy as np
import pyarrow as pa

from ms_flow.core.data import catalog, container, segments
from ms_flow.core.data.encoded import BATCH_ROWS, KEY, EncodedTable, encode_ranges, in_order
from ms_flow.core.data.idset import IdSet

logger = logging.getLogger(__name__)

KIND = "grouped_table"
DOMAIN = "grouped"
FOLDER = "tables"
ACTIVE, INACTIVE = "active", "inactive"
DELETED = "#deleted"
SPAN = 1 << 16  # ids per shard: shard k holds ids [k * span, (k + 1) * span)
_READERS = min(8, os.cpu_count() or 1)  # shards `read` decodes at once
BUFFER_BYTES = 64 << 20  # a buffered writer commits when it holds this much

_CACHE: "OrderedDict[tuple, tuple]" = OrderedDict()  # (root, collection) -> (signature, entries, IdSet)
_RANGES: OrderedDict[tuple, tuple] = OrderedDict()  # the entries of a `_CACHE` state, by id range
_CACHE_LOCK = threading.Lock()
_CACHE_MAX = 64

JOIN_BYTES = 16 << 20  # a range holding more than this is never joined, nor much more in one write
_JOIN_SHARD = 16 << 10  # what opening one more shard counts as, in bytes
_ADDED: dict[tuple, dict[int, int]] = {}  # (root, collection) -> shards written per range since checked


def _root(project_db) -> Path:
    from ms_flow.core.database import resolve_project_store

    db_path = resolve_project_store(project_db).db_path
    if db_path is None:
        raise RuntimeError("grouped tables need a project on disk")
    return Path(db_path).parent


def _registry(project_db):
    from ms_flow.artifacts import ArtifactRegistry

    return ArtifactRegistry(project_db)


def compare(old: Mapping[str, Any] | None, new: Mapping[str, Any] | None) -> dict[str, tuple[Any, Any]]:
    """The keys whose values differ between two protocols: ``{key: (old, new)}``."""
    old, new = dict(old or {}), dict(new or {})
    return {key: (old.get(key), new.get(key)) for key in sorted(old.keys() | new.keys())
            if old.get(key) != new.get(key)}


def _dense(row) -> tuple[int, int] | None:
    """``(first, last)`` id of a shard holding every id between them (unique keys, its stats), else None."""
    lo, hi, n = row.get("stat_min"), row.get("stat_max"), row.get("n_records")
    if lo is None or hi is None or not n or int(hi) - int(lo) + 1 != int(n):
        return None
    return int(lo), int(hi)


class _Entry:
    """A shard of a group's containers: range ``k``, the columns it names (None: all)."""

    __slots__ = ("path", "info", "row", "k", "columns", "lo", "hi", "marks", "joined")

    def __init__(self, path, info, row):
        meta = json.loads(row["meta"] or "{}")
        self.path, self.info, self.row = path, info, row
        self.k = int(meta.get("k", 0))
        self.columns = None if meta.get("columns") is None else frozenset(meta["columns"])
        self.joined = meta.get("joined")  # {file name: shards}: it stands for those of its range
        self.lo = -np.inf if row.get("stat_min") is None else row["stat_min"]  # its first and last key
        self.hi = np.inf if row.get("stat_max") is None else row["stat_max"]
        self.marks = container.batch_marks(row)  # (offset, first key, crc) per batch, or None

    def names(self, column: str) -> bool:
        return self.columns is None or column in self.columns

    def holds(self, k: int, lo, hi) -> bool:
        """Whether it may hold keys of shard ``k`` in ``[lo, hi]``."""
        return self.k == k and self.lo <= hi and self.hi >= lo

    def touches(self, rows: np.ndarray) -> bool:
        """Whether any of ``rows`` (sorted ids) falls in its key range."""
        return bool(np.searchsorted(rows, self.lo, "left") < np.searchsorted(rows, self.hi, "right"))

    def picks(self, rows: np.ndarray) -> np.ndarray | None:
        """The batches that may hold any of ``rows`` (sorted ids); None: all of them (read whole)."""
        if self.marks is None or len(self.marks) == 1:
            return None
        rows = rows[np.searchsorted(rows, self.lo, "left"):np.searchsorted(rows, self.hi, "right")]
        at = np.unique(np.searchsorted(self.marks[:, 1], rows, "right") - 1)
        at = at[at >= 0]
        return None if len(at) == len(self.marks) else at


class GroupedTable:
    """A keyed table whose columns live in declared groups (``{group: schema}``)."""

    def __init__(self, project_db, name: str, groups: Mapping[str, pa.Schema | Sequence[pa.Field]], *,
                 span: int = SPAN, folder: str | None = None, join_after: int | None = None):
        """``join_after``: join an id range spread over more shards than this as it is written
        (None: only `repack` joins). For columns written little by little."""
        from ms_flow.core.database import resolve_project_store

        self.db, self.name, self.span = resolve_project_store(project_db), str(name), int(span)
        self.join_after = int(join_after) if join_after else None
        self.groups = {str(group): pa.schema(schema) for group, schema in groups.items()}
        self.group_of: dict[str, str] = {}
        for group, schema in self.groups.items():
            for field in schema:
                if field.name == KEY or field.name in self.group_of:
                    raise ValueError(f"column {field.name!r} is the key or in two groups")
                self.group_of[field.name] = group
        self.schema = pa.schema([pa.field(KEY, pa.int64()),
                                 *(field for schema in self.groups.values() for field in schema)])
        self.folder = Path(folder) if folder else Path(FOLDER) / re.sub(r"[^A-Za-z0-9._-]+", "_", self.name)
        self._pending: list | None = None  # buffered writes: [(group, table, columns)], oldest first
        self._pending_bytes = 0
        self._held_dead: IdSet | None = None

    # -- catalog -------------------------------------------------------------------------------

    def _kind(self, group: str, suffix: str = "") -> str:
        return f"{self.name}:{group}{suffix}"

    def _collection(self, group: str) -> str:
        return f"{self.name}:{group}"

    def _rows(self, artifact_kind: str):
        return sorted(_registry(self.db).find(entity_kind=KIND, artifact_kind=artifact_kind, status=ACTIVE),
                      key=lambda row: int(row.id))

    def _check(self, group: str) -> None:
        if group not in self.groups:
            raise KeyError(f"{self.name} has no group {group!r}")

    def _schema(self, group: str) -> pa.Schema:
        return pa.schema([pa.field(KEY, pa.int64())]) if group == DELETED else self.schema_of(group)

    def _version(self, group: str, *, create: bool = False) -> int | None:
        name = self._collection(group)
        ver = catalog.active_version_id(self.db, name)
        if ver is None and create:
            catalog.ensure_collection(self.db, name, domain=DOMAIN, mode="strata",
                                      directory=str(self.folder / group.lstrip("#")))
            ver = catalog.create_version(self.db, collection=name, step="init")
            catalog.activate_version(self.db, ver)
        return ver

    def _containers(self, group: str) -> tuple[int | None, tuple]:
        """``(version, ((id, path, n_rows), ...))``: what the catalog committed for the group."""
        ver = self._version(group)
        if ver is None:
            return None, ()
        marks = ",".join("?" * len(catalog.LIVE))
        with self.db.engine.connect() as conn:
            rows = conn.exec_driver_sql(
                "SELECT id, path, n_rows FROM ms_containers"
                f" WHERE role=? AND generation_id=? AND status IN ({marks}) ORDER BY id",
                (self._collection(group), int(ver), *catalog.LIVE)).all()
        return ver, tuple((int(i), str(path), int(n or 0)) for i, path, n in rows)

    def _state(self, group: str) -> tuple[tuple, list[_Entry], IdSet]:
        """``(signature, entries oldest first, ids they hold)``, kept per group and brought up to
        date from the catalog: a container that only grew is read from where the cache stopped."""
        sig = self._containers(group)
        key = (str(_root(self.db)), self._collection(group))
        with _CACHE_LOCK:
            hit = _CACHE.get(key)
        if hit is not None and hit[0] == sig:
            return hit
        out = (self._brought_up(sig, hit) if hit is not None and hit[0][0] == sig[0] else None) or self._brought_up(sig, None)
        if self.db.publication is None:  # a catalog seen inside one may still roll back
            with _CACHE_LOCK:
                _CACHE[key] = out
                _CACHE.move_to_end(key)
                while len(_CACHE) > _CACHE_MAX:
                    _CACHE.popitem(last=False)
        return out

    def _brought_up(self, sig: tuple, hit: tuple | None) -> tuple | None:
        """The state of ``sig`` from ``hit``, an older one of the same version (None: from nothing).
        None when ``hit`` cannot grow into it: a file shrank, or one went that still held rows."""
        from ms_flow.strata_layout import resolve_path

        old, entries, ids = hit if hit is not None else ((None, ()), [], IdSet())
        before = {cid: n for cid, _, n in old[1]}
        if any(before.get(cid, 0) > n for cid, _, n in sig[1]):
            return None
        gone = {os.path.basename(path) for cid, path, _ in old[1]} - {os.path.basename(path) for _, path, _ in sig[1]}
        added = []
        for cid, path, n_rows in sig[1]:
            first = before.get(cid, 0)
            if first >= n_rows:
                continue
            path = resolve_path(self.db, path)
            info, rows = container.read_index(path)
            added.append((path, info, [_Entry(path, info, row) for row in rows[first:n_rows] if not row["retired"]]))
        covered: dict[tuple[str, int], int] = {}
        for entry in (entry for *_file, new in added for entry in new if entry.joined):
            for name, n in entry.joined.items():
                covered[name, entry.k] = max(n, covered.get((name, entry.k), 0))
        entries = list(entries)
        if covered:
            def stands(entry):
                return entry.row["shard"] >= covered.get((os.path.basename(entry.path), entry.k), 0)

            entries = list(filter(stands, entries))
            added = [(path, info, list(filter(stands, new))) for path, info, new in added]
        if gone and any(os.path.basename(entry.path) in gone for entry in entries):
            return None
        for path, info, new in added:
            dense = [_dense(e.row) for e in new]
            if sparse := [e.row for e, d in zip(new, dense) if d is None]:
                keys = container.read_table(path, info, sparse, [KEY])[KEY]
                ids = ids | IdSet.from_ids(keys.to_numpy())
            if ranges := [d for d in dense if d is not None]:  # no read: the stats say every id
                ids = ids | IdSet.from_ids(np.concatenate([np.arange(lo, hi + 1) for lo, hi in ranges]))
            entries += new
        return sig, entries, ids

    def _by_range(self, group: str, entries: list[_Entry]) -> tuple[dict[int, list[_Entry]], np.ndarray]:
        """``entries`` of a `_state` per id range, and the ranges in order: made once per state, so
        a small read of a table of many shards does not go over all of them."""
        key = (str(_root(self.db)), self._collection(group))
        with _CACHE_LOCK:
            hit = _RANGES.get(key)
        if hit is not None and hit[0] is entries:
            return hit[1:]
        of: dict[int, list[_Entry]] = defaultdict(list)
        for entry in entries:
            of[entry.k].append(entry)
        out = dict(of), np.array(sorted(of), dtype=np.int64)
        with _CACHE_LOCK:
            _RANGES[key] = (entries, *out)
            _RANGES.move_to_end(key)
            while len(_RANGES) > _CACHE_MAX:
                _RANGES.popitem(last=False)
        return out

    def deltas(self, group: str) -> int:
        """What a `repack` would clean: shards holding rows no read can see (deleted, or written
        again later), and those a joined one stands for."""
        sig, entries, _ = self._state(group)
        return self._covered(sig, entries) + sum(1 for cut in self._dead_rows(group, entries, self.deleted()) if cut)

    @staticmethod
    def _covered(sig: tuple, entries: list[_Entry]) -> int:
        """How many committed shards no read opens."""
        return sum(n for *_file, n in sig[1]) - len(entries)

    def crowding(self) -> int:
        """The most shards one id range is spread over, in any group: what a read of it opens."""
        most = 0
        for group in self.groups:
            ranges = np.array([entry.k for entry in self._state(group)[1]], dtype=np.int64)
            most = max(most, int(np.unique(ranges, return_counts=True)[1].max()) if len(ranges) else 0)
        return most

    def version(self) -> tuple:
        """Changes with any write, delete, repack or protocol: comparable, not ordered."""
        protocols = tuple(sorted(int(row.id) for row in _registry(self.db).find(entity_kind=KIND, status=ACTIVE)
                                 if row.artifact_kind.startswith(f"{self.name}:")))
        return (protocols, *(self._containers(group) for group in (*self.groups, DELETED)))

    def written_since(self, version: tuple, columns: Sequence[str], *, deletes: bool = False) -> IdSet | None:
        """The ids written to any of ``columns`` since ``version``, when everything since is
        appended writes; None when anything else changed (a delete, a repack, a protocol).
        ``deletes=True``: deletes since are allowed too (the caller drops `deleted` itself)."""
        now = self.version()
        if now[0] != version[0] or len(now) != len(version) or (now[-1] != version[-1] and not deletes):
            return None
        out = IdSet()
        for group, (old_ver, old), (new_ver, new) in zip(self.groups, version[1:-1], now[1:-1]):
            if old_ver != new_ver and old:
                return None
            if old == new:
                continue
            # The key is in every group: a row appended to any of them is written to `KEY`.
            wanted = KEY in columns or any(self.group_of.get(name) == group for name in columns)
            entries = self._appended(new, {cid: n for cid, _, n in old}, read=wanted)
            if entries is None:
                return None
            files = {os.path.basename(path) for _, path, _ in new}
            for entry in entries:
                if entry.joined and files >= entry.joined.keys():
                    continue  # it changed no value: the shards it stands for say what was written
                # (those of a file gone since cannot: all its rows count as written, some may not be)
                if KEY in columns or any(entry.names(name) for name in columns if self.group_of.get(name) == group):
                    keys = container.read_table(entry.path, entry.info, [entry.row], [KEY])[KEY]
                    out = out | IdSet.from_ids(keys.to_numpy())
        return out

    def _appended(self, live: tuple, before: Mapping[int, int], *, read: bool = True) -> list[_Entry] | None:
        """The shards of ``live`` containers written past the row counts in ``before``. None when one
        shrank, or is gone and not because its rows moved to another (`_move`)."""
        from ms_flow.strata_layout import resolve_path

        gone = set(before) - {cid for cid, _, _ in live}
        if gone:
            with self.db.engine.connect() as conn:
                moved = conn.exec_driver_sql(
                    f"SELECT count(*) FROM ms_containers WHERE status=? AND id IN ({','.join('?' * len(gone))})",
                    (catalog.RETAINED, *map(int, gone))).scalar()
            if moved != len(gone):
                return None
        out = []
        for cid, path, n in live:
            start = before.get(cid, 0)
            if start > n:
                return None
            if read and start < n:
                path = resolve_path(self.db, path)
                info, rows = container.read_index(path)
                out += [_Entry(path, info, row) for row in rows[start:n] if not row["retired"]]
        return out

    def presence(self, group: str) -> IdSet:
        """Every id the group holds a row for (deleted ones included until a repack)."""
        self._check(group)
        return self._state(group)[2]

    def deleted(self) -> IdSet:
        return self._state(DELETED)[2]

    def ids(self) -> IdSet:
        """Every live id: held by some group, not deleted."""
        out = IdSet()
        for group in self.groups:
            out = out | self.presence(group)
        return out - self.deleted()

    def copy_group_from(self, source: GroupedTable, group: str, ids: IdSet) -> bool:
        """Copy selected IDs into an unused group, decoding only partially selected shards."""
        self._check(group)
        if source.span != self.span or source.groups.get(group) != self.groups[group]:
            return False
        role = source._collection(group)
        version = source._version(group)
        if version is None:
            return True
        spec = catalog.shard_spec(role=role, generation_id=version)
        files = list(catalog.files(source.db, replace(spec, fields=(*spec.fields, "n_shards_excluded"))))
        if any(row["location"] or row["status"] not in catalog.READABLE for row in files):
            return False
        ids = ids - source.deleted()
        _, entries, held = source._state(group)
        if not ids & held:
            return True
        outside = held - ids
        with self.db.publish():
            if self._version(group) is not None or self.deleted():
                return False
            # a copy has another name, so a shard moved out of a segment would no longer hide what it stands for
            if not outside and not any(segments.is_segment(row["path"]) for row in files) and catalog.copy_committed_files(
                self.db, files, role=self._collection(group),
                destination=lambda: self._copy_destination(group),
            ):
                return True
            self._copy_selected_shards(group, entries, ids, outside)
        return True

    def _copy_destination(self, group: str):
        version = self._version(group, create=True)
        return version, self._version_folder(group, version)

    def _copy_selected_shards(self, group, entries, ids, outside):
        version, folder = self._copy_destination(group)
        schema = path = None
        pending, size = [], 0
        with catalog.ContainerWriter(self.db, folder, generation_id=version, role=self._collection(group),
                                     append_in_publication=True) as writer:
            for entry in entries:
                lo, end = entry.k * self.span, (entry.k + 1) * self.span
                if not ids.count(lo, end):
                    continue
                if path != entry.path:
                    new_schema = container.read_schema(entry.path, entry.info)
                    if pending and not new_schema.equals(schema, check_metadata=True):
                        writer.commit_shards(schema, pending)
                        pending, size = [], 0
                    path, schema = entry.path, new_schema
                if outside.count(lo, end):
                    keys = container.read_table(path, entry.info, [entry.row], [KEY])[KEY]
                    keep = ids.contains(keys)
                    if not keep.any():
                        continue
                    if not keep.all():
                        table = container.read_table(path, entry.info, [entry.row]).filter(pa.array(keep))
                        encoded, = encode_ranges(table, self.span, entry.columns)
                    else:
                        encoded = entry.row, container.read_raw(path, entry.row)
                else:
                    encoded = entry.row, container.read_raw(path, entry.row)
                pending.append(encoded)
                size += len(encoded[1])
                if size >= BUFFER_BYTES or len(pending) >= catalog.MAX_SHARDS:
                    writer.commit_shards(schema, pending)
                    pending, size = [], 0
            if pending:
                writer.commit_shards(schema, pending)

    def protocol(self, group: str) -> dict[str, Any] | None:
        self._check(group)
        rows = self._rows(self._kind(group, "#protocol"))
        return json.loads(rows[-1].metadata_json or "{}").get("protocol") if rows else None

    def set_protocol(self, group: str, protocol: Mapping[str, Any]) -> dict[str, tuple[Any, Any]]:
        """Keep ``protocol`` as the group's; returns what changed (`compare`) from the previous one."""
        changed = compare(previous := self.protocol(group), protocol)
        if previous is None or changed:
            registry = _registry(self.db)
            with self.db.publish():
                for row in self._rows(self._kind(group, "#protocol")):
                    registry.update_artifact(int(row.id), status=INACTIVE)
                registry.register(entity_kind=KIND, artifact_kind=self._kind(group, "#protocol"), status=ACTIVE,
                                  metadata={"protocol": dict(protocol)})
        return changed

    # -- writes --------------------------------------------------------------------------------

    def _append(self, group: str, version_id: int, table: pa.Table, columns: Sequence[str] | None,
                *, segment: str = "") -> None:
        """``table`` (sorted, unique keys, the group's full schema) as one shard per id range. With
        a ``segment``, the ranges that come whole still go to the group's own container."""
        self._add(group, version_id, encode_ranges(table, self.span, columns), table[KEY].to_numpy(), segment)

    def _add(self, group: str, version_id: int, entries: list, ids: np.ndarray, segment: str) -> None:
        """Append encoded shards, which hold ``ids``."""
        held = self._in_segments(group)
        if held:  # a segment is read after the container: a row of these ids there would hide this write
            keys = IdSet.from_ids(ids)
            if keys & self._state(group)[2]:
                self._move(group, version_id, {e.k for e in held
                                               if keys.count(int(e.lo), int(e.hi) + 1) and self._keys(e) & keys}, held)
        if segment:
            small, whole = [], []
            for row, data in entries:
                (whole if row["n_records"] >= self._whole or len(data) >= segments.WHOLE_BYTES else small).append((row, data))
            self._commit(group, version_id, small, segment=segment)
            entries = whole
        self._commit(group, version_id, entries)

    @property
    def _whole(self) -> int:
        """The rows that make a shard worth keeping as it is."""
        return min(self.span, BATCH_ROWS)

    def _version_folder(self, group: str, version_id: int) -> Path:
        return _root(self.db) / self.folder / group.lstrip("#") / f"v{int(version_id)}"

    def _segment_files(self, group: str, segment: str = "") -> list[dict]:
        version = self._version(group)
        if version is None:
            return []
        owner = segments.segment_folder(self._version_folder(group, version), segment) if segment else None
        return [row for row in catalog.files(self.db, catalog.shard_spec(role=self._collection(group), generation_id=version))
                if not row["location"] and segments.is_segment(row["path"])
                and (owner is None or Path(row["path"]).parent == owner)]

    def _in_segments(self, group: str) -> list[_Entry]:
        """The live shards that are still in some job's segment, oldest first."""
        if not any(segments.is_segment(path) for _, path, _ in self._containers(group)[1]):
            return []
        return [entry for entry in self._state(group)[1] if segments.is_segment(entry.path)]

    def has_segments(self, group: str) -> bool:
        """Whether a group's active version has sealed segments awaiting local maintenance. An open
        one (its job still running, or abandoned until the project is next opened) does not hold
        back ordinary tidying."""
        return any(row["status"] == catalog.SEALED for row in self._segment_files(group))

    def seal_segment(self, group: str, segment: str) -> None:
        """Freeze the job's published files. A later write to this segment starts a new file."""
        if not segment:
            raise ValueError("a segment owner is required")
        with self.db.publish():
            for row in self._segment_files(group, segment):
                if row["status"] == catalog.READY:
                    catalog.seal(self.db, row["id"])

    def fold_segments(self, group: str) -> int:
        """While jobs run: move to the group's container the id ranges their segments hold enough
        of (`segments.ripe`), about JOIN_BYTES at a time. How many ranges. Call it after a write,
        outside its publication: a failure here loses nothing."""
        self._check(group)
        held = self._in_segments(group)
        if len(held) < segments.FOLD_SHARDS:
            return 0
        due = self._portion(segments.ripe(held, self._whole), held)
        if due:
            with self.db.publish():
                self._move(group, self._version(group), due, self._in_segments(group))
        return len(due)

    def compact_segments(self, group: str) -> int:
        """Move everything the sealed segments hold to the group's container, full ranges or not.
        How many files it emptied: they stay on disk for the readers that hold their paths, until
        `release_retained_segments`."""
        self._check(group)
        emptied = 0
        while sealed := {row["path"] for row in self._segment_files(group) if row["status"] == catalog.SEALED}:
            held = self._in_segments(group)
            due = self._portion(sorted({entry.k for entry in held if str(entry.path) in sealed}), held)
            with self.db.publish():
                n = self._move(group, self._version(group), due, self._in_segments(group))
            emptied += n
            if not due and not n:
                break
        return emptied

    @staticmethod
    def _portion(ranges: Sequence[int], held: list[_Entry]) -> set[int]:
        """The first of ``ranges`` that make about JOIN_BYTES of reading."""
        cost: dict[int, int] = defaultdict(int)
        for entry in held:
            cost[entry.k] += entry.row["length"] + _JOIN_SHARD
        out, spent = set(), 0
        for k in ranges:
            if spent >= JOIN_BYTES:
                break
            out.add(k)
            spent += cost[k]
        return out

    def _move(self, group: str, version_id: int, ranges: set[int], held: list[_Entry]) -> int:
        """Append to the group's container one shard for each of ``ranges``, with every row the
        segments hold of it (``held``: their live shards), which it stands for from then on; and
        retire the sealed segments left with no live shard. How many. Inside a publication."""
        names = self.groups[group].names
        written = {os.path.basename(path): n for _, path, n in self._containers(group)[1]}
        of: dict[int, list[_Entry]] = defaultdict(list)
        for entry in held:
            if entry.k in ranges:
                of[entry.k].append(entry)
        moved = []
        for k, live in sorted(of.items()):
            shard = self._shard({group: live}, k, names)  # a segment holds complete rows: one set of keys
            table = pa.Table.from_arrays([pa.array(shard[names[0]][0]), *(shard[name][1] for name in names)],
                                         schema=self._schema(group))
            moved += encode_ranges(table, self.span, joined={name: written[name] for name in {
                os.path.basename(entry.path) for entry in live}})
        self._commit(group, version_id, moved)
        left = {str(entry.path) for entry in held if entry.k not in ranges}
        empty = [row for row in self._segment_files(group)
                 if row["status"] == catalog.SEALED and str(row["path"]) not in left]
        for row in empty:  # its path stays good for the read plans and row locations that hold it
            catalog.update_file(self.db, row["id"], status=catalog.RETAINED, generation_id=None)
        return len(empty)

    def _commit(self, group: str, version_id: int, entries: list, *, segment: str = "") -> None:
        if not entries:
            return
        folder = self._version_folder(group, version_id)
        if segment:
            folder = segments.segment_folder(folder, segment)
        folder.mkdir(parents=True, exist_ok=True)
        with catalog.ContainerWriter(self.db, folder, generation_id=version_id, role=self._collection(group),
                                     append_in_publication=True, isolated=bool(segment)) as writer:
            writer.commit_shards(self._schema(group), entries,
                                 max_bytes=segments.SEGMENT_BYTES if segment else catalog.MAX_BYTES)

    def write(self, group: str, table: pa.Table | Mapping[str, Any], *, segment: str = "") -> int:
        """Append ``table`` to ``group``: the key and any of its columns (the others keep their
        values). A key given twice keeps its last row. Returns the rows written.
        ``segment``: the job these small writes belong to (`segments`); complete rows, unbuffered."""
        self._check(group)
        schema = self.groups[group]
        table = table if isinstance(table, pa.Table) else pa.table(dict(table))
        columns = [name for name in table.column_names if name != KEY]
        if segment and (self._pending is not None or set(columns) != set(schema.names)):
            raise ValueError("a segment requires complete, unbuffered rows")
        if unknown := set(columns) - set(schema.names):
            raise ValueError(f"{sorted(unknown)} are not columns of {self.name}:{group}")
        if not table.num_rows:
            return 0
        n = table.num_rows
        arrays = [table[KEY].cast(pa.int64())]
        for field in schema:
            if field.name in columns:
                array = table[field.name].cast(field.type)
                if not field.nullable and array.null_count:
                    raise ValueError(f"{field.name!r} does not allow nulls")
            else:
                array = pa.nulls(n, field.type)
            arrays.append(array)
        table = pa.Table.from_arrays(arrays, schema=self._schema(group))
        table = in_order(table)
        keys = table[KEY].to_numpy()
        if self._pending is not None:  # held writes: the tombstones read once (a delete refreshes them)
            if self._held_dead is None:
                self._held_dead = self.deleted()
            dead = self._held_dead
        else:
            dead = self.deleted()
        if dead and len(IdSet.from_ids(keys) & dead):
            raise ValueError("ids are not reused: some of these were deleted")
        named = None if set(columns) == set(schema.names) else tuple(sorted(columns))
        if self._pending is not None:
            self._pending.append((group, table, named))
            self._pending_bytes += table.nbytes
            if self._pending_bytes >= BUFFER_BYTES:
                self.flush()
            return table.num_rows
        with self.db.publish():
            version_id = self._version(group, create=True)
            self._append(group, version_id, table, named, segment=segment)
            if not segment:
                self._join_due(group, table[KEY])
        return table.num_rows

    def write_encoded(self, tables: EncodedTable | Sequence[EncodedTable], *, segment: str = "") -> int:
        """Append what workers encoded (`encode_table`) as it is, each to the group it names: only
        its schema, its ranges and its ids are looked at here. Of an id given twice, the later
        table wins. ``segment``: as in `write`. Returns the rows written."""
        parts: dict[str, list[EncodedTable]] = defaultdict(list)
        for table in (tables,) if isinstance(tables, EncodedTable) else tables:
            self._check(table.group)
            if table.span != self.span or table.schema != self._schema(table.group).serialize().to_pybytes():
                raise ValueError(f"not encoded as {self.name}:{table.group} is stored")
            if table.num_rows:
                parts[table.group].append(table)
        self.flush()
        with self.db.publish():
            dead = self.deleted()
            for group, found in parts.items():
                ids = np.concatenate([table.keys for table in found])
                if dead and dead.contains(ids).any():
                    raise ValueError("ids are not reused: some of these were deleted")
                self._add(group, self._version(group, create=True),
                          [entry for table in found for entry in table.entries], ids, segment)
                if not segment:
                    self._join_due(group, pa.chunked_array([pa.array(ids)]))
        return sum(table.num_rows for found in parts.values() for table in found)

    def buffered(self):
        """A context in which writes are held and committed together (`flush`, every
        BUFFER_BYTES and at the end): one container commit per group and one catalog transaction
        for many small writes, and their rows joined into big shards of small batches. Reads in
        it do not see what is held; a crash loses it (the caller marks work done after a flush)."""
        from contextlib import contextmanager

        @contextmanager
        def held():
            if self._pending is not None:  # nested: the outer one commits
                yield self
                return
            self._pending, self._pending_bytes, self._held_dead = [], 0, None
            try:
                yield self
                self.flush()
            finally:
                self._pending, self._pending_bytes, self._held_dead = None, 0, None
        return held()

    def flush(self) -> None:
        """Commit the held writes: per group, each run of writes naming the same columns as one
        table (the last write of an id wins), all in one catalog transaction."""
        if not self._pending:
            return
        pending, self._pending, self._pending_bytes = self._pending, [], 0
        runs: list[tuple[str, tuple | None, list]] = []
        last: dict[str, int] = {}
        for group, table, named in pending:
            at = last.get(group)
            if at is not None and runs[at][1] == named:
                runs[at][2].append(table)
            else:
                last[group] = len(runs)
                runs.append((group, named, [table]))
        with self.db.publish():
            for group, named, tables in runs:
                table = in_order(pa.concat_tables(tables)) if len(tables) > 1 else tables[0]
                self._append(group, self._version(group, create=True), table, named)
                self._join_due(group, table[KEY])

    def _join_due(self, group: str, keys: pa.ChunkedArray) -> None:
        """After a write of ``keys``: join the ranges that got more than ``join_after`` shards
        since they were last looked at."""
        if self.join_after is None:
            return
        key = (str(_root(self.db)), self._collection(group))
        ranges = np.unique(keys.to_numpy() // self.span).tolist()
        with _CACHE_LOCK:
            counts = _ADDED.setdefault(key, {})
            for k in ranges:
                counts[k] = counts.get(k, 0) + 1
            due = {k for k in ranges if counts[k] > self.join_after}
        if due:
            looked, _ = self.join_crowded(group, due)
            with _CACHE_LOCK:
                for k in looked:
                    counts.pop(k, None)

    def join_crowded(self, group: str, ranges: set[int] | None = None) -> tuple[set[int], int]:
        """Append as one shard each range (of ``ranges``, all by default) spread over more than
        ``join_after`` shards; it stands for them from then on. One call reads about JOIN_BYTES:
        ``(the ranges it looked at, how many it joined)``. A range over JOIN_BYTES is left as it is,
        and one whose small shards add little to a big one waits for more of them, so many tiny
        updates do not rewrite it each time."""
        self._check(group)
        looked: set[int] = set()
        if self.join_after is None:
            return looked | (ranges or set()), 0
        with self.db.publish():
            joined = []
            try:
                sig, entries, _ = self._state(group)
                rows_of = {os.path.basename(path): n for _, path, n in sig[1]}
                spread = defaultdict(list)
                for entry in entries:
                    if ranges is None or entry.k in ranges:
                        spread[entry.k].append(entry)
                reads = None
                spent = 0
                for k, live in spread.items():
                    sizes = [entry.row["length"] for entry in live]
                    total, n = sum(sizes), len(live)
                    if (n <= self.join_after or total > JOIN_BYTES
                            or (n <= 8 * self.join_after and 8 * (total - max(sizes)) < total)):
                        looked.add(k)
                        continue
                    if spent >= JOIN_BYTES:
                        continue  # the next write goes on
                    if reads is None:  # deleted rows too: only a repack purges them
                        reads, _, _ = self.read_plan(self.groups[group].names, deleted=True)
                    within = IdSet.from_ids(np.arange(k * self.span, (k + 1) * self.span))
                    names = {os.path.basename(entry.path) for entry in live}
                    for read in reads(within):
                        joined += encode_ranges(read(), self.span, joined={name: rows_of[name] for name in names})
                    spent += total + n * _JOIN_SHARD
                    looked.add(k)
            except (OSError, ValueError, pa.ArrowException):  # the rows are safe where they are
                logger.warning("could not join the small shards of %s:%s", self.name, group, exc_info=True)
                return looked | (ranges or set()), 0
            if joined:
                self._commit(group, sig[0], joined)
        return looked, len(joined)

    def delete(self, ids) -> int:
        """Delete ``ids`` from every group: hidden now, purged by the next `repack`. How many."""
        ids = ids if isinstance(ids, IdSet) else IdSet.from_ids(np.asarray(list(ids), dtype=np.int64))
        if not ids:
            return 0
        self.flush()
        with self.db.publish():
            self._append(DELETED, self._version(DELETED, create=True), pa.table({KEY: pa.array(ids.ids())}), None)
        self._held_dead = None
        return len(ids)

    # -- reads ---------------------------------------------------------------------------------

    def _shard(self, sources: Mapping[str, list[_Entry]], k: int,
               names: Sequence[str], lo=-np.inf, hi=np.inf, rows: np.ndarray | None = None) -> dict[str, tuple]:
        """Columns ``names`` over shard ``k``: ``{name: (sorted keys, values)}``, the latest write
        naming each column per key (values None when none does), skipping the entries with no key
        in ``[lo, hi]``, and with ``rows`` (sorted ids) the batches holding none of them. One
        file open at a time."""
        parts: dict[str, tuple[list, list]] = {name: ([], []) for name in names}

        def add(table, wanted):
            keys = table[KEY].to_numpy()
            for name in wanted:
                parts[name][0].append(keys)
                parts[name][1].append(table[name].combine_chunks())

        for group in dict.fromkeys(self.group_of[name] for name in names):
            mine = [name for name in names if self.group_of[name] == group]
            for entry in sources.get(group, ()):
                if (entry.holds(k, lo, hi) and (rows is None or entry.touches(rows))
                        and (wanted := [name for name in mine if entry.names(name)])):
                    picks = None if rows is None else entry.picks(rows)
                    if picks is None:
                        add(container.read_table(entry.path, entry.info, [entry.row], [KEY, *wanted]), wanted)
                    elif len(picks):
                        add(container.read_batches(entry.path, entry.info, entry.row, picks, [KEY, *wanted]), wanted)
        out: dict[str, tuple] = {}
        merged: dict[tuple, tuple] = {}
        for name, (keys, values) in parts.items():
            if not keys:
                out[name] = (np.zeros(0, np.int64), None)
            elif len(keys) == 1:
                out[name] = (keys[0], values[0])
            else:
                same = tuple(map(id, keys))  # columns written together: one merge of their keys
                if same not in merged:
                    joined = np.concatenate(keys)
                    order = np.argsort(joined, kind="stable")  # oldest first: the last of each key is the newest
                    joined = joined[order]
                    last = np.append(joined[1:] != joined[:-1], True)
                    merged[same] = joined[last], pa.array(order[last])
                out[name] = (merged[same][0], pa.concat_arrays(values).take(merged[same][1]))
        return out

    def batches(self, columns: Sequence[str] | None = None, *, ids: IdSet | None = None,
                deleted: bool = False) -> Iterator[pa.Table]:
        """One table per shard in id order: ``id`` and ``columns`` (all by default), a row per id
        some group of those columns holds (any group when ``columns`` is empty), null where a
        column has no value. ``ids`` narrows the rows and skips the shards it does not touch."""
        for read in self._reads(columns, ids, deleted):
            yield read()

    def _reads(self, columns: Sequence[str] | None, ids: IdSet | None, deleted: bool = False) -> list:
        reads, _presence, _dead = self.read_plan(columns, deleted=deleted)
        return list(reads(ids))

    def read_plan(self, columns: Sequence[str] | None = None, *, deleted: bool = False):
        """Plan repeated reads of one projection at the currently committed version.

        Returns a function producing one read per selected shard, the presence by group and the
        tombstones. Under concurrent writes, rebuild the plan when the project stamp changes.
        """
        columns = [name for name in (self.schema.names[1:] if columns is None else columns) if name != KEY]
        if unknown := [name for name in columns if name not in self.group_of]:
            raise ValueError(f"{unknown} are not columns of {self.name}")
        groups = list(dict.fromkeys(self.group_of[name] for name in columns)) or list(self.groups)
        sources, presence = {}, {}
        present = IdSet()
        for group in groups:
            _, sources[group], presence[group] = self._state(group)
            present = present | presence[group]
        dead = self.deleted()
        if not deleted:
            present = present - dead
        schema = pa.schema([self.schema.field(KEY), *(self.schema.field(name) for name in columns)])
        ranges = {group: self._by_range(group, entries) for group, entries in sources.items()}

        def read(k: int, rows: np.ndarray, scoped: bool) -> pa.Table:
            arrays = [pa.array(rows, pa.int64())]
            shard = self._shard({group: of[k] for group, (of, _) in ranges.items() if k in of}, k, columns, rows[0], rows[-1], rows if scoped else None)
            places: dict[int, pa.Array | None] = {}  # the columns of a write share their keys
            for name in columns:
                keys, values = shard[name]
                if values is None:
                    arrays.append(pa.nulls(len(rows), schema.field(name).type))
                    continue
                if id(keys) not in places:
                    if len(keys) == len(rows) and np.array_equal(keys, rows):
                        places[id(keys)] = None  # every row, in order
                    else:
                        at = np.searchsorted(keys, rows)
                        found = at < len(keys)
                        found[found] = keys[at[found]] == rows[found]
                        places[id(keys)] = pa.array(np.where(found, at, 0), mask=~found)
                at = places[id(keys)]
                arrays.append(values if at is None else values.take(at))
            return pa.Table.from_arrays(arrays, schema=schema)

        def reads(ids: IdSet | None):
            selected = present if ids is None else present & ids
            if not selected:
                return
            ends = selected.base // self.span, (selected.end + self.span - 1) // self.span
            for k in np.unique(np.concatenate([ks[slice(*np.searchsorted(ks, ends))] for _, ks in ranges.values()])).tolist():
                lo = k * self.span
                rows = selected.ids(lo, lo + self.span)
                if len(rows):
                    yield partial(read, k, rows, ids is not None)

        return reads, presence, dead

    def read(self, columns: Sequence[str] | None = None, *, ids: IdSet | None = None) -> pa.Table:
        """`batches` as one table (small reads), several shards at a time."""
        reads = self._reads(columns, ids)
        if len(reads) > 1:  # reading and decompressing release the GIL
            with ThreadPoolExecutor(min(_READERS, len(reads))) as pool:
                tables = list(pool.map(lambda read: read(), reads))
        else:
            tables = [read() for read in reads]
        if tables:
            return pa.concat_tables(tables)
        names = self.schema.names[1:] if columns is None else [name for name in columns if name != KEY]
        return pa.schema([self.schema.field(KEY), *(self.schema.field(name) for name in names)]).empty_table()

    def places(self, column: str, ids: IdSet) -> dict[int, tuple[str, int, int]]:
        """Where the latest write naming ``column`` keeps each of ``ids``: ``{id: (container path,
        shard, row)}``, all `read_places` needs, from that file or a copy of it elsewhere, with no
        catalog. The value there may be null (a write that cleared it); an id no write gave the
        column, or deleted, has no place."""
        group = self.group_of[column]
        ids = ids - self.deleted()
        out: dict[int, tuple[str, int, int]] = {}
        for entry in self._state(group)[1]:  # oldest first: a later write overwrites the place
            if not entry.names(column):
                continue
            wanted = ids.ids(entry.k * self.span, (entry.k + 1) * self.span)
            if not len(wanted) or not entry.holds(entry.k, wanted[0], wanted[-1]):
                continue
            keys = container.read_table(entry.path, entry.info, [entry.row], [KEY])[KEY].to_numpy()
            rows = np.flatnonzero(np.isin(keys, wanted))
            path, shard = str(entry.path), int(entry.row["shard"])
            out.update((int(keys[r]), (path, shard, int(r))) for r in rows)
        return out

    # -- repack --------------------------------------------------------------------------------

    def _keys(self, entry: _Entry) -> IdSet:
        if (dense := _dense(entry.row)) is not None:  # no read: the stats say every id
            return IdSet.from_ids(np.arange(dense[0], dense[1] + 1))
        return IdSet.from_ids(container.read_table(entry.path, entry.info, [entry.row], [KEY])[KEY].to_numpy())

    def _dead_rows(self, group: str, entries: list[_Entry], dead: IdSet) -> list[IdSet]:
        """Per entry, the ids of its rows no read can see: deleted, or written again later to
        every column the entry names."""
        names = self.groups[group].names
        covered: dict[tuple[int, str], IdSet] = {}
        out: list[IdSet] = [IdSet()] * len(entries)
        for at in range(len(entries) - 1, -1, -1):  # newest first
            entry = entries[at]
            keys = self._keys(entry)
            mine = names if entry.columns is None else [n for n in names if n in entry.columns]
            hidden = None
            for name in mine:
                seen = covered.get((entry.k, name), IdSet())
                hidden = seen if hidden is None else hidden & seen
            out[at] = keys & (dead | (hidden or IdSet()))
            for name in mine:
                covered[(entry.k, name)] = covered.get((entry.k, name), IdSet()) | keys
        return out

    def repack(self, groups: Sequence[str] | None = None, *, crowded: int | None = None) -> list[str]:
        """Drop the rows no read can see (deleted, or written again later) and keep the write
        structure: each shard stays as it was written, copied as bytes when all its rows live,
        rewritten without the dead ones when some do, gone when none does. Groups with no dead
        rows, nor shards a joined one stands for, are left alone. When every group is repacked the tombstones go too. Returns the
        groups rewritten.
        ``crowded``: a range spread over more shards than this is joined into one (many small
        writes of narrow rows); not for heavy columns, whose bytes it rewrites."""
        self.flush()
        groups = list(self.groups) if groups is None else list(groups)
        dead = self.deleted()
        done = []
        with self.db.publish():
            for group in groups:
                sig, entries, _ = self._state(group)
                gone = self._dead_rows(group, entries, dead)
                ranges, spread = np.unique(np.array([e.k for e in entries], dtype=np.int64), return_counts=True)
                joined = set() if crowded is None else {int(k) for k in ranges[spread > crowded]}
                if not joined and not any(gone) and not self._covered(sig, entries):
                    continue
                new = catalog.create_version(self.db, collection=self._collection(group), step="repack")
                held, size = [], 0
                head = zlib.crc32(self._schema(group).serialize())  # raw bytes only under their own schema
                for k in sorted(joined):
                    within = IdSet.from_ids(np.arange(k * self.span, (k + 1) * self.span))
                    for table in self.batches(self.groups[group].names, ids=within):
                        held += encode_ranges(table, self.span)
                        size += table.nbytes
                    if size >= BUFFER_BYTES:
                        self._commit(group, new, held)
                        held, size = [], 0
                for entry, cut in zip(entries, gone):
                    if entry.k in joined:
                        continue
                    if not cut and entry.info["head_crc"] == head:  # every row lives: copied as bytes
                        held.append((dict(entry.row), container.read_raw(entry.path, entry.row)))
                        size += entry.row["length"]
                    elif len(cut) < entry.row["n_records"]:
                        table = container.read_table(entry.path, entry.info, [entry.row])
                        table = table.filter(pa.array(~cut.contains(table[KEY].to_numpy())))
                        columns = None if entry.columns is None else sorted(entry.columns)
                        held += encode_ranges(table, self.span, columns)
                        size += table.nbytes
                    if size >= BUFFER_BYTES:
                        self._commit(group, new, held)
                        held, size = [], 0
                self._commit(group, new, held)
                catalog.activate_version(self.db, new)
                done.append(group)
            if set(groups) >= set(self.groups) and dead:
                catalog.activate_version(self.db, catalog.create_version(
                    self.db, collection=self._collection(DELETED), step="repack"))
        return done

    def schema_of(self, group: str) -> pa.Schema:
        self._check(group)
        return pa.schema([pa.field(KEY, pa.int64()), *self.groups[group]])


def read_places(places: Mapping[int, tuple[str, int, int]], column: str) -> dict[int, Any]:
    """``column``'s value by id, read straight from the containers of `GroupedTable.places` (a
    path may be a copy's), with no project and no catalog. Each entry is read once."""
    by_file: dict[str, dict[int, list]] = {}
    for key, (path, shard, row) in places.items():
        by_file.setdefault(str(path), {}).setdefault(int(shard), []).append((int(key), int(row)))
    out: dict[int, Any] = {}
    for path, shards in by_file.items():
        info, index = container.read_index(Path(path))
        by_shard = {int(row["shard"]): row for row in index}
        for shard, items in shards.items():
            values = container.read_table(Path(path), info, [by_shard[shard]], [column])[column]
            out.update((key, values[row].as_py()) for key, row in items)
    return out


__all__ = ["GroupedTable", "compare", "read_places"]
