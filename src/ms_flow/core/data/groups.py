"""Keyed tables made of column groups: the columns written together are stored together.

A table is keyed by a non-negative integer ``id``. Its columns are split into declared groups. A
group is a list of runs: each write is one Arrow IPC file holding the key and only the columns it
names, sorted by key and registered as an ``ms_artifacts`` row. Every run splits its rows on the
same id ranges (``span`` ids per shard), so shard k of any two groups covers the same ids. A read
of several groups merges them shard by shard over sorted keys, with no hash join and with memory
bounded by one shard.

The latest write wins per id and per column: a run that does not name a column leaves that column
as it was. Each group keeps one presence `IdSet` per run, so "which ids lack this group" reads no
rows. Deleted ids form a tombstone set: reads hide them, and `repack` purges them while it folds
each group's runs into one. Writing an id that is still tombstoned is an error (it would stay hidden).

Each group keeps a protocol, the app's JSON, which stays opaque here. `compare` says what changed
between two protocols, so the app can warn that results may be recalculated.
"""
from __future__ import annotations

import json
import os
import re
from functools import lru_cache
from pathlib import Path
from typing import Any, Iterator, Mapping, Sequence
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from ms_flow.core.data.idset import IdSet

KIND = "grouped_table"
FOLDER = "tables"
ACTIVE, INACTIVE = "active", "inactive"
KEY = "id"
SPAN = 1 << 16  # ids per shard: shard k holds ids [k * span, (k + 1) * span)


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


@lru_cache(maxsize=64)
def _union(paths: tuple[str, ...]) -> IdSet:
    out = IdSet()
    for path in paths:  # files are never rewritten (uuid names): a cache by path is safe
        out = out | IdSet.read(path)
    return out


class _Run:
    __slots__ = ("id", "path", "columns", "shards")

    def __init__(self, row, root: Path):
        meta = json.loads(row.metadata_json or "{}")
        self.id, self.path = int(row.id), root / row.path
        self.columns = tuple(meta.get("columns") or ())
        self.shards = {int(k): at for at, k in enumerate(meta.get("shards") or ())}

    @property
    def ids_path(self) -> Path:
        return self.path.with_suffix(".ids.arrow")


class GroupedTable:
    """A keyed table whose columns live in declared groups (``{group: schema}``)."""

    def __init__(self, project_db, name: str, groups: Mapping[str, pa.Schema | Sequence[pa.Field]], *,
                 span: int = SPAN, folder: str | None = None):
        from ms_flow.core.database import resolve_project_store

        self.db, self.name, self.span = resolve_project_store(project_db), str(name), int(span)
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

    # -- catalog -------------------------------------------------------------------------------

    def _kind(self, group: str, suffix: str = "") -> str:
        return f"{self.name}:{group}{suffix}"

    def _rows(self, artifact_kind: str):
        return sorted(_registry(self.db).find(entity_kind=KIND, artifact_kind=artifact_kind, status=ACTIVE),
                      key=lambda row: int(row.id))

    def version(self) -> tuple[int, ...]:
        """The table's active artifact ids: any write, delete, repack or protocol changes it."""
        return tuple(sorted(int(row.id) for row in _registry(self.db).find(entity_kind=KIND, status=ACTIVE)
                            if row.artifact_kind.startswith(f"{self.name}:")))

    def runs(self, group: str) -> list[_Run]:
        """The group's active runs, oldest first."""
        self._check(group)
        root = _root(self.db)
        return [_Run(row, root) for row in self._rows(self._kind(group))]

    def _check(self, group: str) -> None:
        if group not in self.groups:
            raise KeyError(f"{self.name} has no group {group!r}")

    def presence(self, group: str) -> IdSet:
        """Every id the group holds a row for (deleted ones included until a repack)."""
        return _union(tuple(str(run.ids_path) for run in self.runs(group)))

    def deleted(self) -> IdSet:
        root = _root(self.db)
        return _union(tuple(str(root / row.path) for row in self._rows(self._kind("", "#deleted"))))

    def ids(self) -> IdSet:
        """Every live id: held by some group, not deleted."""
        out = IdSet()
        for group in self.groups:
            out = out | self.presence(group)
        return out - self.deleted()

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

    def _write_file(self, rel: Path, write) -> Path:
        from ms_flow.core.data.container import _sync, _sync_dir

        path = _root(self.db) / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(f".{uuid4().hex}.tmp")
        try:
            with tmp.open("wb") as sink:
                write(sink)
                _sync(sink)
            os.replace(tmp, path)
            _sync_dir(path.parent)
        finally:
            tmp.unlink(missing_ok=True)
        if active := self.db.publication:  # a rollback removes it
            active.created.append(path)
        return path

    def _register_run(self, group: str, rel: Path, columns, shards, ids: IdSet, *, producer_job_id="") -> int:
        self._write_file(rel.with_suffix(".ids.arrow"), lambda sink: _write_ipc(sink, ids.to_table()))
        return int(_registry(self.db).register(
            entity_kind=KIND, artifact_kind=self._kind(group), path=str(rel), format="arrow", status=ACTIVE,
            producer_job_id=producer_job_id,
            metadata={"columns": list(columns), "shards": [int(k) for k in shards], "n": len(ids)}).id)

    def write(self, group: str, table: pa.Table | Mapping[str, Any], *, producer_job_id: str = "") -> int | None:
        """One run of ``group``: the key and any of its columns (the others keep their values). A
        key given twice keeps its last row. Returns the run's id, None when ``table`` is empty."""
        self._check(group)
        schema = self.groups[group]
        table = table if isinstance(table, pa.Table) else pa.table(dict(table))
        columns = [name for name in table.column_names if name != KEY]
        if unknown := set(columns) - set(schema.names):
            raise ValueError(f"{sorted(unknown)} are not columns of {self.name}:{group}")
        if not table.num_rows:
            return None
        table = pa.table({KEY: table[KEY].cast(pa.int64()),
                          **{name: table[name].cast(schema.field(name).type) for name in columns}})
        table = table.take(pc.sort_indices(table[KEY]))  # stable: the last of equal keys stays last
        keys = table[KEY].to_numpy()
        if keys[0] < 0:
            raise ValueError("ids must be non-negative")
        last = np.append(keys[1:] != keys[:-1], True)
        if not last.all():
            table, keys = table.filter(pa.array(last)), keys[last]
        ids = IdSet.from_ids(keys)
        if (dead := self.deleted()) and len(ids & dead):
            raise ValueError("ids are not reused: some of these were deleted")
        shard = keys // self.span
        starts = np.flatnonzero(np.append(True, shard[1:] != shard[:-1]))
        bounds = np.append(starts, len(keys))
        out = pa.schema([pa.field(KEY, pa.int64()), *(schema.field(name) for name in columns)])

        def write_batches(sink):
            with pa.ipc.new_file(sink, out, options=_options()) as writer:
                for a, b in zip(bounds[:-1], bounds[1:]):
                    writer.write_table(table.slice(int(a), int(b - a)).combine_chunks(), max_chunksize=1 << 30)

        rel = self.folder / group / f"{uuid4().hex}.arrow"
        with self.db.publish():
            self._write_file(rel, write_batches)
            return self._register_run(group, rel, columns, shard[starts], ids, producer_job_id=producer_job_id)

    def delete(self, ids, *, producer_job_id: str = "") -> int:
        """Delete ``ids`` from every group: hidden now, purged by the next `repack`. How many."""
        ids = ids if isinstance(ids, IdSet) else IdSet.from_ids(np.asarray(list(ids), dtype=np.int64))
        if not ids:
            return 0
        rel = self.folder / "deleted" / f"{uuid4().hex}.arrow"
        with self.db.publish():
            self._write_file(rel, lambda sink: _write_ipc(sink, ids.to_table()))
            _registry(self.db).register(entity_kind=KIND, artifact_kind=self._kind("", "#deleted"), path=str(rel),
                                        format="arrow", status=ACTIVE, producer_job_id=producer_job_id,
                                        metadata={"n": len(ids)})
        return len(ids)

    # -- reads ---------------------------------------------------------------------------------

    def _shard(self, runs: Mapping[str, list[_Run]], k: int, names: Sequence[str]) -> dict[str, tuple]:
        """Columns ``names`` over shard ``k``: ``{name: (sorted keys, values)}``, the latest run naming
        each column per key (values None when no run has it). Each run is opened, its batch for
        shard ``k`` copied, and closed: one file open at a time, however many runs a table has (the
        OS caps open files, often at 1024, and a busy project collects thousands of runs before a
        repack)."""
        parts: dict[str, tuple[list, list]] = {name: ([], []) for name in names}
        for group in dict.fromkeys(self.group_of[name] for name in names):
            for run in runs[group]:
                wanted = [name for name in names if self.group_of[name] == group and name in run.columns]
                if not wanted or k not in run.shards:
                    continue
                with pa.OSFile(str(run.path), "rb") as source:
                    batch = pa.ipc.open_file(source).get_batch(run.shards[k])
                keys = batch.column(KEY).to_numpy()
                for name in wanted:
                    parts[name][0].append(keys)
                    parts[name][1].append(batch.column(name))
        out = {}
        for name, (keys, values) in parts.items():
            if not keys:
                out[name] = (np.zeros(0, np.int64), None)
            elif len(keys) == 1:
                out[name] = (keys[0], values[0])
            else:
                keys, values = np.concatenate(keys), pa.concat_arrays(values)
                order = np.argsort(keys, kind="stable")  # runs oldest first: the last of each key is the newest
                keys = keys[order]
                last = np.append(keys[1:] != keys[:-1], True)
                out[name] = (keys[last], values.take(pa.array(order[last])))
        return out

    def batches(self, columns: Sequence[str] | None = None, *, ids: IdSet | None = None,
                deleted: bool = False) -> Iterator[pa.Table]:
        """One table per shard in id order: ``id`` and ``columns`` (all by default), a row per id
        some group of those columns holds (any group when ``columns`` is empty), null where a
        column has no value. ``ids`` narrows the rows and skips the shards it does not touch."""
        columns = [name for name in (self.schema.names[1:] if columns is None else columns) if name != KEY]
        if unknown := [name for name in columns if name not in self.group_of]:
            raise ValueError(f"{unknown} are not columns of {self.name}")
        groups = list(dict.fromkeys(self.group_of[name] for name in columns)) or list(self.groups)
        runs = {group: self.runs(group) for group in groups}
        present = IdSet()
        for group in groups:
            present = present | self.presence(group)
        if not deleted:
            present = present - self.deleted()
        if ids is not None:
            present = present & ids
        schema = pa.schema([self.schema.field(KEY), *(self.schema.field(name) for name in columns)])
        shards = sorted({k for group in groups for run in runs[group] for k in run.shards})
        for k in shards:
            rows = present.ids(k * self.span, (k + 1) * self.span)
            if not len(rows):
                continue
            arrays = [pa.array(rows, pa.int64())]
            shard = self._shard(runs, k, columns)
            for name in columns:
                keys, values = shard[name]
                if values is None:
                    arrays.append(pa.nulls(len(rows), schema.field(name).type))
                    continue
                at = np.searchsorted(keys, rows)
                found = at < len(keys)
                found[found] = keys[at[found]] == rows[found]
                arrays.append(values.take(pa.array(np.where(found, at, 0), mask=~found)))
            yield pa.Table.from_arrays(arrays, schema=schema)

    def read(self, columns: Sequence[str] | None = None, *, ids: IdSet | None = None) -> pa.Table:
        """`batches` as one table (small reads)."""
        tables = [*self.batches(columns, ids=ids)]
        if tables:
            return pa.concat_tables(tables)
        names = self.schema.names[1:] if columns is None else [name for name in columns if name != KEY]
        return pa.schema([self.schema.field(KEY), *(self.schema.field(name) for name in names)]).empty_table()

    # -- repack --------------------------------------------------------------------------------

    def repack(self, groups: Sequence[str] | None = None) -> list[str]:
        """Fold each group's runs into one, without the deleted ids, a shard at a time. When every
        group is repacked the tombstones go too. Returns the groups rewritten."""
        groups = list(self.groups) if groups is None else list(groups)
        dead = self.deleted()
        done = []
        with self.db.publish():
            for group in groups:
                runs = self.runs(group)
                if not runs or (len(runs) == 1 and not len(self.presence(group) & dead)
                                and set(runs[0].columns) == set(self.groups[group].names)):
                    continue
                columns = self.groups[group].names
                rel = self.folder / group / f"{uuid4().hex}.arrow"
                shards = []

                def write_batches(sink, group=group, columns=columns):
                    with pa.ipc.new_file(sink, self.schema_of(group), options=_options()) as writer:
                        for table in self.batches(columns):  # bounded: one shard at a time
                            shards.append(int(table[KEY][0].as_py()) // self.span)
                            writer.write_table(table, max_chunksize=1 << 30)

                self._write_file(rel, write_batches)
                self._register_run(group, rel, columns, shards, self.presence(group) - dead)
                registry = _registry(self.db)
                for run in runs:
                    registry.update_artifact(run.id, status=INACTIVE)
                    self.db.publication.retired.extend((run.path, run.ids_path))
                done.append(group)
            if set(groups) >= set(self.groups):
                root = _root(self.db)
                for row in self._rows(self._kind("", "#deleted")):
                    _registry(self.db).update_artifact(int(row.id), status=INACTIVE)
                    self.db.publication.retired.append(root / row.path)
        return done

    def schema_of(self, group: str) -> pa.Schema:
        self._check(group)
        return pa.schema([pa.field(KEY, pa.int64()), *self.groups[group]])


def _options():
    from ms_flow.core.data.container import _write_options

    return _write_options()


def _write_ipc(sink, table: pa.Table) -> None:
    with pa.ipc.new_file(sink, table.schema, options=_options()) as writer:
        writer.write_table(table)


__all__ = ["GroupedTable", "compare"]
