"""Records left out of a sharded dataset without rewriting it.

A shard is never rewritten for a cut (its bytes are checksummed), so a cut is a sidecar: the ids it
removes as one `IdSet` bitset per scope, one file per cut, registered as a `ms_artifacts` row. What is out is the union of
the active cuts; undoing one flips its status. The idea of Iceberg v2 position deletes and Delta
deletion vectors, without the dependency.

An id is unique inside its *scope*: whatever the app numbers records within (one import, one upload...).
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import TYPE_CHECKING, Any, Iterable, Iterator, Mapping
from uuid import uuid4

if TYPE_CHECKING:
    from ms_flow.core.data.idset import IdSet

KIND = "exclusion"
ACTIVE, INACTIVE = "active", "inactive"
FOLDER = "exclusions"


def _root(project_db) -> Path:
    from ms_flow.core.database import resolve_project_store

    db_path = resolve_project_store(project_db).db_path
    if db_path is None:
        raise RuntimeError("exclusions need a project on disk")
    return Path(db_path).parent


def _registry(project_db):
    from ms_flow.artifacts import ArtifactRegistry

    return ArtifactRegistry(project_db)


def _write_ipc(path, table) -> None:
    import pyarrow as pa

    from ms_flow.core.data.container import _sync, _sync_dir, _write_options

    tmp = path.with_suffix(f".{uuid4().hex}.tmp")
    try:
        with tmp.open("wb") as sink:
            with pa.ipc.new_file(sink, table.schema, options=_write_options()) as writer:
                writer.write_table(table)
            _sync(sink)
        os.replace(tmp, path)
        _sync_dir(path.parent)
    finally:
        tmp.unlink(missing_ok=True)



def exclude(
    project_db,
    keys: Mapping[int, "Iterable[int] | IdSet"],
    *,
    reason: str = "",
    producer_job_id: str = "",
    metadata: Mapping[str, Any] | None = None,
    refresh: bool = True,
    grow: bool = False,
) -> int | None:
    """Leave out ``{scope: ids or IdSet}``; the artifact id of the cut, or None when it is empty.
    ``metadata``: the app's own, kept with the cut. ``refresh=False``: the catalog's active counts
    are not recomputed (a project whose cuts hit no sharded dataset).

    ``grow=True`` with a ``producer_job_id``: the ids join that job's active cut of the same
    ``reason`` (its file rewritten, the old one deleted at commit) instead of making a new cut, so
    a job that cuts once per chunk leaves one cut per reason, not one file per chunk."""
    import pyarrow as pa

    from ms_flow.core.data.idset import IdSet

    sets = {int(scope): ids if isinstance(ids, IdSet) else IdSet.from_ids(ids) for scope, ids in sorted(keys.items())}
    sets = {scope: ids for scope, ids in sets.items() if ids}
    if not sets:
        return None
    root = _root(project_db)
    rel = Path(FOLDER) / f"{uuid4().hex}.arrow"
    (root / FOLDER).mkdir(parents=True, exist_ok=True)
    with project_db.publish():
        registry = _registry(project_db)
        same = _job_cut(registry, producer_job_id, reason) if grow and producer_job_id else None
        if same is not None:
            # ponytail: the whole cut is rewritten per call (a bitset over its id range, small);
            # an append-only file per cut if a huge id range makes that cost show.
            old = _read_sets(root / same.path)
            sets = {scope: old.get(scope, IdSet()) | sets.get(scope, IdSet()) for scope in sorted(old.keys() | sets.keys())}
        n = int(sum(len(ids) for ids in sets.values()))
        table = pa.concat_tables([ids.to_table() for ids in sets.values()]).append_column(
            "scope", pa.array(list(sets), type=pa.uint64()))
        _write_ipc(root / rel, table)
        active = project_db.publication
        if active:  # a rollback removes the file
            active.created.append(root / rel)
        if same is not None:
            registry.update_artifact(int(same.id), path=str(rel), metadata={"n": n, "scopes": len(sets)})
            if active:  # the file it replaces goes once the commit is in
                active.retired.append(root / same.path)
            row = same
        else:
            row = registry.register(
                entity_kind=KIND, artifact_kind=KIND, path=str(rel), format="arrow", status=ACTIVE,
                producer_job_id=producer_job_id,
                metadata={**dict(metadata or {}), "reason": reason, "n": n, "scopes": len(sets)},
            )
    if refresh:
        _refresh(project_db)
    return int(row.id)


def _job_cut(registry, producer_job_id: str, reason: str):
    """The active cut ``producer_job_id`` made with ``reason``, if any."""
    for row in registry.find(entity_kind=KIND, status=ACTIVE):
        if row.producer_job_id == producer_job_id and json.loads(row.metadata_json or "{}").get("reason", "") == reason:
            return row
    return None


def _read_sets(path) -> dict:
    """``{scope: IdSet}`` of one cut file (one row per scope)."""
    import pyarrow as pa

    from ms_flow.core.data.idset import IdSet

    with pa.memory_map(str(path), "r") as source:
        table = pa.ipc.open_file(source).read_all()
    return {int(scope): IdSet.from_table(table.slice(at, 1)) for at, scope in enumerate(table["scope"].to_pylist())}


def _refresh(project_db) -> None:
    """The catalog's active counts follow the cuts (one index read per file)."""
    from ms_flow.core.data.catalog import refresh_active

    refresh_active(project_db)


def set_exclusion_active(project_db, artifact_id: int, active: bool, *, refresh: bool = True) -> None:
    """Undo (or redo) one cut; its file stays, so this is free both ways."""
    _registry(project_db).update_artifact(int(artifact_id), status=ACTIVE if active else INACTIVE)
    if refresh:
        _refresh(project_db)


def restore(project_db, keys: Mapping[int, "Iterable[int] | IdSet"], *, refresh: bool = True) -> int:
    """Bring ``{scope: ids}`` back: each active cut holding some of them is replaced by one
    without them (same metadata). How many ids came back."""
    from ms_flow.core.data.idset import IdSet

    back = {int(scope): ids if isinstance(ids, IdSet) else IdSet.from_ids(ids) for scope, ids in keys.items()}
    returned = {scope: IdSet() for scope in back}
    with project_db.publish():
        for cut, metadata, sets in active_exclusions(project_db).parts:
            hit = {scope: sets[scope] & ids for scope, ids in back.items() if scope in sets}
            if not any(hit.values()):
                continue
            for scope, ids in hit.items():
                returned[scope] = returned[scope] | ids
            kept = {scope: ids - back.get(scope, IdSet()) for scope, ids in sets.items()}
            if any(kept.values()):
                exclude(project_db, kept, reason=str(metadata.get("reason") or ""), refresh=False,
                        metadata={**metadata, "order": metadata.get("order", cut)})  # keeps its place
            set_exclusion_active(project_db, cut, False, refresh=False)
    if refresh:
        _refresh(project_db)
    return int(sum(len(ids) for ids in returned.values()))


def list_exclusions(project_db) -> list[dict[str, Any]]:
    """Every cut, newest first: what a UI lists with an undo beside each."""
    return [
        {"id": int(row.id), "active": row.status == ACTIVE, "producer_job_id": row.producer_job_id,
         **json.loads(row.metadata_json or "{}")}
        for row in _registry(project_db).find(entity_kind=KIND, status=None)
    ]


class Exclusions:
    """The union of the active cuts: one `IdSet` per scope."""

    def __init__(self, by_scope: Mapping[int, Any] | None = None, *, cuts: Iterable[int] = (),
                 parts: Iterable[tuple[int, dict, dict]] = ()):
        self.by_scope = dict(by_scope or {})
        # Each active cut: (artifact id, its metadata, {scope: IdSet}), newest first.
        self.parts = list(parts)
        # Which cuts are in it: the identity of this state, for a caller that keys work by it
        # (a step's receipt must not count as "the whole shard" if a cut hid part of it).
        self.key = ".".join(str(int(cut)) for cut in sorted(cuts))

    def __bool__(self) -> bool:
        return bool(self.by_scope)

    def __len__(self) -> int:
        return int(sum(len(a) for a in self.by_scope.values()))

    def ids(self, scope: int):
        """The excluded ids of ``scope`` as an `IdSet` (empty when it has none)."""
        from ms_flow.core.data.idset import IdSet

        return self.by_scope.get(int(scope)) or IdSet()

    def in_range(self, scope: int, lo: int, hi: int):
        """The excluded ids of ``scope`` in ``lo <= id < hi``, sorted (uint64)."""
        import numpy as np

        ids = self.by_scope.get(int(scope))
        if ids is None:
            return np.empty(0, dtype=np.uint64)
        return ids.ids(max(int(lo), 0), max(int(hi), 0)).astype(np.uint64)

    def narrow(
        self,
        rows: Iterable[Mapping[str, Any]],
        *,
        scope_key: str = "scope",
        path_key: str = "path",
        count_key: str = "n_records",
    ) -> Iterator[dict[str, Any]]:
        """Shard rows minus what is excluded: a fully excluded shard is dropped, a partial one
        gets ``record_ids`` (what to read of it) and its count lowered. A row that already has
        ``record_ids`` (a Top-N) keeps those that are not excluded.

        A row's ids are ``base_id <= id < base_id + slot_count``; without them (a file per
        shard) the file's own index says. ``record_ids`` and counts name only ids with a usable
        record (`shard.usable_ids`): a cut on a hole or a drop changes nothing.
        """
        import numpy as np
        for row in rows:
            row = dict(row)
            if not self.by_scope or row.get(scope_key) is None or int(row[scope_key]) not in self.by_scope:
                yield row
                continue
            lo, hi = _id_range(row, path_key)
            out = self.in_range(int(row[scope_key]), lo, hi)
            if not len(out):
                yield row
                continue
            if row.get("record_ids") is not None:
                wanted = np.asarray(row["record_ids"], dtype=np.int64)
                kept = wanted[~self.by_scope[int(row[scope_key])].contains(wanted)].tolist()
                count = len(kept)
            else:
                kept = np.setdiff1d(_usable(row, path_key, count_key), out, assume_unique=True).tolist()
                count = len(kept)
            if kept and count:
                row["record_ids"], row[count_key] = kept, count
                yield row


def _usable(row: Mapping[str, Any], path_key: str, count_key: str):
    """The ids of a row with a usable record: its own shard, or every live shard of its file."""
    import numpy as np

    from ms_flow.core.data.shard import file_groups, usable_ids

    if row.get("base_id") is not None and row.get("slot_count") is not None:
        return usable_ids(row.get(path_key) or "", {**row, "n_records": row.get(count_key)})
    path = Path(str(row[path_key]))
    parts = [usable_ids(path, g) for g in file_groups(path) if not g.retired]
    return np.concatenate(parts) if parts else np.empty(0, dtype=np.uint64)


def _id_range(row: Mapping[str, Any], path_key: str) -> tuple[int, int]:
    if row.get("base_id") is not None and row.get("slot_count") is not None:
        return int(row["base_id"]), int(row["base_id"]) + int(row["slot_count"])
    from ms_flow.core.data.shard import file_groups

    groups = [g for g in file_groups(Path(str(row[path_key]))) if not g.retired]
    if not groups:
        return 0, 0
    return min(g.base_id for g in groups), max(g.base_id + g.slot_count for g in groups)


_KNOWN: dict = {}  # (project root, the active cuts and their files) -> their union, per process


def active_exclusions(project_db) -> Exclusions:
    """What is out now: the union of every active cut, read again only when a cut or its file
    changed (every read of the dataset asks for it)."""
    from ms_flow.core.data.idset import IdSet

    # Newest first; a cut rewritten by `restore` keeps the place of the one it replaced.
    registry = _registry(project_db)
    rows = sorted(registry.find(entity_kind=KIND, status=ACTIVE),
                  key=lambda r: -int(json.loads(r.metadata_json or "{}").get("order", r.id)))
    if not rows:
        if (db_path := registry.project_store.db_path) is not None:
            root_key = str(Path(db_path).parent)
            for key in tuple(_KNOWN):
                if key[0] == root_key:
                    _KNOWN.pop(key, None)
        return Exclusions()
    root = _root(project_db)
    files = [(int(row.id), root / row.path) for row in rows]
    metadata = {int(row.id): json.loads(row.metadata_json or "{}") for row in rows}
    # The path too: a grown cut keeps its id but moves to a new file.
    key = (str(root), tuple((cut, str(path), path.stat().st_mtime_ns, path.stat().st_size) for cut, path in files))
    if (cached := _KNOWN.get(key)) is not None:
        return cached
    union: dict[int, IdSet] = {}
    parts = []
    for cut, path in files:  # one row (scope, base, bits) per scope
        sets = _read_sets(path)
        parts.append((cut, metadata[cut], sets))
        for scope, bits in sets.items():
            union[scope] = union[scope] | bits if scope in union else bits
    # ponytail: every active cut in memory, a bit per id of its scope's range (33.6M ids = 4 MB each).
    union = Exclusions(union, cuts=[cut for cut, _path in files], parts=parts)
    _KNOWN.clear()  # ponytail: one project's union kept, the last one asked for
    _KNOWN[key] = union
    return union


__all__ = ["Exclusions", "active_exclusions", "exclude", "list_exclusions", "restore", "set_exclusion_active"]
