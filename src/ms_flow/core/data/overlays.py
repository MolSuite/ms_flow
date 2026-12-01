"""Append-only entity overlays, set sidecars, and keyed delta collections on top of Strata.

All artifacts live under the project's unified ``data/`` root with project-relative POSIX paths:
- Role overrides: ``data/overlays/roles/<uuid>.arrow`` (registered in ``ms_artifacts``)
- Entity sets:    ``data/overlays/sets/<key>-<uuid>.arrow`` (registered in ``ms_artifacts``)
- Keyed deltas:   Strata ``.arrows`` containers registered in ``ms_collections`` / ``ms_containers``
"""
from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.ipc as ipc

from ms_flow.core.data import catalog, container
from ms_flow.core.data.exclusions import ACTIVE, INACTIVE, _root, _write_ipc

ROLE_OVERRIDE_KIND = "role_override"
ENTITY_SET_KIND = "entity_set"
OVERLAYS_DIR = Path("data") / "overlays"


def _registry(project_db):
    from ms_flow.artifacts import ArtifactRegistry

    return ArtifactRegistry(project_db)


def _read_ipc_table(path: Path) -> pa.Table:
    with ipc.open_file(str(path)) as reader:
        return reader.read_all()


def _created(project_db, path: Path) -> None:
    """A rollback of the current publication removes ``path``."""
    if active := project_db.publication:
        active.created.append(path)


def _retire(project_db, path: Path) -> None:
    """Delete ``path`` once the current publication commits; a rollback still needs it."""
    if active := project_db.publication:
        active.retired.append(path)
    else:
        path.unlink(missing_ok=True)


# -- Role overrides (record id -> role_mask) ----------------------------------


def set_role_overrides(
    project_db,
    overrides: Mapping[int, int],
    *,
    containers: Mapping[int, int] | None = None,
    reason: str = "",
    producer_job_id: str = "",
) -> int | None:
    """Record ``{record_id: role_mask}`` overrides as an immutable Arrow IPC sidecar.

    Key by a stable logical record id, never by a physical ``pack_entity_id``: a repack moves
    physical ids. ``containers`` maps each record id to the container that holds it today, and
    each non-zero ``role_mask`` is ORed into that container's ``ms_containers.role_mask`` so
    container-level role pruning stays sound. Without it, packed entity ids are unpacked.
    """
    from ms_flow.strata import is_entity_id, unpack_entity_id

    if not overrides:
        return None
    items = sorted((int(rid), int(mask) & 0xFF) for rid, mask in overrides.items())
    keys = np.asarray([k for k, _ in items], dtype=np.uint64)
    masks = np.asarray([v for _, v in items], dtype=np.uint8)
    table = pa.table({"record_id": pa.array(keys, type=pa.uint64()), "role_mask": pa.array(masks, type=pa.uint8())})

    root = _root(project_db)
    rel = OVERLAYS_DIR / "roles" / f"{uuid4().hex}.arrow"
    (root / rel.parent).mkdir(parents=True, exist_ok=True)
    with project_db.publish():
        _write_ipc(root / rel, table)
        _created(project_db, root / rel)

        # Update container-level summary role_mask for O(1) pruning.
        by_mask: dict[int, set[int]] = {}
        for rid, mask in items:
            if not mask:
                continue
            if containers is not None:
                cid = containers.get(rid)
            elif is_entity_id(rid):
                cid = unpack_entity_id(rid)[0]
            else:
                cid = None
            if cid is not None:
                by_mask.setdefault(mask, set()).add(int(cid))
        for mask, cids in by_mask.items():
            catalog.or_container_role_mask(project_db, cids, mask)

        row = _registry(project_db).register(
            entity_kind=ROLE_OVERRIDE_KIND,
            artifact_kind=ROLE_OVERRIDE_KIND,
            path=rel.as_posix(),
            format="arrow",
            status=ACTIVE,
            producer_job_id=str(producer_job_id or ""),
            metadata={"n_overrides": len(items), "reason": str(reason or "")},
        )
    return int(row.id)


def active_role_overrides(project_db) -> dict[int, int]:
    """Merge all active role-override sidecars in chronological order (last write wins).

    Sidecars written before record-id keys hold packed entity ids under ``entity_id``.
    """
    root = _root(project_db)
    rows = sorted(
        _registry(project_db).find(entity_kind=ROLE_OVERRIDE_KIND, status=ACTIVE),
        key=lambda r: int(r.id or 0),
    )
    merged: dict[int, int] = {}
    for row in rows:
        path = root / row.path
        if not path.is_file():
            continue
        tbl = _read_ipc_table(path)
        keys = tbl["record_id" if "record_id" in tbl.column_names else "entity_id"].to_pylist()
        masks = tbl["role_mask"].to_pylist()
        for key, mask in zip(keys, masks):
            merged[int(key)] = int(mask)
    return merged


def compact_role_overrides(project_db) -> int | None:
    """Merge multiple active role-override sidecars into a single compacted Arrow sidecar."""
    root = _root(project_db)
    reg = _registry(project_db)
    rows = sorted(reg.find(entity_kind=ROLE_OVERRIDE_KIND, status=ACTIVE), key=lambda r: int(r.id or 0))
    if len(rows) <= 1:
        return int(rows[0].id) if rows else None
    with project_db.publish():
        merged = active_role_overrides(project_db)
        new_id = set_role_overrides(project_db, merged, reason="compact")
        for old in rows:
            reg.update_artifact(int(old.id), status=INACTIVE)
            _retire(project_db, root / old.path)
    return new_id


# -- Entity sets (named sets of uint64 entity_ids) ----------------------------


def _safe_key(set_key: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", str(set_key).strip())
    if not cleaned:
        raise ValueError("set_key must be non-empty")
    return cleaned


def write_entity_set(
    project_db,
    set_key: str,
    entity_ids: Iterable[int],
    *,
    reason: str = "",
    producer_job_id: str = "",
) -> int:
    """Atomically replace the active member list for ``set_key`` with sorted unique ``entity_ids``."""
    key = str(set_key).strip()
    safe = _safe_key(key)
    arr = np.unique(np.fromiter((int(v) for v in entity_ids), dtype=np.uint64))
    table = pa.table({"entity_id": pa.array(arr, type=pa.uint64())})

    root = _root(project_db)
    rel = OVERLAYS_DIR / "sets" / f"{safe}-{uuid4().hex[:12]}.arrow"
    (root / rel.parent).mkdir(parents=True, exist_ok=True)
    with project_db.publish():
        _write_ipc(root / rel, table)
        _created(project_db, root / rel)
        reg = _registry(project_db)
        previous = list(reg.find(entity_kind=ENTITY_SET_KIND, artifact_kind=key, status=ACTIVE))
        row = reg.register(
            entity_kind=ENTITY_SET_KIND,
            artifact_kind=key,
            path=rel.as_posix(),
            format="arrow",
            status=ACTIVE,
            producer_job_id=str(producer_job_id or ""),
            metadata={"n_members": int(arr.size), "reason": str(reason or "")},
        )
        for old in previous:
            reg.update_artifact(int(old.id), status=INACTIVE)
            _retire(project_db, root / old.path)
    return int(row.id)


def read_entity_set(project_db, set_key: str) -> np.ndarray:
    """Return sorted unique ``uint64`` entity_ids for ``set_key`` (empty array if absent)."""
    key = str(set_key).strip()
    rows = sorted(
        _registry(project_db).find(entity_kind=ENTITY_SET_KIND, artifact_kind=key, status=ACTIVE),
        key=lambda r: int(r.id or 0),
    )
    if not rows:
        return np.empty(0, dtype=np.uint64)
    path = _root(project_db) / rows[-1].path
    if not path.is_file():
        return np.empty(0, dtype=np.uint64)
    return _read_ipc_table(path)["entity_id"].to_numpy().astype(np.uint64, copy=False)


def add_to_entity_set(project_db, set_key: str, entity_ids: Iterable[int]) -> int:
    existing = read_entity_set(project_db, set_key)
    incoming = np.fromiter((int(v) for v in entity_ids), dtype=np.uint64)
    combined = np.union1d(existing, incoming) if existing.size else np.unique(incoming)
    return write_entity_set(project_db, set_key, combined)


def remove_from_entity_set(project_db, set_key: str, entity_ids: Iterable[int]) -> int:
    existing = read_entity_set(project_db, set_key)
    drop = np.fromiter((int(v) for v in entity_ids), dtype=np.uint64)
    remaining = np.setdiff1d(existing, drop, assume_unique=False) if existing.size else existing
    return write_entity_set(project_db, set_key, remaining)


def delete_entity_set(project_db, set_key: str) -> int:
    key = str(set_key).strip()
    root = _root(project_db)
    reg = _registry(project_db)
    with project_db.publish():
        rows = list(reg.find(entity_kind=ENTITY_SET_KIND, artifact_kind=key, status=ACTIVE))
        for old in rows:
            reg.update_artifact(int(old.id), status=INACTIVE)
            _retire(project_db, root / old.path)
    return len(rows)


def list_entity_sets(project_db) -> dict[str, int]:
    """Map active ``set_key -> n_members`` from artifact metadata without reading files."""
    out: dict[str, int] = {}
    for row in sorted(
        _registry(project_db).find(entity_kind=ENTITY_SET_KIND, status=ACTIVE),
        key=lambda r: int(r.id or 0),
    ):
        meta = json.loads(row.metadata_json or "{}")
        out[str(row.artifact_kind)] = int(meta.get("n_members") or 0)
    return out


# -- Keyed append-only DeltaCollection on Strata containers -------------------


class DeltaCollection:
    """Append-only keyed Strata collection for high-volume mutable annotations/records
    (e.g. annotations, predictions, scores, targets).

    Each ``upsert`` / ``delete`` appends a compact shard to the collection's active Strata
    version; ``read_latest`` resolves latest-write-wins per ``key`` and hides tombstones;
    ``compact`` writes a clean new version and prunes old versions.
    """

    _SEQ = "__seq"
    _DEL = "__deleted"

    def __init__(
        self,
        project_db,
        name: str,
        *,
        schema: pa.Schema,
        key: tuple[str, ...],
        directory: str = "",
        records_per_shard: int = 256,
    ):
        if not key:
            raise ValueError("DeltaCollection requires a non-empty key tuple")
        for col in key:
            if col not in schema.names:
                raise ValueError(f"key column {col!r} not in schema {schema.names}")
        self.db = project_db
        self.name = str(name)
        self.user_schema = schema
        self.key = tuple(key)
        self.records_per_shard = int(records_per_shard)
        self.directory = directory or f"data/{self.name.replace(":", "/")}"
        self.storage_schema = pa.schema(
            list(schema)
            + [pa.field(self._SEQ, pa.int64(), nullable=True), pa.field(self._DEL, pa.bool_(), nullable=True)]
        )
        self.collection_id = catalog.ensure_collection(
            self.db,
            self.name,
            domain="delta",
            mode="strata",
            directory=self.directory,
            policy_json=json.dumps({"shard_rows": self.records_per_shard, "key": list(self.key)}, sort_keys=True),
        )

    def _folder(self, version_id: int) -> Path:
        root = _root(self.db)
        folder = root / self.directory / f"v{int(version_id)}"
        folder.mkdir(parents=True, exist_ok=True)
        return folder

    def _active_version(self, *, create: bool = False) -> int | None:
        ver = catalog.active_version_id(self.db, self.name)
        if ver is None and create:
            ver = catalog.create_version(self.db, collection=self.name, step="init")
            catalog.activate_version(self.db, ver)
        return ver

    def _next_seq(self, count: int) -> int:
        with self.db.engine.begin() as conn:
            return int(conn.exec_driver_sql(
                "UPDATE ms_collections SET next_seq=next_seq+? WHERE id=? RETURNING next_seq",
                (count, self.collection_id),
            ).scalar_one()) - count + 1

    def _append_table(self, table: pa.Table, *, version_id: int, role_mask: int = 0) -> int:
        if table.num_rows == 0:
            return 0
        folder = self._folder(version_id)
        tmp_dir = folder / ".tmp"
        tmp_dir.mkdir(parents=True, exist_ok=True)
        part_path = tmp_dir / f"part-{uuid4().hex}.arrows"
        try:
            appender = container.Appender.create(part_path, self.storage_schema, durable=False)
            entries = []
            offset = 0
            for start in range(0, table.num_rows, self.records_per_shard):
                chunk = table.slice(start, self.records_per_shard)
                entries.append(
                    container.encode(
                        self.storage_schema,
                        chunk.to_batches(),
                        dict(base_id=offset, slot_count=chunk.num_rows, n_records=chunk.num_rows),
                    )
                )
                offset += chunk.num_rows
            appender.commit(entries)
            with catalog.ContainerWriter(self.db, folder, generation_id=version_id, role=self.name) as writer:
                receipt = catalog.file_row(part_path, role=self.name, generation_id=version_id, part=uuid4().hex)
                results = writer.commit_parts([receipt])
                for res in results:
                    if res.get("error"):
                        raise RuntimeError(res["error"])
                    if role_mask and res.get("shards"):
                        cids = {catalog.split_shard_id(s)[0] for s in res["shards"]}
                        catalog.or_container_role_mask(self.db, cids, role_mask)
        finally:
            for p in (part_path, container.index_path(part_path)):
                p.unlink(missing_ok=True)
        return table.num_rows

    def _coerce_user_table(self, rows: Sequence[Mapping[str, Any]] | pa.Table) -> pa.Table:
        if isinstance(rows, pa.Table):
            if rows.schema.equals(self.user_schema):
                return rows
            cols = {}
            for field in self.user_schema:
                if field.name in rows.column_names:
                    cols[field.name] = rows[field.name].cast(field.type)
                else:
                    cols[field.name] = pa.nulls(rows.num_rows, type=field.type)
            return pa.table(cols, schema=self.user_schema)
        if not rows:
            return self.user_schema.empty_table()
        normalized = []
        for r in rows:
            normalized.append({field.name: r.get(field.name) for field in self.user_schema})
        return pa.Table.from_pylist(normalized, schema=self.user_schema)

    def upsert(self, rows: Sequence[Mapping[str, Any]] | pa.Table, *, role_mask: int = 0) -> int:
        """Append upserted rows (latest write wins per key)."""
        user_tbl = self._coerce_user_table(rows)
        if user_tbl.num_rows == 0:
            return 0
        with self.db.publish():
            ver = self._active_version(create=True)
            return self._append_changes(user_tbl, ver, role_mask=role_mask)

    def _append_changes(self, table: pa.Table, version_id: int, *, deleted=False, role_mask=0) -> int:
        start = self._next_seq(table.num_rows)
        seq = pa.array(np.arange(start, start + table.num_rows, dtype=np.int64))
        tombstones = pa.array(np.full(table.num_rows, deleted, dtype=bool))
        return self._append_table(table.append_column(self._SEQ, seq).append_column(self._DEL, tombstones),
                                  version_id=version_id, role_mask=role_mask)

    def delete(
        self,
        keys: Sequence[tuple[Any, ...] | Mapping[str, Any]],
        *,
        create: bool = False,
    ) -> int:
        """Append tombstones for the given key tuples or dicts."""
        if not keys:
            return 0
        records = []
        for item in keys:
            row = {field.name: None for field in self.user_schema}
            if isinstance(item, Mapping):
                for col in self.key:
                    row[col] = item[col]
            else:
                if len(item) != len(self.key):
                    raise ValueError(f"expected key tuple of length {len(self.key)}, got {len(item)}")
                for col, val in zip(self.key, item):
                    row[col] = val
            records.append(row)
        user_tbl = pa.Table.from_pylist(records, schema=self.user_schema)
        with self.db.publish():
            ver = self._active_version(create=create)
            return self._append_changes(user_tbl, ver, deleted=True) if ver is not None else 0

    def read_latest(
        self,
        *,
        columns: Sequence[str] | None = None,
        filters: Mapping[str, Any] | None = None,
    ) -> pa.Table:
        """Read all live latest rows (deduplicated by ``key``, tombstones removed)."""
        ver = self._active_version(create=False)
        wanted_cols = list(columns) if columns is not None else list(self.user_schema.names)
        if ver is None:
            return pa.schema([self.user_schema.field(c) for c in wanted_cols]).empty_table()
        read_cols = list(dict.fromkeys([*self.key, *wanted_cols, *(filters.keys() if filters else ()), self._SEQ, self._DEL]))
        tables = []
        for row in catalog.files(self.db, catalog.shard_spec(role=self.name, generation_id=ver)):
            info, entries = container.read_index(row["path"])
            live = [e for e in entries if not e["retired"]]
            if live:
                tables.append(container.read_table(row["path"], info, live, read_cols))
        if not tables:
            return pa.schema([self.user_schema.field(c) for c in wanted_cols]).empty_table()
        combined = tables[0] if len(tables) == 1 else pa.concat_tables(tables)
        # Keep highest __seq per key.
        seqs = combined[self._SEQ].to_pylist()
        deleted = combined[self._DEL].to_pylist()
        key_cols = [combined[c].to_pylist() for c in self.key]
        best: dict[tuple[Any, ...], tuple[int, int, bool]] = {}
        for idx in range(combined.num_rows):
            k = tuple(col[idx] for col in key_cols)
            s = seqs[idx]
            prev = best.get(k)
            if prev is None or s >= prev[0]:
                best[k] = (s, idx, bool(deleted[idx]))
        keep_indices = sorted(idx for _s, idx, is_del in best.values() if not is_del)
        if not keep_indices:
            return pa.schema([self.user_schema.field(c) for c in wanted_cols]).empty_table()
        result = combined.take(pa.array(keep_indices, type=pa.int64()))
        if filters:
            mask = None
            for col, expected in filters.items():
                if isinstance(expected, (list, tuple, set, frozenset)):
                    cond = pc.is_in(result[col], value_set=pa.array(list(expected), type=result.schema.field(col).type))
                else:
                    cond = pc.equal(result[col], expected)
                mask = cond if mask is None else pc.and_(mask, cond)
            if mask is not None:
                result = result.filter(mask)
        return result.select(wanted_cols)

    def compact(self) -> int:
        """Rewrite only live deduplicated rows into a new active version and drop superseded versions."""
        with self.db.publish():
            live = self.read_latest()
            new_ver = catalog.create_version(self.db, collection=self.name, step="compact")
            if live.num_rows:
                self._append_changes(live, new_ver)
            catalog.activate_version(self.db, new_ver)
            return live.num_rows


__all__ = [
    "DeltaCollection",
    "ENTITY_SET_KIND",
    "OVERLAYS_DIR",
    "ROLE_OVERRIDE_KIND",
    "active_role_overrides",
    "add_to_entity_set",
    "compact_role_overrides",
    "delete_entity_set",
    "list_entity_sets",
    "read_entity_set",
    "remove_from_entity_set",
    "set_role_overrides",
    "write_entity_set",
]
