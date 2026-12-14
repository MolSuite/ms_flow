"""Append-only entity overlays and set sidecars on top of Strata.

All artifacts live under the project's unified ``data/`` root with project-relative POSIX paths:
- Role overrides: ``data/overlays/roles/<uuid>.arrow`` (registered in ``ms_artifacts``)
- Entity sets:    ``data/overlays/sets/<key>-<uuid>.arrow`` (registered in ``ms_artifacts``)
"""
from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Iterable, Mapping
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pyarrow.ipc as ipc

from ms_flow.core.data import catalog
from ms_flow.core.data.exclusions import ACTIVE, INACTIVE, _root, _write_ipc
from ms_flow.core.data.idset import IdSet, is_dense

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
    entity_ids: "Iterable[int] | IdSet",
    *,
    reason: str = "",
    producer_job_id: str = "",
) -> int:
    """Atomically replace the active members of ``set_key`` (ids or an `IdSet`). Stored as a bitset,
    or as sorted ids when they are too spread for one (packed ids of several containers)."""
    key = str(set_key).strip()
    safe = _safe_key(key)
    if isinstance(entity_ids, IdSet):
        table, n = entity_ids.to_table(), len(entity_ids)
    else:
        arr = np.unique(np.fromiter((int(v) for v in entity_ids), dtype=np.uint64))
        n = int(arr.size)
        table = (IdSet.from_ids(arr).to_table() if is_dense(arr)
                 else pa.table({"entity_id": pa.array(arr, type=pa.uint64())}))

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
            metadata={"n_members": n, "reason": str(reason or "")},
        )
        for old in previous:
            reg.update_artifact(int(old.id), status=INACTIVE)
            _retire(project_db, root / old.path)
    return int(row.id)


def _entity_set_table(project_db, set_key: str) -> pa.Table | None:
    key = str(set_key).strip()
    rows = sorted(
        _registry(project_db).find(entity_kind=ENTITY_SET_KIND, artifact_kind=key, status=ACTIVE),
        key=lambda r: int(r.id or 0),
    )
    path = _root(project_db) / rows[-1].path if rows else None
    return _read_ipc_table(path) if path is not None and path.is_file() else None


def read_entity_set_bits(project_db, set_key: str) -> IdSet:
    """The members of ``set_key`` as an `IdSet` (empty if absent). ValueError if too spread for one."""
    table = _entity_set_table(project_db, set_key)
    return IdSet() if table is None else IdSet.from_table(table)


_UNIONS: dict = {}


def read_entity_set_union(project_db, *, prefix: str = "") -> IdSet:
    """Union of the active sets whose keys start with `prefix`."""
    root = _root(project_db)
    paths = tuple(sorted({row.artifact_kind: row.path for row in sorted(
        _registry(project_db).find(entity_kind=ENTITY_SET_KIND, status=ACTIVE), key=lambda row: row.id,
    ) if row.artifact_kind.startswith(prefix)}.values()))
    key = (root, paths)
    if (members := _UNIONS.get(key)) is not None:
        return members
    members = IdSet()
    for path in paths:
        source = root / path
        if source.is_file():
            members = members | IdSet.from_table(_read_ipc_table(source))
    _UNIONS.clear()
    _UNIONS[key] = members
    return members


def read_entity_set(project_db, set_key: str) -> np.ndarray:
    """Return sorted unique ``uint64`` entity_ids for ``set_key`` (empty array if absent)."""
    table = _entity_set_table(project_db, set_key)
    if table is None:
        return np.empty(0, dtype=np.uint64)
    if "entity_id" in table.column_names:
        return table["entity_id"].to_numpy().astype(np.uint64, copy=False)
    return IdSet.from_table(table).ids().astype(np.uint64)


def _ids(values: "Iterable[int] | IdSet") -> np.ndarray:
    return values.ids().astype(np.uint64) if isinstance(values, IdSet) else np.fromiter((int(v) for v in values), dtype=np.uint64)


# ponytail: add/remove go through sorted arrays (works for sparse sets too, ~2 s at 33M);
# pass an IdSet to write_entity_set directly when both sides are bitsets.
def add_to_entity_set(project_db, set_key: str, entity_ids: "Iterable[int] | IdSet") -> int:
    return write_entity_set(project_db, set_key, np.union1d(read_entity_set(project_db, set_key), _ids(entity_ids)))


def remove_from_entity_set(project_db, set_key: str, entity_ids: "Iterable[int] | IdSet") -> int:
    return write_entity_set(project_db, set_key, np.setdiff1d(read_entity_set(project_db, set_key), _ids(entity_ids)))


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


__all__ = [
    "ENTITY_SET_KIND",
    "OVERLAYS_DIR",
    "ROLE_OVERRIDE_KIND",
    "active_role_overrides",
    "add_to_entity_set",
    "compact_role_overrides",
    "delete_entity_set",
    "list_entity_sets",
    "read_entity_set",
    "read_entity_set_bits",
    "read_entity_set_union",
    "remove_from_entity_set",
    "set_role_overrides",
    "write_entity_set",
]
