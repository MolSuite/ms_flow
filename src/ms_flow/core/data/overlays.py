"""Append-only entity overlays, set sidecars, and keyed delta collections on top of Strata.

All artifacts live under the project's unified ``data/`` root with project-relative POSIX paths:
- Role overrides: ``data/overlays/roles/<uuid>.arrow`` (registered in ``ms_artifacts``)
- Entity sets:    ``data/overlays/sets/<key>-<uuid>.arrow`` (registered in ``ms_artifacts``)
- Keyed deltas:   Strata ``.arrows`` containers registered in ``ms_collections`` / ``ms_containers``
"""
from __future__ import annotations

import bisect
import json
from contextlib import suppress
import math
import os
import re
import threading
from collections import OrderedDict
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.ipc as ipc

from ms_flow.core.data import catalog, container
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


# -- Keyed append-only DeltaCollection on Strata containers -------------------

LIVE_CACHE_BYTES = int(os.environ.get("MSFLOW_DELTA_CACHE_MB", "512")) << 20
_LIVE: OrderedDict[tuple[str, str], tuple[tuple, pa.Table]] = OrderedDict()
_LIVE_LOCK = threading.Lock()


def _remember(key: tuple[str, str], sig: tuple, table: pa.Table) -> None:
    """LRU of live DeltaCollection tables within ``LIVE_CACHE_BYTES``; one larger is not kept."""
    with _LIVE_LOCK:
        _LIVE.pop(key, None)
        if table.nbytes > LIVE_CACHE_BYTES:
            return
        _LIVE[key] = (sig, table)
        total = sum(t.nbytes for _s, t in _LIVE.values())
        while total > LIVE_CACHE_BYTES:
            _old, (_s, gone) = _LIVE.popitem(last=False)
            total -= gone.nbytes


def append_entries(project_db, folder: Path, version_id: int, role: str, schema: pa.Schema, entries, *,
                   role_mask: int = 0) -> None:
    """Append encoded shards (`container.encode`) to the open container of ``(version_id, role)`` in
    ``folder``, inside the caller's publication: a write adds to a few big files, never a file of
    its own, and a rollback takes the tail back."""
    if not entries:
        return
    tmp_dir = folder / f".tmp-{uuid4().hex}"  # its own: removed once the part is in
    tmp_dir.mkdir(parents=True, exist_ok=True)
    part_path = tmp_dir / f"part-{uuid4().hex}.arrows"
    try:
        container.Appender.create(part_path, schema, durable=False).commit(entries)
        with catalog.ContainerWriter(project_db, folder, generation_id=version_id, role=role,
                                     append_in_publication=True) as writer:
            receipt = catalog.file_row(part_path, role=role, generation_id=version_id, part=uuid4().hex)
            for res in writer.commit_parts([receipt]):
                if res.get("error"):
                    raise RuntimeError(res["error"])
                if role_mask and res.get("shards"):
                    cids = {catalog.split_shard_id(s)[0] for s in res["shards"]}
                    catalog.or_container_role_mask(project_db, cids, role_mask)
    finally:
        for p in (part_path, container.index_path(part_path)):
            p.unlink(missing_ok=True)
        with suppress(OSError):
            tmp_dir.rmdir()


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
        from ms_flow.strata_layout import for_project

        # A layout series writes its containers under its own root (format version, not catalog
        # version): the parts go there too, or every version leaves an empty `v<id>` folder.
        layout = for_project(self.db)
        folder = layout.root(self.name) if layout is not None else None
        if folder is None:
            folder = _root(self.db) / self.directory / f"v{int(version_id)}"
        folder.mkdir(parents=True, exist_ok=True)
        return folder

    def _active_version(self, *, create: bool = False) -> int | None:
        ver = catalog.active_version_id(self.db, self.name)
        if ver is None and create:
            ver = catalog.create_version(self.db, collection=self.name, step="init")
            catalog.activate_version(self.db, ver)
        return ver

    def _next_seq(self, count: int) -> int:
        # Own counter: `ms_collections.next_seq` numbers the layout's containers, and row seqs there
        # put every container in its own bucket folder. Seeded from it, so seqs only grow.
        with self.db.engine.begin() as conn:
            return int(conn.exec_driver_sql(
                "INSERT INTO ms_project_meta(key, value) SELECT ?, next_seq + ? FROM ms_collections WHERE id=? "
                "ON CONFLICT(key) DO UPDATE SET value = CAST(value AS INTEGER) + ? RETURNING value",
                (f"delta_seq:{self.collection_id}", count, self.collection_id, count),
            ).scalar_one()) - count + 1

    def _append_table(self, table: pa.Table, *, version_id: int, role_mask: int = 0) -> int:
        if table.num_rows == 0:
            return 0
        entries = []
        offset = 0
        for start in range(0, table.num_rows, self.records_per_shard):
            chunk = table.slice(start, self.records_per_shard)
            entries.append(container.encode(self.storage_schema, chunk.to_batches(), dict(
                base_id=offset, slot_count=chunk.num_rows, n_records=chunk.num_rows, **self._zone(chunk))))
            offset += chunk.num_rows
        append_entries(self.db, self._folder(version_id), version_id, self.name, self.storage_schema, entries,
                       role_mask=role_mask)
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

    def _zone(self, chunk: pa.Table) -> dict[str, float]:
        """The shard's range of the first key column, when it is a number: readers looking up keys
        skip the shards outside it. Widened by one ulp, so a large int rounded to float stays inside."""
        col = chunk[self.key[0]]
        if not (pa.types.is_integer(col.type) or pa.types.is_floating(col.type)):
            return {}
        lo_hi = pc.min_max(col)
        lo, hi = lo_hi["min"].as_py(), lo_hi["max"].as_py()
        if lo is None:
            return {}
        return {"stat_min": math.nextafter(float(lo), -math.inf), "stat_max": math.nextafter(float(hi), math.inf)}

    def _key_values(self, filters: Mapping[str, Any] | None) -> list[float] | None:
        """Sorted values the first key column is filtered on (None: no pruning possible)."""
        if not filters or self.key[0] not in filters:
            return None
        wanted = filters[self.key[0]]
        wanted = list(wanted) if isinstance(wanted, (list, tuple, set, frozenset)) else [wanted]
        try:
            return sorted(float(v) for v in wanted)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _hits(entry: Mapping[str, Any], values: list[float] | None) -> bool:
        lo, hi = entry.get("stat_min"), entry.get("stat_max")
        if values is None or lo is None or hi is None:
            return True
        at = bisect.bisect_left(values, lo)
        return at < len(values) and values[at] <= hi

    def _containers(self, ver: int) -> list[tuple[int, str, int, int, str]]:
        """``(id, path, n_rows, n_retired, created_at)`` of the version's containers: what the
        catalog committed. ``created_at`` tells apart a project made again at the same path."""
        marks = ",".join("?" * len(catalog.LIVE))
        with self.db.engine.connect() as conn:  # paths as stored: resolved only when a file is opened
            rows = conn.exec_driver_sql(
                "SELECT id, path, n_rows, n_retired, created_at FROM ms_containers"
                f" WHERE role=? AND generation_id=? AND status IN ({marks}) ORDER BY id",
                (self.name, int(ver), *catalog.LIVE)).all()
        return [(int(i), str(path), int(n or 0), int(ret or 0), str(at)) for i, path, n, ret, at in rows]

    def _read(self, parts, columns, values=None) -> list[pa.Table]:
        """``parts``: ``(path, first, n_rows)``; shards ``[first, n_rows)`` of each, those not retired
        and inside ``values``. Only the index rows the catalog committed: a tail past ``n_rows`` is
        an append not published yet (or rolled back)."""
        tables = []
        from ms_flow.strata_layout import resolve_path

        for path, first, n_rows in parts:
            if first >= n_rows:
                continue
            path = resolve_path(self.db, path)
            info, entries = container.read_index(path)
            live = [e for e in entries[first:n_rows] if not e["retired"] and self._hits(e, values)]
            if live:
                tables.append(container.read_table(path, info, live, columns))
        return tables

    def _latest(self, tables: list[pa.Table]) -> pa.Table:
        """Latest write per key (highest ``__seq``), in the rows' stored order, tombstones kept."""
        table = tables[0] if len(tables) == 1 else pa.concat_tables(tables, promote_options="none")
        if table.num_rows:
            order = pc.sort_indices(table, sort_keys=[(self._SEQ, "descending")])
            firsts = (table.select(list(self.key)).take(order).append_column("__row", order)
                      .group_by(list(self.key), use_threads=False).aggregate([("__row", "first")]))
            table = table.take(np.sort(firsts["__row_first"].to_numpy()))
        return table

    def _cached_live(self, ver: int) -> pa.Table:
        """Every live latest row of version ``ver``, all columns. Kept per collection and brought
        up to date from the catalog: a container that only grew is read from where the cache
        stopped, a new one whole; anything else (retired shards, a container gone) reads it all."""
        key = (str(_root(self.db)), self.name)
        now = self._containers(ver)
        sig = (ver, tuple(now))
        with _LIVE_LOCK:
            hit = _LIVE.get(key)
            if hit is not None:
                _LIVE.move_to_end(key)
        if hit is not None and hit[0] == sig:
            return hit[1]
        cols = self.storage_schema.names
        before = {c[0]: c for c in hit[0][1]} if hit and hit[0][0] == ver else None
        if before is not None and set(before) <= {c[0] for c in now} and all(
                before[c[0]][1] == c[1] and before[c[0]][2] <= c[2] and before[c[0]][3:] == c[3:]
                for c in now if c[0] in before):
            parts = [(c[1], before[c[0]][2] if c[0] in before else 0, c[2]) for c in now]
            table = self._latest([hit[1], *self._read(parts, cols)])
        else:
            tables = self._read([(c[1], 0, c[2]) for c in now], cols)
            table = self._latest(tables) if tables else self.storage_schema.empty_table()
        _remember(key, sig, table)
        return table

    def read_latest(
        self,
        *,
        columns: Sequence[str] | None = None,
        filters: Mapping[str, Any] | None = None,
        tombstones: bool = False,
    ) -> pa.Table:
        """Read all live latest rows (deduplicated by ``key``, tombstones removed). ``tombstones``:
        the deleted keys too, with a ``__deleted`` column that tells them apart.

        Outside a publication the collection's live rows are cached (brought up to date from the
        catalog at each call); a key lookup with no cache reads only the shards its key range hits.
        Inside one, everything is read again: the catalog seen there may still roll back."""
        ver = self._active_version(create=False)
        wanted_cols = list(columns) if columns is not None else list(self.user_schema.names)
        if tombstones:
            wanted_cols.append(self._DEL)
        empty = pa.schema([self.storage_schema.field(c) for c in wanted_cols]).empty_table()
        if ver is None:
            return empty
        values = self._key_values(filters)
        warm = self.db.publication is None and _LIVE.get((str(_root(self.db)), self.name)) is not None
        if self.db.publication is None and (values is None or warm):
            result = self._cached_live(ver)
        else:  # ponytail: a cold key lookup does not fill the cache; the next full read does
            read_cols = list(dict.fromkeys([*self.key, *wanted_cols, *(filters or {}), self._SEQ, self._DEL]))
            tables = self._read([(c[1], 0, c[2]) for c in self._containers(ver)], read_cols, values)
            if not tables:
                return empty
            result = self._latest(tables)
        if filters:
            mask = None
            for col, expected in filters.items():
                if isinstance(expected, (list, tuple, set, frozenset)):
                    cond = pc.is_in(result[col], value_set=pa.array(list(expected), type=result.schema.field(col).type))
                else:
                    cond = pc.equal(result[col], expected)
                mask = cond if mask is None else pc.and_(mask, cond)
            result = result.filter(mask)
        if not tombstones:
            gone = pc.fill_null(result[self._DEL], False)
            if pc.any(gone).as_py():  # ponytail: a copy per read when keys are deleted; cache a live view if it shows
                result = result.filter(pc.invert(gone))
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


def open_delta(project_db, name: str) -> "DeltaCollection | None":
    """The delta collection ``name`` as it was declared (schema from its containers, key and
    shard size from its policy); None when it is not a delta or holds nothing yet."""
    import pyarrow.ipc as ipc

    from ms_flow.strata_layout import resolve_path

    with project_db.engine.connect() as conn:
        row = conn.exec_driver_sql(
            "SELECT directory, policy_json FROM ms_collections WHERE name=? AND domain='delta'", (str(name),)).first()
    ver = catalog.active_version_id(project_db, name) if row is not None else None
    if ver is None:
        return None
    marks = ",".join("?" * len(catalog.LIVE))
    with project_db.engine.connect() as conn:
        first = conn.exec_driver_sql(
            f"SELECT path FROM ms_containers WHERE role=? AND generation_id=? AND status IN ({marks}) ORDER BY id LIMIT 1",
            (str(name), int(ver), *catalog.LIVE)).first()
    if first is None:
        return None
    path = resolve_path(project_db, first[0])
    stored = ipc.read_schema(ipc.read_message(container.read_head(path, container.read_index(path)[0])))
    policy = json.loads(row.policy_json or "{}")
    return DeltaCollection(
        project_db, name, directory=row.directory, key=tuple(policy["key"]),
        records_per_shard=int(policy.get("shard_rows", 256)),
        schema=pa.schema([f for f in stored if f.name not in (DeltaCollection._SEQ, DeltaCollection._DEL)]))


def compact_deltas(project_db) -> list[str]:
    """Compact every delta collection whose shards or superseded rows outgrew its live rows: more
    shards than twice what its live rows fill (plus 8), or more dead rows than live ones (and 256).
    For idle time; each compaction is one publication. Returns the names compacted."""
    marks = ",".join("?" * len(catalog.LIVE))
    with project_db.engine.connect() as conn:
        names = [r[0] for r in conn.exec_driver_sql("SELECT name FROM ms_collections WHERE domain='delta' ORDER BY id")]
    done = []
    for name in names:
        delta = open_delta(project_db, name)
        if delta is None:
            continue
        with project_db.engine.connect() as conn:
            files = conn.exec_driver_sql(
                f"SELECT n_shards, n_records FROM ms_containers WHERE role=? AND generation_id=?"
                f" AND status IN ({marks})", (name, int(delta._active_version()), *catalog.LIVE)).all()
        shards, records = sum(int(f[0] or 0) for f in files), sum(int(f[1] or 0) for f in files)
        live = delta.read_latest(columns=list(delta.key)).num_rows
        if shards > 2 * math.ceil(live / delta.records_per_shard) + 8 or records - live > max(live, 256):
            delta.compact()
            done.append(name)
    return done


__all__ = [
    "DeltaCollection",
    "ENTITY_SET_KIND",
    "OVERLAYS_DIR",
    "ROLE_OVERRIDE_KIND",
    "active_role_overrides",
    "add_to_entity_set",
    "compact_deltas",
    "compact_role_overrides",
    "open_delta",
    "delete_entity_set",
    "list_entity_sets",
    "read_entity_set",
    "read_entity_set_bits",
    "remove_from_entity_set",
    "set_role_overrides",
    "write_entity_set",
]
