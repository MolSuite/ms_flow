"""Unified Strata storage API: physical entity IDs, record ranges, 4-mode collections, and snapshots.

Storage modes supported by ``CollectionStore``:
- ``"sqlite"``: Pure SQLite tables (scalars + blobs in SQLite).
- ``"sqlite+volumes"``: SQLite tables for scalars + ``PayloadStore`` ``.vol`` volumes for binary columns.
- ``"ipc"``: Standalone Arrow IPC ``.arrows`` + ``.arrows.index`` files (no SQLite).
- ``"strata"``: SQLite catalog + bucketed Arrow IPC containers + Strata payloads under a unified ``data/`` root.
"""

from __future__ import annotations

import json
import tempfile
import uuid
from bisect import bisect_right
from collections import defaultdict
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from operator import attrgetter
from pathlib import Path
from typing import Any, Literal

import pyarrow as pa
import sqlalchemy as sa

from ms_flow import strata_layout, strata_payloads
from ms_flow.collection_schema import (
    Column,
    Int32,
    Int64,
    UInt32,
    arrow_schema,
    compile_columns,
    sql_table,
)
from ms_flow.core.data import catalog, container as ipc, shard as shard_mod
from ms_flow.core.data.idset import IdSet, is_dense
from ms_flow.core.data.groups import GroupedTable, compare as compare_protocols
from ms_flow.core.data.keyed import Table, open_table, tidy_tables
from ms_flow.core.data.pages import ShardPages
from ms_flow.core.data.shard_lookup import ShardLookup, decode_shard, encode_shard
from ms_flow.core.data.overlays import (
    DeltaCollection,
    active_role_overrides,
    add_to_entity_set,
    compact_deltas,
    compact_role_overrides,
    delete_entity_set,
    open_delta,
    list_entity_sets,
    read_entity_set,
    read_entity_set_bits,
    remove_from_entity_set,
    set_role_overrides,
    write_entity_set,
)
from ms_flow.core.data.relations import (
    CASCADE,
    RESTRICT,
    SET_NULL,
    Relation,
    Restricted,
    cascade_delete,
    declare_relations,
    orphans,
    relations,
)
from ms_flow.core.database import ProjectStore
from ms_flow.engine.journal import own
from ms_flow.payloads import Payload
from ms_flow import table as table_protocol
from ms_flow.strata_layout import project_root, resolve_path, store_path

_TABLE = "ms_strata_ranges"
_LAST_ID_KEY = "strata:last_id"  # the high-water mark of `allocate` (ranges carry their own)
_MAX_ID = (1 << 63) - 1
_LOCAL_START = attrgetter("start")
_GLOBAL_START = attrgetter("first_id")

# -- Physical composite entity IDs -------------------------------------------

ROW_BITS = 16
SHARD_BITS = 16
SHARD_SHIFT = ROW_BITS
CONTAINER_SHIFT = ROW_BITS + SHARD_BITS  # 32

MAX_ROW_INDEX = (1 << ROW_BITS) - 1        # 65,535
MAX_SHARD_INDEX = (1 << SHARD_BITS) - 1    # 65,535
MAX_CONTAINER_ID = (1 << 31) - 1           # 2,147,483,647 (keeps int64 positive)

STORAGE_MODES = ("sqlite", "sqlite+volumes", "ipc", "strata")
StorageMode = Literal["sqlite", "sqlite+volumes", "ipc", "strata"]


def pack_entity_id(container_id: int, shard_index: int, row_index: int) -> int:
    """Pack physical ``(container_id, shard_index, row_index)`` into a positive int64 entity ID.

    Bit layout (63 positive bits):
    ``[container_id (31 bits, >= 1)] << 32 | [shard_index (16 bits)] << 16 | [row_index (16 bits)]``

    Values are ``>= 2**32``, guaranteed disjoint from SQLite autoincrement row IDs, and
    resolvable in O(1) without querying SQLite or scanning container indexes.
    """
    cid = int(container_id)
    sidx = int(shard_index)
    ridx = int(row_index)
    if not (1 <= cid <= MAX_CONTAINER_ID):
        raise ValueError(f"container_id out of range [1, {MAX_CONTAINER_ID}]: {cid}")
    if not (0 <= sidx <= MAX_SHARD_INDEX):
        raise ValueError(f"shard_index out of range [0, {MAX_SHARD_INDEX}]: {sidx}")
    if not (0 <= ridx <= MAX_ROW_INDEX):
        raise ValueError(f"row_index out of range [0, {MAX_ROW_INDEX}]: {ridx}")
    return (cid << CONTAINER_SHIFT) | (sidx << SHARD_SHIFT) | ridx


def is_entity_id(value: Any) -> bool:
    """Return True when ``value`` is a valid packed physical composite entity ID."""
    return isinstance(value, int) and not isinstance(value, bool) and (1 << CONTAINER_SHIFT) <= value <= _MAX_ID


def unpack_entity_id(entity_id: int) -> tuple[int, int, int]:
    """Unpack a physical composite entity ID into ``(container_id, shard_index, row_index)``."""
    if not is_entity_id(entity_id):
        raise ValueError(f"not a packed physical entity_id: {entity_id!r}")
    cid = entity_id >> CONTAINER_SHIFT
    sidx = (entity_id >> SHARD_SHIFT) & MAX_SHARD_INDEX
    ridx = entity_id & MAX_ROW_INDEX
    return cid, sidx, ridx


def format_entity_id(entity_id: int) -> str:
    """Human-readable representation of a physical entity ID (``c<id>:s<shard>:r<row>``)."""
    cid, sidx, ridx = unpack_entity_id(entity_id)
    return f"c{cid}:s{sidx}:r{ridx}"


# -- Project-wide configuration facade ---------------------------------------


def configure_project(
    project_db,
    *,
    collections: dict[str, str] | None = None,
    payloads: dict[str, tuple] | None = None,
    directory: str = "data",
    version: int = 1,
) -> None:
    """Configure both Strata collection layout and Strata payload profiles under one root."""
    if collections:
        strata_layout.configure(project_db, collections, directory=directory, version=version)
    if payloads:
        strata_payloads.configure(project_db, payloads, directory=directory, version=version)


MAX_PART_RECORDS = shard_mod.MAX_RECORDS
MAX_FILE_SHARDS = catalog.MAX_SHARDS
PART_SUFFIX = shard_mod.SUFFIX
pack_table = ipc.pack_table
unpack_table = ipc.unpack_table
split_shard_id = catalog.split_shard_id

configure_layout = strata_layout.configure
layout_for = strata_layout.for_project
ensure_collection = catalog.ensure_collection
get_collection = catalog.get_collection
list_collections = catalog.list_collections
or_container_role_mask = catalog.or_container_role_mask
active_version_id = catalog.active_version_id
create_version = catalog.create_version
activate_version = catalog.activate_version
configure_payloads = strata_payloads.configure
payload_profile = strata_payloads.profile
payload_files = strata_payloads.files
payload_locations = strata_payloads.locations


# -- Legacy/contiguous range allocator (kept for compatibility) --------------


@dataclass(frozen=True, slots=True)
class RecordRange:
    """One contiguous slice of a scope's local IDs mapped to project-wide IDs."""

    scope: int
    start: int
    stop: int
    first_id: int


def reserve(project_db, scope: int, stop: int, *, block_size: int = 1, limit: int = _MAX_ID) -> int:
    """Cover local positions [0, stop), returning the reserved upper bound.

    Extend by at least one block when requested. Earlier ranges are immutable,
    including those of a cancelled import. The scope must be stable and never reused.
    """
    if scope <= 0 or not 0 < stop <= limit or block_size <= 0:
        raise ValueError("invalid logical record range")
    with _id_write(project_db) as conn:
        conn.exec_driver_sql(
            f"CREATE TABLE IF NOT EXISTS {_TABLE} ("
            "first_id INTEGER PRIMARY KEY, scope INTEGER NOT NULL, start INTEGER NOT NULL, "
            "stop INTEGER NOT NULL CHECK(stop > start), UNIQUE(scope, start))"
        )
        previous = _last_id(conn)
        local = conn.exec_driver_sql(
            f"SELECT stop FROM {_TABLE} WHERE scope=? ORDER BY start DESC LIMIT 1", (scope,),
        ).scalar()
        start = local if local is not None else 0
        if stop <= start:
            return start
        stop = min(limit, max(stop, start + block_size))
        first_id = previous + 1
        if first_id + (stop - start - 1) > _MAX_ID:
            raise OverflowError("project record IDs exhausted")
        conn.exec_driver_sql(
            f"INSERT INTO {_TABLE}(first_id, scope, start, stop) VALUES(?,?,?,?)",
            (first_id, scope, start, stop),
        )
        return stop


def allocate(project_db, count: int = 1) -> int:
    """``count`` project-wide IDs with no scope behind them, returning the first. They come
    from the same sequence as `reserve`, so the two never hand out the same ID."""
    if count <= 0:
        raise ValueError("count must be positive")
    with _id_write(project_db) as conn:
        first_id = _last_id(conn) + 1
        if first_id + count - 1 > _MAX_ID:
            raise OverflowError("project record IDs exhausted")
        conn.exec_driver_sql(
            "INSERT INTO ms_project_meta(key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (_LAST_ID_KEY, str(first_id + count - 1)),
        )
        return first_id


@contextmanager
def _id_write(project_db):
    """The write lock of an ID handout: its own ``BEGIN IMMEDIATE``, or inside an open
    `publish()` that transaction's (the IDs then commit or roll back with it)."""
    with project_db.engine.begin() as conn:
        if getattr(project_db, "publication", None) is None:
            conn.exec_driver_sql("BEGIN IMMEDIATE")
        yield conn


def _last_id(conn) -> int:
    """The last ID either `reserve` or `allocate` handed out (inside their write transaction)."""
    exists = conn.exec_driver_sql(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (_TABLE,),
    ).first()
    ranged = conn.exec_driver_sql(
        f"SELECT first_id + (stop - start - 1) FROM {_TABLE} ORDER BY first_id DESC LIMIT 1"
    ).scalar() if exists else None
    plain = conn.exec_driver_sql("SELECT value FROM ms_project_meta WHERE key=?", (_LAST_ID_KEY,)).scalar()
    return max(int(ranged or 0), int(plain or 0))


def record_id(ranges: tuple[RecordRange, ...], local_id: int) -> int | None:
    """Resolve a local ID using a snapshot of that scope's ordered ranges."""
    index = bisect_right(ranges, local_id, key=_LOCAL_START) - 1
    if index < 0:
        return None
    item = ranges[index]
    if local_id >= item.stop:
        return None
    return item.first_id + (local_id - item.start)


class RecordRanges:
    """Read-only snapshot. Lookups never open a container or query SQLite."""

    def __init__(self, project_db) -> None:
        with project_db.engine.connect() as conn:
            exists = conn.exec_driver_sql(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (_TABLE,),
            ).first()
            rows = conn.exec_driver_sql(
                f"SELECT scope, start, stop, first_id FROM {_TABLE} ORDER BY first_id"
            ).all() if exists else ()
        self._by_id = tuple(RecordRange(*row) for row in rows)
        grouped = defaultdict(list)
        for item in self._by_id:
            grouped[item.scope].append(item)
        self._by_scope = {scope: tuple(items) for scope, items in grouped.items()}

    def for_scope(self, scope: int | None) -> tuple[RecordRange, ...]:
        return self._by_scope.get(scope, ())

    def source(self, identifier: int) -> tuple[int, int] | None:
        index = bisect_right(self._by_id, identifier, key=_GLOBAL_START) - 1
        if index >= 0:
            item = self._by_id[index]
            local = item.start + (identifier - item.first_id)
            if local < item.stop:
                return item.scope, local
        return None


# -- Atomic Arrow IPC TableSnapshot ------------------------------------------


class TableSnapshot:
    """Atomic, versioned Arrow IPC table snapshot backed by ``catalog.ContainerWriter`` and ``ms_project_meta``."""

    def __init__(self, project_db, *, role: str, meta_key: str, folder: str | Path | None = None):
        self.db = project_db
        self.role = str(role)
        self.meta_key = str(meta_key)
        self._folder = Path(folder) if folder is not None else None

    def _target_folder(self) -> Path:
        if self._folder is not None:
            return self._folder
        layout = strata_layout.for_project(self.db)
        if layout is not None:
            root = layout.root(self.role)
            if root is not None:
                return root
        base = project_root(self.db)
        return (base / "data" / "snapshots") if base is not None else Path("data/snapshots")

    def descriptor(self) -> dict[str, Any] | None:
        """Return the active snapshot descriptor with ``path`` resolved, or ``None``."""
        with self.db.engine.connect() as conn:
            raw = conn.exec_driver_sql(
                "SELECT value FROM ms_project_meta WHERE key=?", (self.meta_key,)
            ).scalar()
        if not raw:
            return None
        info = json.loads(raw)
        if info.get("path"):
            info["path"] = resolve_path(self.db, info["path"])
        return info

    def publish(
        self,
        table: pa.Table,
        *,
        meta: dict[str, Any] | None = None,
        generation_id: int | None = None,
        shard_rows: int = 4096,
    ) -> dict[str, Any]:
        """Stage ``table`` into an IPC container, commit it, and atomically publish its descriptor."""
        ipc.check_schema(table.schema)
        folder = self._target_folder()
        folder.mkdir(parents=True, exist_ok=True)
        part_token = f"{self.role}:{uuid.uuid4().hex}"
        with tempfile.TemporaryDirectory(prefix="ms_snap_", dir=str(folder)) as stage_dir:
            part_path = Path(stage_dir) / "snapshot.arrows"
            step = max(1, int(shard_rows))
            app = ipc.Appender.create(part_path, table.schema, {"format": shard_mod.FORMAT, "kind": "table_snapshot", "role": self.role}, durable=False)
            if table.num_rows == 0:
                app.commit([ipc.encode(table.schema, [], dict(base_id=0, slot_count=0, n_records=0, part=part_token))])
            else:
                app.commit(
                    ipc.encode(
                        table.schema,
                        table.slice(i, step).to_batches(),
                        dict(base_id=i, slot_count=min(step, table.num_rows - i),
                             n_records=min(step, table.num_rows - i), part=part_token),
                    )
                    for i in range(0, table.num_rows, step)
                )
            receipt = catalog.file_row(part_path, role=self.role, generation_id=generation_id, part=part_token)
            with catalog.ContainerWriter(self.db, folder, generation_id=generation_id, role=self.role) as writer:
                committed = writer.commit_parts([receipt])
                writer.seal()
        shard_ids = committed[0]["shards"]
        first_shard = catalog.get_shard(self.db, shard_ids[0])
        if first_shard is None:
            raise RuntimeError(f"failed to resolve committed snapshot shard for {self.role}")
        stored_rel = store_path(self.db, first_shard["path"])
        shard_indices = [catalog.split_shard_id(sid)[1] for sid in shard_ids]
        payload = {
            "role": self.role,
            "path": stored_rel,
            "file_id": int(first_shard["file_id"]),
            "shards": shard_indices,
            "n_rows": int(table.num_rows),
            "part": part_token,
            **(dict(meta) if meta else {}),
        }
        with self.db.engine.begin() as conn:
            conn.exec_driver_sql(
                "INSERT INTO ms_project_meta(key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (self.meta_key, json.dumps(payload, sort_keys=True)),
            )
        return {**payload, "path": resolve_path(self.db, stored_rel)}

    def read(self, columns: list[str] | None = None) -> pa.Table | None:
        """Read the active snapshot table (optionally projecting ``columns``), or ``None`` if absent."""
        desc = self.descriptor()
        if desc is None or not desc.get("path"):
            return None
        path = Path(desc["path"])
        if not path.is_file():
            return None
        info, index = ipc.read_index_table(path)
        wanted = desc.get("shards")
        if wanted is not None:
            rows = index.take(wanted).to_pylist()
        else:
            rows = [r for r in index.to_pylist() if not r["retired"]]
        return ipc.read_table(path, info, rows, columns)

    def clear(self) -> int:
        """Remove snapshot metadata and delete its catalog containers."""
        with self.db.engine.begin() as conn:
            conn.exec_driver_sql("DELETE FROM ms_project_meta WHERE key=?", (self.meta_key,))
        return catalog.remove(self.db, self.role)


# -- 4-Mode CollectionStore & Collection -------------------------------------


class CollectionStore:
    """Unified collection store supporting all 4 MolSuite storage modes:
    ``"sqlite"``, ``"sqlite+volumes"``, ``"ipc"``, and ``"strata"``.
    """

    def __init__(self, root: str | Path, mode: StorageMode = "strata", *, directory: str = "data", db=None):
        if mode not in STORAGE_MODES:
            raise ValueError(f"unsupported storage mode {mode!r}; expected one of {STORAGE_MODES}")
        self.root = Path(root).expanduser().resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.mode: StorageMode = mode
        self.directory = directory
        self._owns_db = db is None and mode != "ipc"
        if mode == "ipc":
            self.db = None
        else:
            self.db = db if db is not None else ProjectStore.open_at(self.root / "project.db", storage_mode=mode)

    def __enter__(self) -> "CollectionStore":
        return self

    def __exit__(self, *_exc) -> None:
        self.close()

    def close(self) -> None:
        if self._owns_db and self.db is not None:
            self.db.disconnect()
            self.db = None

    def create_collection(
        self,
        name: str,
        *,
        model,
        key: tuple[str, ...] = (),
        records_per_shard: int = 256,
        immutable: bool = False,
    ) -> "Collection":
        if not name.isidentifier() or records_per_shard < 1:
            raise ValueError("invalid collection name or shard size")
        columns = compile_columns(model)
        if self.mode in ("ipc", "strata"):
            ipc.check_schema(arrow_schema(columns))
        blob_cols = tuple(c.name for c in columns if c.kind == "binary") if self.mode == "sqlite+volumes" else ()
        sql_cols = (
            tuple(Column(c.name, "int64", c.nullable) if c.name in blob_cols else c for c in columns)
            if blob_cols
            else columns
        )
        table = sql_table(f"collection_{name}", sql_cols, key) if self.mode in ("sqlite", "sqlite+volumes") else None
        spec = {
            "columns": [asdict(c) for c in columns],
            "key": list(key),
            "shard_rows": int(records_per_shard),
            "mode": self.mode,
            "blob_columns": list(blob_cols),
            "immutable": bool(immutable),
        }
        raw_spec = json.dumps(spec, sort_keys=True)
        policy = json.dumps({"shard_rows": int(records_per_shard)}, sort_keys=True)
        rel_dir = f"{self.directory}/{name}" if self.mode == "strata" else ""
        if self.mode == "ipc":
            with (self.root / f"{name}.json").open("x") as f:
                f.write(raw_spec)
        else:
            if self.mode == "strata":
                strata_layout.configure(self.db, {name: name}, directory=self.directory)
            with self.db.engine.begin() as conn:
                conn.exec_driver_sql("BEGIN IMMEDIATE")
                existing = conn.exec_driver_sql(
                    "SELECT spec_json FROM ms_collections WHERE name=?", (name,)
                ).scalar()
                if existing and existing != "{}":
                    raise ValueError(f"collection {name!r} already exists")
                conn.exec_driver_sql(
                    "INSERT INTO ms_collections "
                    "(name, domain, mode, directory, spec_json, schema_version, policy_json, "
                    "parent_collection_id, immutable, next_seq, created_at) "
                    "VALUES (?, 'table', ?, ?, ?, 1, ?, NULL, ?, 0, CURRENT_TIMESTAMP) "
                    "ON CONFLICT(name) DO UPDATE SET "
                    "domain='table', mode=excluded.mode, directory=excluded.directory, "
                    "spec_json=excluded.spec_json, policy_json=excluded.policy_json, "
                    "immutable=excluded.immutable",
                    (name, self.mode, rel_dir, raw_spec, policy, 1 if immutable else 0),
                )
                if table is not None:
                    table.create(conn, checkfirst=True)
        return self.open_collection(name)

    def open_collection(self, name: str) -> "Collection":
        if not name.isidentifier():
            raise ValueError("invalid collection name")
        if self.mode == "ipc":
            raw_spec = (self.root / f"{name}.json").read_text()
        else:
            with self.db.engine.connect() as conn:
                raw_spec = conn.exec_driver_sql(
                    "SELECT spec_json FROM ms_collections WHERE name=? AND spec_json != '{}'", (name,)
                ).scalar_one()
        spec = json.loads(raw_spec)
        columns = tuple(Column(**c) for c in spec["columns"])
        return Collection(
            self,
            name,
            columns,
            tuple(spec["key"]),
            int(spec["shard_rows"]),
            blob_columns=tuple(spec.get("blob_columns", ())),
            immutable=bool(spec.get("immutable", False)),
        )


class Collection:
    """Typed tabular collection backed by ``sqlite``, ``sqlite+volumes``, ``ipc``, or ``strata``."""

    def __init__(
        self,
        store: CollectionStore,
        name: str,
        columns: tuple[Column, ...],
        key: tuple[str, ...],
        shard_rows: int,
        *,
        blob_columns: tuple[str, ...] = (),
        immutable: bool = False,
    ):
        self.store = store
        self.name = name
        self.columns = columns
        self.key = key
        self.shard_rows = shard_rows
        self.blob_columns = blob_columns
        self.immutable = immutable
        self.schema = arrow_schema(columns)
        self.path = store.root / f"{name}.arrows"
        if store.mode in ("sqlite", "sqlite+volumes"):
            sql_cols = (
                tuple(Column(c.name, "int64", c.nullable) if c.name in blob_columns else c for c in columns)
                if blob_columns
                else columns
            )
            self.table = sql_table(f"collection_{name}", sql_cols, key)
        else:
            self.table = None

    def append(self, data: pa.Table | pa.RecordBatch) -> int:
        if isinstance(data, pa.RecordBatch):
            data = pa.Table.from_batches([data])
        if not isinstance(data, pa.Table) or not data.schema.equals(self.schema):
            raise ValueError("incoming batch schema differs from the collection schema")
        if any(not f.nullable and data[f.name].null_count for f in self.schema):
            raise ValueError("null in a required column")
        n_rows = len(data)
        if not n_rows:
            return 0

        mode = self.store.mode
        if mode == "sqlite":
            with self.store.db.engine.begin() as conn:
                for batch in data.to_batches(max_chunksize=4096):
                    conn.execute(self.table.insert(), batch.to_pylist())
            return n_rows

        if mode == "sqlite+volumes":
            blob_set = set(self.blob_columns)
            series = self.name[:16]
            with self.store.db.get_session() as session:
                for batch in data.to_batches(max_chunksize=4096):
                    rows = batch.to_pylist()
                    if blob_set:
                        payloads: list[Payload] = []
                        slots: list[tuple[int, str]] = []
                        for r_idx, row in enumerate(rows):
                            for col in self.blob_columns:
                                val = row[col]
                                if val is not None:
                                    slots.append((r_idx, col))
                                    payloads.append(Payload(val, kind=col, series=series))
                        if payloads:
                            ids = self.store.db.payloads.put(session, payloads)
                            for (r_idx, col), pid in zip(slots, ids):
                                rows[r_idx][col] = pid
                    session.connection().execute(self.table.insert(), rows)
                session.commit()
            return n_rows

        if mode == "ipc":
            lock = own(self.path.with_suffix(".lock"))
            try:
                app = (
                    ipc.Appender(self.path)
                    if self.path.exists()
                    else ipc.Appender.create(self.path, self.schema, {"immutable": self.immutable})
                )
                base = sum(row["n_records"] for row in app.rows)

                def _shards():
                    for i in range(0, n_rows, self.shard_rows):
                        part = data.slice(i, self.shard_rows)
                        yield ipc.encode(
                            self.schema,
                            part.to_batches(),
                            dict(base_id=base + i, slot_count=len(part), n_records=len(part)),
                        )

                app.commit(_shards())
            finally:
                lock.close()
            return n_rows

        # mode == "strata": bucketed catalog containers via ContainerWriter.
        layout = strata_layout.for_project(self.store.db)
        folder = layout.root(self.name) if layout is not None else (self.store.root / self.store.directory / self.name)
        folder.mkdir(parents=True, exist_ok=True)
        part_token = f"{self.name}:{uuid.uuid4().hex}"
        with tempfile.TemporaryDirectory(prefix="ms_col_", dir=str(folder)) as stage_dir:
            part_path = Path(stage_dir) / "part.arrows"
            app_meta = {"format": shard_mod.FORMAT, **({"immutable": True} if self.immutable else {})}
            step = max(1, int(self.shard_rows))
            app = ipc.Appender.create(part_path, self.schema, app_meta, durable=False)
            app.commit(
                ipc.encode(
                    self.schema,
                    data.slice(i, step).to_batches(),
                    dict(base_id=i, slot_count=min(step, n_rows - i),
                         n_records=min(step, n_rows - i), part=part_token),
                )
                for i in range(0, n_rows, step)
            )
            receipt = catalog.file_row(part_path, role=self.name, generation_id=None, part=part_token)
            with catalog.ContainerWriter(self.store.db, folder, generation_id=None, role=self.name) as writer:
                (published,) = writer.commit_parts([receipt])
                if published.get("error"):
                    raise OSError(published["error"])
        return n_rows

    def _sql_table(self, rows: list[dict], schema: pa.Schema) -> pa.Table:
        """SQLite rows as Arrow; in ``sqlite+volumes`` the blob columns' payload ids become their bytes."""
        blob_wanted = [f.name for f in schema if f.name in self.blob_columns]
        if blob_wanted and rows:
            ids = {row[c] for row in rows for c in blob_wanted if row[c] is not None}
            blobs = self.store.db.payloads.get_many(ids) if ids else {}
            for row in rows:
                for c in blob_wanted:
                    pid = row[c]
                    if pid is not None:
                        row[c] = blobs[pid]
        return pa.Table.from_pylist(rows, schema=schema)

    def read(self, columns: list[str] | None = None) -> pa.Table:
        schema = self.schema if columns is None else pa.schema([self.schema.field(name) for name in columns])
        mode = self.store.mode

        if mode in ("sqlite", "sqlite+volumes"):
            with self.store.db.engine.connect() as conn:
                query = sa.select(*(self.table.c[f.name] for f in schema))
                rows = [dict(r) for r in conn.execute(query).mappings().all()]
            return self._sql_table(rows, schema)

        if mode == "ipc":
            if not self.path.exists():
                return pa.Table.from_batches([], schema=schema)
            info, index = ipc.read_index(self.path)
            return ipc.read_table(self.path, info, index, columns)

        # mode == "strata"
        tables = []
        for frow in catalog.files(self.store.db, catalog.shard_spec(role=self.name, generation_id=None)):
            path = Path(frow["path"])
            info, index = ipc.read_index(path)
            live = [r for r in index if not r["retired"]]
            if live:
                tables.append(ipc.read_table(path, info, live, columns))
        if not tables:
            return pa.Table.from_batches([], schema=schema)
        return pa.concat_tables(tables) if len(tables) > 1 else tables[0]

    # -- the table protocol (``ms_flow.table``): one way to read, whatever the mode ---------------

    def _files(self) -> list[Path]:
        if self.store.mode == "ipc":
            return [self.path] if self.path.exists() else []
        return [Path(f["path"]) for f in catalog.files(
            self.store.db, catalog.shard_spec(role=self.name, generation_id=None))]

    def parts(self):
        """What :func:`ms_flow.table.scan` reads: one part per live shard of a container mode, the
        whole table in a SQLite mode (where :meth:`scan` pushes the predicate down instead)."""
        if self.store.mode in ("sqlite", "sqlite+volumes"):
            return [{"sql": True}]
        out = []
        for path in self._files():
            info, index = ipc.read_index(path)
            out += [{"path": path, "info": info, "entry": row} for row in index if not row["retired"]]
        return out

    def read_part(self, part, columns) -> pa.Table:
        schema = pa.schema([self.schema.field(name) for name in columns])
        if part.get("sql"):
            with self.store.db.engine.connect() as conn:
                rows = [dict(r) for r in conn.execute(sa.select(*(self.table.c[c] for c in columns))).mappings()]
            return self._sql_table(rows, schema)
        return ipc.read_table(part["path"], part["info"], [part["entry"]], list(columns))

    def _sql_where(self, where, ids, key: str):
        clauses, params = [], []
        if where is not None:
            sql, bound = where.to_sql()
            clauses.append(sql)
            params += bound
        if ids is not None:  # the id range in SQL, the bitset in Arrow
            found = ids.ids()
            if not len(found):
                clauses.append("0")
            else:
                clauses.append(f'"{key}" BETWEEN ? AND ?')
                params += [int(found[0]), int(found[-1])]
        return (" WHERE " + " AND ".join(clauses)) if clauses else "", params

    def _sql_select(self, columns, where, ids, key, order=(), limit=None, offset=0):
        quoted = ", ".join(f'"{c}"' for c in columns)
        where_sql, params = self._sql_where(where, ids, key)
        sql = f'SELECT {quoted} FROM "{self.table.name}"{where_sql}'
        if order:
            terms = []
            for expr, direction in order:
                expr_sql, bound = expr.to_sql()
                terms.append(f"{expr_sql} {'DESC' if direction == 'descending' else 'ASC'}")
                params += bound
            sql += " ORDER BY " + ", ".join(terms)
        if limit is not None or offset:
            sql += " LIMIT ? OFFSET ?"
            params += [-1 if limit is None else int(limit), int(offset)]
        return sql, params

    def scan(self, columns, *, where=None, ids=None, key: str | None = None,
             batch_rows: int = 65536):
        """The rows matching ``where`` (a :class:`ms_flow.table.Expr`) and in ``ids`` (an IdSet of
        ``key``, the first key column by default), as a stream of tables. SQLite modes run the
        predicate as SQL (``Expr.to_sql``), the container modes as Arrow over each shard."""
        key = key or (self.key[0] if self.key else "id")
        columns = list(dict.fromkeys(columns))
        if self.store.mode not in ("sqlite", "sqlite+volumes"):
            yield from table_protocol.scan(_PartReader(self), columns, where=where, ids=ids, key=key)
            return
        read_cols = columns + ([key] if ids is not None and key not in columns else [])
        schema = pa.schema([self.schema.field(c) for c in read_cols])
        sql, params = self._sql_select(read_cols, where, ids, key)
        with self.store.db.engine.connect() as conn:
            cursor = conn.exec_driver_sql(sql, tuple(params))
            while rows := cursor.fetchmany(batch_rows):
                table = self._sql_table([dict(zip(read_cols, r)) for r in rows], schema)
                if ids is not None:
                    table = table.filter(pa.array(ids.contains(table[key].to_numpy())))
                if table.num_rows:
                    yield table.select(columns)

    def query(self, columns, *, where=None, ids=None, order=(), limit: int | None = None, offset: int = 0,
              key: str | None = None) -> pa.Table:
        """:func:`ms_flow.table.query` over this collection: in a SQLite mode one statement
        (``WHERE``, ``ORDER BY``, ``LIMIT``), nulls first ascending and last descending in every mode."""
        key = key or (self.key[0] if self.key else "id")
        order = [(table_protocol.col(e) if isinstance(e, str) else e, d) for e, d in order]
        if self.store.mode not in ("sqlite", "sqlite+volumes"):
            return table_protocol.query(_PartReader(self), columns, where=where, ids=ids, order=order,
                                        limit=limit, offset=offset, key=key)
        if ids is not None:  # ponytail: the bitset filters in Arrow, so the order and the page too
            return table_protocol.query(_Scanned(self, where, ids, key), columns, order=order,
                                        limit=limit, offset=offset, key=key)
        columns = list(dict.fromkeys(columns))
        sql, params = self._sql_select(columns, where, None, key, order, limit, offset)
        with self.store.db.engine.connect() as conn:
            rows = [dict(zip(columns, r)) for r in conn.exec_driver_sql(sql, tuple(params))]
        return self._sql_table(rows, pa.schema([self.schema.field(c) for c in columns]))

    def count(self) -> int:
        mode = self.store.mode
        if mode in ("sqlite", "sqlite+volumes"):
            with self.store.db.engine.connect() as conn:
                return int(conn.execute(sa.select(sa.func.count()).select_from(self.table)).scalar_one())
        if mode == "ipc":
            if not self.path.exists():
                return 0
            _, index = ipc.read_index_table(self.path)
            return int(sum(r["n_records"] for r in index.to_pylist() if not r["retired"]))
        return int(catalog.record_count(self.store.db, catalog.shard_spec(role=self.name, generation_id=None), whole=True))



class _PartReader:
    """A collection as a :class:`ms_flow.table.Source` (its shards)."""

    def __init__(self, collection: "Collection"):
        self.collection, self.schema = collection, collection.schema

    def parts(self):
        return self.collection.parts()

    def read(self, part, columns):
        return self.collection.read_part(part, columns)


class _Scanned:
    """A SQLite collection read through its pushed-down scan, as one part."""

    def __init__(self, collection: "Collection", where, ids, key):
        self.collection, self.where, self.ids, self.key = collection, where, ids, key
        self.schema = collection.schema

    def parts(self):
        return [{}]

    def read(self, part, columns):
        tables = list(self.collection.scan(columns, where=self.where, ids=self.ids, key=self.key))
        if not tables:
            return pa.schema([self.schema.field(c) for c in columns]).empty_table()
        return pa.concat_tables(tables)

__all__ = [
    "GroupedTable",
    "Table",
    "ShardLookup",
    "ShardPages",
    "decode_shard",
    "encode_shard",
    "MAX_FILE_SHARDS",
    "MAX_PART_RECORDS",
    "PART_SUFFIX",
    "pack_table",
    "split_shard_id",
    "unpack_table",
    "IdSet",
    "is_dense",
    "compare_protocols",
    "CONTAINER_SHIFT",
    "Column",
    "Collection",
    "CollectionStore",
    "CASCADE",
    "DeltaCollection",
    "RESTRICT",
    "Relation",
    "Restricted",
    "SET_NULL",
    "cascade_delete",
    "declare_relations",
    "open_delta",
    "open_table",
    "tidy_tables",
    "orphans",
    "relations",
    "active_role_overrides",
    "add_to_entity_set",
    "compact_deltas",
    "compact_role_overrides",
    "delete_entity_set",
    "list_entity_sets",
    "or_container_role_mask",
    "read_entity_set",
    "read_entity_set_bits",
    "remove_from_entity_set",
    "set_role_overrides",
    "write_entity_set",
    "Int32",
    "Int64",
    "MAX_CONTAINER_ID",
    "MAX_ROW_INDEX",
    "MAX_SHARD_INDEX",
    "ROW_BITS",
    "RecordRange",
    "RecordRanges",
    "SHARD_BITS",
    "SHARD_SHIFT",
    "STORAGE_MODES",
    "StorageMode",
    "TableSnapshot",
    "UInt32",
    "arrow_schema",
    "compile_columns",
    "configure_layout",
    "configure_payloads",
    "activate_version", "active_version_id", "configure_project", "create_version", "ensure_collection", "get_collection", "list_collections",
    "allocate",
    "reserve",
    "format_entity_id",
    "is_entity_id",
    "layout_for",
    "pack_entity_id",
    "payload_files",
    "payload_locations",
    "payload_profile",
    "project_root",
    "record_id",
    "resolve_path",
    "sql_table",
    "store_path",
    "unpack_entity_id",
]
