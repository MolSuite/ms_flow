"""Public Strata API for tables, ID sets and project storage."""

from __future__ import annotations

from bisect import bisect_right
from collections import defaultdict
from contextlib import contextmanager
from dataclasses import dataclass
from operator import attrgetter
from typing import Any

from ms_flow import strata_layout, strata_payloads
from ms_flow.collection_schema import (
    Column,
    Int32,
    Int64,
    UInt32,
    arrow_schema,
    compile_columns,
)
from ms_flow.core.data import catalog, container as ipc
from ms_flow.core.data.encoded import EncodedTable, encode_table
from ms_flow.core.data.exclusions import active_exclusions, exclude, restore
from ms_flow.core.data.idset import IdSet, is_dense
from ms_flow.core.data.groups import compare as compare_protocols, read_places
from ms_flow.core.data.keyed import Table, container_usage, open_table, tidy_groups, tidy_tables
from ms_flow.core.data.pages import ShardPages, shards_with_ids
from ms_flow.core.data.references import ContainerReferences
from ms_flow.core.data.segments import release_retained_segments, seal_open_segments
from ms_flow.core.data.sql_table import STORAGE_MODES, StorageMode
from ms_flow.core.data.shard_lookup import ShardLookup, decode_shard, encode_shard
from ms_flow.core.data.overlays import (
    active_role_overrides,
    add_to_entity_set,
    compact_role_overrides,
    delete_entity_set,
    list_entity_sets,
    read_entity_set,
    read_entity_set_bits,
    read_entity_set_union,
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


MAX_FILE_SHARDS = catalog.MAX_SHARDS
MAX_FILE_BYTES = catalog.MAX_BYTES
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
        _set_last_id(conn, first_id + count - 1)
        return first_id


def id_high_water(project_db) -> int:
    """The greatest allocated or reserved project-wide ID, including retired records."""
    with project_db.engine.connect() as conn:
        return _last_id(conn)


def advance_id_sequence(project_db, last_id: int) -> None:
    """Keep future allocations above IDs adopted by a caller in the same publication."""
    if not 0 <= last_id <= _MAX_ID:
        raise ValueError("invalid project record ID")
    with _id_write(project_db) as conn:
        if last_id > _last_id(conn):
            _set_last_id(conn, last_id)


def _set_last_id(conn, last_id):
    conn.exec_driver_sql(
        "INSERT INTO ms_project_meta(key, value) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (_LAST_ID_KEY, str(last_id)),
    )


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


__all__ = [
    "Table",
    "ContainerReferences",
    "ShardLookup",
    "ShardPages",
    "decode_shard",
    "encode_shard",
    "MAX_FILE_SHARDS",
    "MAX_FILE_BYTES",
    "EncodedTable",
    "encode_table",
    "pack_table",
    "shards_with_ids",
    "split_shard_id",
    "unpack_table",
    "IdSet",
    "is_dense",
    "compare_protocols",
    "read_places",
    "CONTAINER_SHIFT",
    "Column",
    "CASCADE",
    "RESTRICT",
    "Relation",
    "Restricted",
    "SET_NULL",
    "cascade_delete",
    "declare_relations",
    "open_table",
    "tidy_tables",
    "tidy_groups",
    "release_retained_segments",
    "seal_open_segments",
    "container_usage",
    "orphans",
    "relations",
    "active_role_overrides",
    "active_exclusions",
    "add_to_entity_set",
    "compact_role_overrides",
    "delete_entity_set",
    "exclude",
    "list_entity_sets",
    "or_container_role_mask",
    "read_entity_set",
    "read_entity_set_bits",
    "read_entity_set_union",
    "remove_from_entity_set",
    "restore",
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
    "store_path",
    "unpack_entity_id",
]
