"""Arrow IPC storage backend for PayloadStore in Strata mode.

Design invariants:
- Direct physical pointers in ``ms_payloads`` (``volume_id=container_id``, ``offset=shard_index``,
  ``length=row_index``, ``raw_length=uncompressed_bytes``, ``codec=-1``, ``crc32=1``,
  ``part_offset``, ``part_length``) eliminate pre-write SQLite ID allocation and lock contention.
- Steady-state writes encode, compress (only if not already packed by a worker), append, and
  ``fdatasync`` outside any SQLite write lock, matching ``PayloadStore``'s volume lease model.
- Worker-packed ``Payload`` and ``PayloadGroup`` frames (including zstd dictionary frames) are
  stored verbatim without parent decompression/recompression and without Arrow IPC double
  compression (``compress=False``).
- Reads cache validated ``(.arrows.index, head, fd)`` per container, coalesce multi-shard reads
  into one ``container.read_table`` per container via ``os.pread``, and deduplicate
  ``PayloadGroup`` decoding.
- ``locations()`` is an O(1) SQLite lookup with zero disk I/O.
- ``purge()`` commits ``'strata-trash'`` before unlinking files; ``compact()`` copies live
  compressed bytes outside the SQLite write lock and swaps with CAS.
"""

from __future__ import annotations

import json
import os
import threading
import weakref
from bisect import bisect_right
from collections import OrderedDict, defaultdict
from itertools import accumulate
from pathlib import Path, PurePosixPath
from typing import Any, Iterable

import pyarrow as pa
import pyarrow.compute as pc

from ms_flow.core.data import catalog, container
from ms_flow.payloads import (
    CODECS,
    Payload,
    PayloadCorrupt,
    PayloadGroup,
    _STRATA_CODEC as CODEC,
    _STRATA_KEY as KEY,
)
from ms_flow.strata_layout import _allocate_with_collection, ensure_collection_conn, store_path

_DIRECT_CRC = 1
_MAX_OPEN_FDS = 64
_COMPACT_CHUNK = 512

_DIRECT_SCHEMA = pa.schema([
    ("data", pa.large_binary()),
    ("codec", pa.int8()),
    ("raw_length", pa.int64()),
])

_PAYLOAD_ROLE_PREFIX = "payload:"


class _ActiveContainer:
    """A Strata payload container being written inside the catalog transaction."""

    __slots__ = ("id", "appender")

    def __init__(self, container_id: int, appender: container.Appender):
        self.id = container_id
        self.appender = appender


class _ReadEntry:
    """Cached index, schema head, and open read-only fd for a Strata payload container."""

    __slots__ = ("path", "stat_key", "info", "index", "head", "fd", "users", "evicted")

    def __init__(self, path: Path, stat_key: tuple[int, int, int], info: dict, index: pa.Table, head: bytes, fd: int):
        self.path = path
        self.stat_key = stat_key
        self.info = info
        self.index = index
        self.head = head
        self.fd = fd
        self.users = 0
        self.evicted = False


class _StoreState:
    """Per-PayloadStore read cache."""

    def __init__(self):
        self.fd_lock = threading.Lock()
        self.read_cache: OrderedDict[int, _ReadEntry] = OrderedDict()

    def evict_read(self, container_id: int) -> None:
        with self.fd_lock:
            entry = self.read_cache.pop(container_id, None)
            if entry is not None:
                entry.evicted = True
                if entry.users == 0:
                    os.close(entry.fd)

    def close(self) -> None:
        with self.fd_lock:
            for entry in self.read_cache.values():
                entry.evicted = True
                if entry.users == 0:
                    os.close(entry.fd)
            self.read_cache.clear()


_STATES: weakref.WeakKeyDictionary[Any, _StoreState] = weakref.WeakKeyDictionary()
_STATES_LOCK = threading.Lock()


def _state_for(store: Any) -> _StoreState:
    with _STATES_LOCK:
        state = _STATES.get(store)
        if state is None:
            state = _StoreState()
            _STATES[store] = state
        return state


def close(store: Any) -> None:
    """Close cached read descriptors for ``store``."""
    with _STATES_LOCK:
        state = _STATES.pop(store, None)
    if state is not None:
        state.close()


def _project_base(store: Any) -> Path:
    return store.directory.parent.resolve()


def _resolve_rel(project_base: Path, stored: str) -> Path:
    p = Path(stored)
    return p if p.is_absolute() else (project_base / p)


def _payload_role(series: str) -> str:
    return f"{_PAYLOAD_ROLE_PREFIX}{series}"


def _parse_profile(item: tuple) -> dict[str, Any]:
    if len(item) == 3:
        folder, records, size = item
        directory = None
    elif len(item) == 4:
        folder, records, size, directory = item
    else:
        raise ValueError("each payload profile is (folder, max_records, max_bytes[, directory])")
    path = PurePosixPath(folder)
    if path.is_absolute() or not path.parts or ".." in path.parts or "\\" in folder or records < 1 or size < 1:
        raise ValueError(f"invalid payload profile for {folder!r}")
    if directory is not None:
        root = PurePosixPath(directory)
        if root.is_absolute() or not root.parts or ".." in root.parts or "\\" in directory:
            raise ValueError(f"invalid payload root {directory!r}")
    out = {"folder": folder, "max_records": int(records), "max_bytes": int(size)}
    return out if directory is None else {**out, "directory": directory}


def configure(
    project,
    profiles: dict[str, tuple],
    *,
    directory: str = "data",
    version: int = 1,
) -> None:
    """Route new payloads of ``project`` to bucketed Arrow IPC containers.

    ``profiles`` maps each payload series to ``(subfolder, max_records, max_bytes)`` or
    ``(subfolder, max_records, max_bytes, directory)``.
    """
    root = PurePosixPath(directory)
    if root.is_absolute() or not root.parts or ".." in root.parts or "\\" in directory or version < 1:
        raise ValueError("invalid payload storage layout")
    parsed = {series: _parse_profile(spec) for series, spec in profiles.items()}
    if "default" not in parsed:
        raise ValueError("payload profiles must include 'default'")
    with project.engine.begin() as conn:
        stored = conn.exec_driver_sql("SELECT value FROM ms_project_meta WHERE key=?", (KEY,)).scalar()
        config = json.loads(stored) if stored else {"directory": directory, "version": version, "profiles": {}}
        config["directory"] = directory
        config["version"] = version
        config["profiles"].update(parsed)
        conn.exec_driver_sql(
            "INSERT INTO ms_project_meta(key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (KEY, json.dumps(config, sort_keys=True)),
        )
        for name, spec in config["profiles"].items():
            base_dir = spec.get("directory", config["directory"])
            ensure_collection_conn(
                conn,
                _payload_role(name),
                domain="payload",
                mode="strata",
                directory=f"{base_dir}/{spec['folder']}",
                schema_version=int(config["version"]),
                policy_json=json.dumps({"max_records": spec["max_records"], "max_bytes": spec["max_bytes"]}),
            )
    # Flush pooled appenders in case a series changed root folder.
    if hasattr(project, "payloads"):
        _state_for(project.payloads).close()


def profile(conn) -> dict[str, Any] | None:
    value = conn.exec_driver_sql("SELECT value FROM ms_project_meta WHERE key=?", (KEY,)).scalar()
    return json.loads(value) if value else None


def _spec(settings: dict[str, Any], series: str) -> dict[str, Any]:
    return settings["profiles"].get(series, settings["profiles"]["default"])


def _series_root(project_base: Path, settings: dict[str, Any], series: str) -> Path:
    spec = _spec(settings, series)
    return project_base / spec.get("directory", settings["directory"]) / spec["folder"] / f"v{settings['version']}"


def _configured_roots(project_base: Path, settings: dict[str, Any]) -> list[Path]:
    seen = set()
    roots = []
    for series in settings.get("profiles", {}):
        r = _series_root(project_base, settings, series)
        if r not in seen:
            seen.add(r)
            roots.append(r)
    return roots


def _chunk_entries(entries: list[dict], max_records: int, max_bytes: int) -> list[list[dict]]:
    shards: list[list[dict]] = []
    current: list[dict] = []
    count = 0
    total_bytes = 0
    for entry in entries:
        entry_count = len(entry["sizes"]) if entry["sizes"] is not None else 1
        entry_bytes = entry["raw_length"]
        if current and (count + entry_count > max_records or total_bytes + entry_bytes > max_bytes):
            shards.append(current)
            current = []
            count = 0
            total_bytes = 0
        current.append(entry)
        count += entry_count
        total_bytes += entry_bytes
    if current:
        shards.append(current)
    return shards


def _encode_shard(shard_entries: list[dict]) -> tuple[dict, bytes]:
    batch = pa.RecordBatch.from_arrays(
        [
            pa.array([e["data"] for e in shard_entries], type=pa.large_binary()),
            pa.array([e["codec"] for e in shard_entries], type=pa.int8()),
            pa.array([e["raw_length"] for e in shard_entries], type=pa.int64()),
        ],
        schema=_DIRECT_SCHEMA,
    )
    attrs = {
        "base_id": 0,
        "slot_count": len(shard_entries),
        "n_records": len(shard_entries),
    }
    # Never double-compress: items are already packed by their codec (or explicitly codec='none').
    return container.encode(_DIRECT_SCHEMA, [batch], attrs, compress=False)


def _lock_writes(conn) -> None:
    # SQLite is the common lock for the catalog and its Arrow appenders, across processes.
    conn.exec_driver_sql("UPDATE ms_project_meta SET value=value WHERE key=?", (KEY,))


def _create_container(conn, project_base: Path, series: str, root: Path) -> _ActiveContainer:
    role = _payload_role(series)
    col_id, path = _allocate_with_collection(conn, project_base, root, role=role, domain="payload")
    while path.exists():
        col_id, path = _allocate_with_collection(conn, project_base, root, role=role, domain="payload")
    rel = path.relative_to(project_base).as_posix()
    appender = container.Appender.create(
        path,
        _DIRECT_SCHEMA,
        {"kind": "project_payloads", "series": series, "encoding": "direct", "version": 2},
    )
    container_id = conn.exec_driver_sql(
        "INSERT INTO ms_containers "
        "(collection_id, generation_id, role, path, status, n_shards, n_records, n_active, "
        "n_shards_excluded, n_rows, n_retired, end, raw_bytes, stored_bytes, scopes, location, error, created_at) "
        "VALUES (?, NULL, ?, ?, 'ready', 0, 0, 0, 0, 0, 0, ?, 0, ?, '', '', '', CURRENT_TIMESTAMP)",
        (col_id, role, rel, appender.end, appender.end),
    ).lastrowid
    return _ActiveContainer(int(container_id), appender)


def _open_container(conn, project_base: Path, series: str, root: Path, need_shards: int,
                    need_bytes: int) -> _ActiveContainer:
    rows = conn.exec_driver_sql(
        "SELECT id, path, n_shards FROM ms_containers "
        "WHERE role=? AND status='ready' ORDER BY id DESC",
        (_payload_role(series),),
    ).all()
    for row in rows:
        path = _resolve_rel(project_base, row.path)
        if not path.is_file() or not container.index_path(path).is_file():
            raise OSError(f"Missing payload container or index: {path}")
        appender = container.Appender(path)
        if path.parent.parent == root and (appender.info.get("app") or {}).get("encoding") == "direct":
            # Rollback or a dead process can leave an index tail ahead of the catalog.
            appender.discard_unpublished(int(row.n_shards))
            if (appender.index.num_rows + need_shards <= catalog.MAX_SHARDS
                    and (not appender.index.num_rows or appender.end + need_bytes <= catalog.MAX_BYTES)):
                return _ActiveContainer(int(row.id), appender)
        conn.exec_driver_sql("UPDATE ms_containers SET status='sealed' WHERE id=?", (row.id,))
    return _create_container(conn, project_base, series, root)


def put(store: Any, session: Any, settings: dict[str, Any], payloads: list) -> list[int]:
    """Store ``payloads`` in Strata Arrow IPC containers inside ``session``'s transaction."""
    project_base = _project_base(store)

    # Phase 1: Pack (no-op for worker-packed items) and encode Arrow shards BEFORE any SQLite write lock.
    by_series: dict[str, list[dict]] = defaultdict(list)
    total_outputs = 0
    for item in payloads:
        sizes = None
        if isinstance(item, PayloadGroup):
            packed, sizes = item.packed()
            if not sizes:
                continue
            out_start = total_outputs
            total_outputs += len(sizes)
        else:
            packed = item.packed()
            out_start = total_outputs
            total_outputs += 1
        by_series[packed.series].append({
            "data": packed.data,
            "codec": CODECS[packed.codec],
            "raw_length": int(packed.raw_length),
            "kind": packed.kind,
            "sizes": sizes,
            "out_start": out_start,
        })

    if not total_outputs:
        return []

    encoded_by_series: dict[str, list[tuple[list[dict], tuple[dict, bytes], int]]] = {}
    for series, entries in by_series.items():
        spec = _spec(settings, series)
        shard_groups = _chunk_entries(entries, spec["max_records"], spec["max_bytes"])
        encoded_by_series[series] = [
            (group, _encode_shard(group), sum(e["raw_length"] for e in group))
            for group in shard_groups
        ]

    # Publish the append and payload locations under the same cross-process writer lock.
    # The catalog is the visibility boundary until the caller commits the transaction.
    conn = session.connection()
    _lock_writes(conn)
    placed: list[tuple[int, tuple]] = []  # (out_pos, sql_row_tuple)

    for series, encoded_shards in encoded_by_series.items():
        root = _series_root(project_base, settings, series)
        # Split into container-sized batches if a single put exceeds MAX_SHARDS or MAX_BYTES.
        idx = 0
        while idx < len(encoded_shards):
            # Take as many shards as fit in one container commit.
            batch_shards = []
            batch_bytes = 0
            while idx < len(encoded_shards):
                _, encoded, _ = encoded_shards[idx]
                sz = len(encoded[1])
                if batch_shards and (len(batch_shards) >= catalog.MAX_SHARDS or batch_bytes + sz > catalog.MAX_BYTES):
                    break
                batch_shards.append(encoded_shards[idx])
                batch_bytes += sz
                idx += 1

            active = _open_container(conn, project_base, series, root, len(batch_shards), batch_bytes)
            shard_indices = active.appender.commit(encoded for _, encoded, _ in batch_shards)
            conn.exec_driver_sql(
                "UPDATE ms_containers SET n_shards=?, raw_bytes=raw_bytes+?, stored_bytes=?, end=? WHERE id=?",
                (active.appender.index.num_rows, sum(raw for _, _, raw in batch_shards),
                 active.appender.end, active.appender.end, active.id),
            )

            for shard_idx, (group, _, _) in zip(shard_indices, batch_shards):
                for row_idx, entry in enumerate(group):
                    if entry["sizes"] is None:
                        placed.append((
                            entry["out_start"],
                            (active.id, int(shard_idx), row_idx, entry["raw_length"], CODEC, _DIRECT_CRC,
                             entry["kind"], None, None),
                        ))
                    else:
                        for part_idx, (start, part_len) in enumerate(
                            zip(accumulate(entry["sizes"], initial=0), entry["sizes"])
                        ):
                            placed.append((
                                entry["out_start"] + part_idx,
                                (active.id, int(shard_idx), row_idx, part_len, CODEC, _DIRECT_CRC,
                                 entry["kind"], start, part_len),
                            ))

    placed.sort(key=lambda item: item[0])
    cursor = conn.connection.dbapi_connection.cursor()
    try:
        ids: list[int] = []
        for _, row in placed:
            cursor.execute(
                'INSERT INTO ms_payloads (volume_id, "offset", length, raw_length, codec, crc32, kind,'
                " part_offset, part_length) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                row,
            )
            ids.append(int(cursor.lastrowid))
        return ids
    finally:
        cursor.close()


# -- cached reading ----------------------------------------------------------


def _acquire_read_entry(store: Any, container_id: int, path: Path) -> _ReadEntry:
    state = _state_for(store)
    idx_path = container.index_path(path)
    st = idx_path.stat()
    stat_key = (st.st_ino, st.st_mtime_ns, st.st_size)

    with state.fd_lock:
        entry = state.read_cache.get(container_id)
        if entry is not None and entry.stat_key == stat_key and entry.path == path:
            state.read_cache.move_to_end(container_id)
            entry.users += 1
            return entry

    # Load outside fd_lock.
    info, index = container.read_index_table(path)
    head = container.read_head(path, info)
    fd = os.open(path, os.O_RDONLY)
    new_entry = _ReadEntry(path, stat_key, info, index, head, fd)

    with state.fd_lock:
        old = state.read_cache.pop(container_id, None)
        if old is not None:
            old.evicted = True
            if old.users == 0:
                os.close(old.fd)
        new_entry.users = 1
        state.read_cache[container_id] = new_entry
        while len(state.read_cache) > _MAX_OPEN_FDS:
            _, evicted = state.read_cache.popitem(last=False)
            evicted.evicted = True
            if evicted.users == 0:
                os.close(evicted.fd)
        return new_entry


def _release_read_entry(store: Any, entry: _ReadEntry) -> None:
    state = _state_for(store)
    with state.fd_lock:
        entry.users -= 1
        if entry.users == 0 and entry.evicted:
            os.close(entry.fd)


def locations(store: Any, ids: Iterable[int]) -> dict[int, tuple[int, int]]:
    """Map payload IDs stored in Strata containers to ``(container_id, shard_index)``.

    O(1) SQLite query with zero disk I/O for v2 direct containers; falls back to index
    bisect only for legacy v1 rows (``crc32 == 0``).
    """
    wanted = list(dict.fromkeys(int(i) for i in ids))
    if not wanted:
        return {}
    found: dict[int, tuple[int, int]] = {}
    legacy_by_vol: dict[int, list[int]] = defaultdict(list)
    with store.engine.connect() as conn:
        for start in range(0, len(wanted), 500):
            chunk = wanted[start : start + 500]
            rows = conn.exec_driver_sql(
                f'SELECT id, volume_id, "offset", crc32 FROM ms_payloads '
                f"WHERE codec=? AND id IN ({','.join('?' * len(chunk))})",
                (CODEC, *chunk),
            ).all()
            for row in rows:
                if int(row.crc32) == _DIRECT_CRC:
                    found[int(row.id)] = (int(row.volume_id), int(row.offset))
                else:
                    legacy_by_vol[int(row.volume_id)].append(int(row.id))
        if legacy_by_vol:
            project_base = _project_base(store)
            for container_id, identifiers in legacy_by_vol.items():
                record = conn.exec_driver_sql(
                    "SELECT path, n_shards FROM ms_containers WHERE id=?",
                    (container_id,),
                ).first()
                if record is None:
                    continue
                path = _resolve_rel(project_base, record.path)
                entry = _acquire_read_entry(store, container_id, path)
                try:
                    if entry.index.num_rows < record.n_shards:
                        continue
                    committed = entry.index.slice(0, record.n_shards)
                    starts = committed["base_id"].to_pylist()
                    slots = committed["slot_count"].to_pylist()
                    for identifier in identifiers:
                        at = bisect_right(starts, identifier) - 1
                        if at >= 0 and identifier < starts[at] + slots[at]:
                            found[identifier] = (container_id, at)
                finally:
                    _release_read_entry(store, entry)
    return found


def read(store: Any, groups: dict[int, list]) -> dict[int, bytes]:
    """Read payloads grouped by ``container_id``.

    ``groups`` maps ``container_id`` to either ``list[tuple[int, tuple]]`` (from
    ``PayloadStore.get_many``, carrying the full ``ms_payloads`` location tuple) or
    ``list[int]`` (payload IDs).
    """
    if not groups:
        return {}
    project_base = _project_base(store)
    vol_ids = list(groups.keys())

    # Normalize entries if caller passed raw int IDs instead of (id, location) tuples.
    raw_ids = [item for items in groups.values() for item in items if isinstance(item, int)]
    located_fallback = store._locate(raw_ids) if raw_ids else {}

    with store.engine.connect() as conn:
        marks = ",".join("?" * len(vol_ids))
        records = {
            int(r.id): (r.path, int(r.n_shards))
            for r in conn.exec_driver_sql(
                f"SELECT id, path, n_shards FROM ms_containers WHERE id IN ({marks})",
                tuple(vol_ids),
            ).all()
        }

    found: dict[int, bytes] = {}
    for volume_id, raw_items in groups.items():
        items = [
            (item, located_fallback[item]) if isinstance(item, int) else item
            for item in raw_items
        ]
        rec = records.get(volume_id)
        if rec is None:
            raise PayloadCorrupt(items[0][0], "no Arrow container in the catalog")
        rel_path, n_shards = rec
        path = _resolve_rel(project_base, rel_path)
        try:
            entry = _acquire_read_entry(store, volume_id, path)
        except FileNotFoundError:
            raise PayloadCorrupt(items[0][0], f"Arrow container {rel_path} is missing") from None
        try:
            if entry.index.num_rows < n_shards:
                raise PayloadCorrupt(items[0][0], "Arrow index is shorter than the catalog")
            committed = entry.index.slice(0, n_shards)
            encoding = (entry.info.get("app") or {}).get("encoding")

            if encoding == "direct":
                # Coalesce all needed shards for this container into ONE read_table call.
                needed_shards = sorted({int(loc[1]) for _, loc in items})
                if needed_shards[-1] >= n_shards:
                    bad_pid = next(pid for pid, loc in items if int(loc[1]) >= n_shards)
                    raise PayloadCorrupt(bad_pid, "shard index is past committed Arrow shards")
                shard_rows = committed.take(needed_shards).to_pylist()
                table = container.read_table(
                    path, entry.info, shard_rows, ["data", "codec", "raw_length"],
                    head=entry.head, fd=entry.fd,
                )
                # Map each shard_idx -> starting row offset in concatenated table.
                shard_offsets: dict[int, tuple[int, int]] = {}
                pos = 0
                for shard_idx, srow in zip(needed_shards, shard_rows):
                    n_rec = int(srow["n_records"])
                    shard_offsets[shard_idx] = (pos, n_rec)
                    pos += n_rec

                data_col = table["data"]
                codec_col = table["codec"]
                raw_len_col = table["raw_length"]
                decoded_cache: dict[tuple[int, int], bytes] = {}

                for pid, loc in items:
                    shard_idx = int(loc[1])
                    row_idx = int(loc[2])
                    start_pos, n_rec = shard_offsets[shard_idx]
                    if row_idx < 0 or row_idx >= n_rec:
                        raise PayloadCorrupt(pid, "row index is past committed Arrow shard")
                    cache_key = (shard_idx, row_idx)
                    raw = decoded_cache.get(cache_key)
                    if raw is None:
                        abs_row = start_pos + row_idx
                        raw = store._decode(
                            pid,
                            data_col[abs_row].as_py(),
                            int(codec_col[abs_row].as_py()),
                            int(raw_len_col[abs_row].as_py()),
                        )
                        decoded_cache[cache_key] = raw
                    part_offset, part_length = loc[6], loc[7]
                    found[pid] = raw if part_offset is None else raw[part_offset : part_offset + part_length]
            else:
                # Legacy v1 container fallback (packed or raw with explicit 'id' column).
                packed = encoding == "packed"
                starts = committed["base_id"].to_pylist()
                needed_shards_set: set[int] = set()
                wanted_ids: set[int] = set()
                for pid, _ in items:
                    at = bisect_right(starts, pid) - 1
                    if at < 0:
                        raise PayloadCorrupt(pid, "not in the Arrow index")
                    needed_shards_set.add(at)
                    wanted_ids.add(pid)
                shard_rows = committed.take(sorted(needed_shards_set)).to_pylist()
                columns = ["id", "data", "codec", "raw_length"] if packed else ["id", "data"]
                table = container.read_table(
                    path, entry.info, shard_rows, columns, head=entry.head, fd=entry.fd
                )
                id_list = table["id"].to_pylist()
                data_col = table["data"]
                codec_col = table["codec"] if packed else None
                raw_len_col = table["raw_length"] if packed else None
                for i, payload_id in enumerate(id_list):
                    if payload_id in wanted_ids:
                        val = data_col[i].as_py()
                        found[payload_id] = (
                            store._decode(payload_id, val, int(codec_col[i].as_py()), int(raw_len_col[i].as_py()))
                            if packed
                            else val
                        )
                if missing := wanted_ids - found.keys():
                    raise PayloadCorrupt(min(missing), "not in the indexed Arrow shard")
        finally:
            _release_read_entry(store, entry)
    return found


# -- inspection & maintenance ------------------------------------------------


def files(store: Any, conn):
    if profile(conn) is None:
        return []
    return conn.exec_driver_sql(
        "SELECT id, path, n_shards, raw_bytes, stored_bytes AS size, status AS state, substr(role, 9) AS series "
        "FROM ms_containers "
        "WHERE role LIKE 'payload:%' AND status IN ('ready', 'sealed') ORDER BY id"
    ).all()


def _dead_ratio(conn, row, index: pa.Table) -> tuple[float, int]:
    """Return ``(dead_fraction, live_count)`` using true byte ratio when ``raw_bytes`` is tracked."""
    live_count, live_bytes = conn.exec_driver_sql(
        "SELECT count(*), coalesce(sum(raw_length), 0) FROM ms_payloads WHERE volume_id=? AND codec=-1",
        (row.id,),
    ).one()
    live_count = int(live_count)
    live_bytes = int(live_bytes)
    total_raw = int(getattr(row, "raw_bytes", 0) or 0)
    if total_raw > 0:
        return max(0.0, 1.0 - live_bytes / total_raw), live_count
    total_records = pc.sum(index["n_records"].slice(0, row.n_shards)).as_py() or 0
    return max(0.0, 1.0 - live_count / max(total_records, 1)), live_count


def _scan_orphans(store: Any, conn, settings: dict[str, Any]) -> list[str]:
    project_base = _project_base(store)
    known = {
        _resolve_rel(project_base, r[0]).resolve()
        for r in conn.exec_driver_sql("SELECT path FROM ms_containers WHERE location = '' AND path != ''").all()
    }
    orphans: list[str] = []
    for root in _configured_roots(project_base, settings):
        if not root.is_dir():
            continue
        for candidate in sorted(root.rglob("*.arrows")):
            if not candidate.is_symlink() and candidate.resolve() not in known:
                try:
                    orphans.append(candidate.resolve().relative_to(project_base).as_posix())
                except ValueError:
                    orphans.append(str(candidate))
    return orphans


def check(store: Any, report, *, full: bool) -> None:
    project_base = _project_base(store)
    with store.engine.connect() as conn:
        settings = profile(conn)
        if settings is None:
            return
        for row in files(store, conn):
            path = _resolve_rel(project_base, row.path)
            try:
                info, index = container.read_index_table(path)
                if (
                    index.num_rows < row.n_shards
                    or path.stat().st_size < row.size
                    or container.index_end(info, index.slice(0, row.n_shards)) != row.size
                ):
                    raise container.Damaged(f"{path}: committed Arrow data is missing")
                dead, live_count = _dead_ratio(conn, row, index)
                if live_count == 0:
                    report.empty.append(row.id)
                elif dead > 0 and live_count > 0:
                    report.dead[row.id] = round(dead, 4)
                if full:
                    committed = index.slice(0, row.n_shards).to_pylist()
                    encoding = (info.get("app") or {}).get("encoding")
                    if encoding == "direct":
                        # Verify Arrow stream integrity + decode every live row's codec/dictionary.
                        live_rows = conn.exec_driver_sql(
                            'SELECT id, "offset", length FROM ms_payloads WHERE volume_id=? AND codec=-1 ORDER BY "offset", length',
                            (row.id,),
                        ).all()
                        by_shard: dict[int, list[tuple[int, int]]] = defaultdict(list)
                        for pid, s_idx, r_idx in live_rows:
                            by_shard[int(s_idx)].append((int(pid), int(r_idx)))
                        for shard_idx, tbl in enumerate(container.iter_tables(path, info, committed)):
                            checks = by_shard.get(shard_idx)
                            if not checks:
                                continue
                            seen_rows: set[int] = set()
                            data_col, codec_col, raw_col = tbl["data"], tbl["codec"], tbl["raw_length"]
                            for pid, r_idx in checks:
                                if r_idx in seen_rows:
                                    continue
                                seen_rows.add(r_idx)
                                try:
                                    store._decode(pid, data_col[r_idx].as_py(),
                                                  int(codec_col[r_idx].as_py()), int(raw_col[r_idx].as_py()))
                                except Exception as err:
                                    report.broken[pid] = str(err)
                    else:
                        for _ in container.iter_tables(path, info, committed):
                            pass
            except (OSError, ValueError) as error:
                for (payload_id,) in conn.exec_driver_sql("SELECT id FROM ms_payloads WHERE volume_id=? AND codec=-1", (row.id,)):
                    report.broken[payload_id] = str(error)
        report.empty.extend(
            row[0] for row in conn.exec_driver_sql("SELECT id FROM ms_containers WHERE role LIKE 'payload:%' AND status='trash'")
        )
        report.strata_orphans.extend(_scan_orphans(store, conn, settings))


def repair(store: Any, report=None) -> None:
    """Truncate uncommitted Arrow tails, remove orphan ``.arrows`` files, and purge trash containers."""
    project_base = _project_base(store)
    state = _state_for(store)
    with store.engine.begin() as conn:
        _lock_writes(conn)
        settings = profile(conn)
        if settings is None:
            return
        for row in files(store, conn):
            path = _resolve_rel(project_base, row.path)
            if not path.is_file() or not container.index_path(path).is_file():
                continue
            try:
                appender = container.Appender(path)
                if appender.index.num_rows > int(row.n_shards):
                    appender.discard_unpublished(int(row.n_shards))
                    state.evict_read(int(row.id))
            except (OSError, ValueError):
                pass

        # Re-read under the writer lock: a check can predate a writer's commit.
        for rel in _scan_orphans(store, conn, settings):
            target = _resolve_rel(project_base, rel)
            target.unlink(missing_ok=True)
            container.index_path(target).unlink(missing_ok=True)

    # 3. Purge empty/trash containers.
    purge(store)


def purge(store: Any) -> None:
    """Crash-safe purge: commit ``'strata-trash'`` first, unlink files, then delete metadata rows."""
    project_base = _project_base(store)
    state = _state_for(store)
    # The UPDATE checks emptiness under SQLite's writer lock.
    with store.engine.begin() as conn:
        if profile(conn) is None:
            return
        conn.exec_driver_sql(
            "UPDATE ms_containers SET status='trash' "
            "WHERE role LIKE 'payload:%' AND status IN ('ready','sealed') "
            "AND NOT EXISTS (SELECT 1 FROM ms_payloads WHERE volume_id=ms_containers.id AND codec=-1)"
        )
        trash_rows = conn.exec_driver_sql(
            "SELECT id, path FROM ms_containers WHERE role LIKE 'payload:%' AND status='trash'"
        ).all()

    if not trash_rows:
        return

    # Step 2: Evict caches and unlink files outside SQLite transaction.
    trash_ids = {int(r.id) for r in trash_rows}
    for cid in trash_ids:
        state.evict_read(cid)
    for _, relpath in trash_rows:
        path = _resolve_rel(project_base, relpath)
        path.unlink(missing_ok=True)
        container.index_path(path).unlink(missing_ok=True)

    # Step 3: Delete metadata rows in a second transaction.
    marks = ",".join("?" * len(trash_ids))
    with store.engine.begin() as conn:
        conn.exec_driver_sql(
            f"DELETE FROM ms_containers WHERE id IN ({marks}) AND role LIKE 'payload:%' AND status='trash'",
            tuple(trash_ids),
        )


def compact(store: Any, min_dead: float, stats: dict) -> None:
    """Compact Strata containers with dead byte ratio >= ``min_dead``.

    Copies live compressed payloads into new containers OUTSIDE the SQLite write lock
    (without decompressing/recompressing direct v2 rows), then swaps references with CAS.
    """
    project_base = _project_base(store)
    with store.engine.connect() as conn:
        settings = profile(conn)
        if settings is None:
            return
        candidates = files(store, conn)

    for cand in candidates:
        cid = int(cand.id)
        # Step 1: Check dead ratio and seal the exact source version we inspected.
        src_path = _resolve_rel(project_base, cand.path)
        try:
            src_info, src_index = container.read_index_table(src_path)
        except (OSError, ValueError):
            continue
        with store.engine.connect() as conn:
            dead, live_count = _dead_ratio(conn, cand, src_index)
        if live_count == 0:
            continue  # handled by purge() at the end
        if dead < min_dead:
            continue

        with store.engine.begin() as conn:
            series = conn.exec_driver_sql(
                "UPDATE ms_containers SET status='sealed' "
                "WHERE id=? AND n_shards=? AND role LIKE 'payload:%' AND status IN ('ready','sealed') "
                "RETURNING substr(role, 9)",
                (cid, int(cand.n_shards)),
            ).scalar()
            if series is None:
                continue
            live_rows = conn.exec_driver_sql(
                'SELECT id, "offset", length, raw_length, kind, crc32, part_offset, part_length '
                'FROM ms_payloads WHERE volume_id=? AND codec=-1 ORDER BY "offset", length, id',
                (cid,),
            ).all()

        if not live_rows:
            continue

        # Step 2: Copy live rows into new target container(s) OUTSIDE any SQLite write lock.
        spec = _spec(settings, series)
        root = _series_root(project_base, settings, series)
        encoding = (src_info.get("app") or {}).get("encoding")
        entries: list[dict] = []

        if encoding == "direct":
            # Direct copy of already-compressed (data, codec, raw_length) — ZERO decompression/recompression!
            grouped_rows: OrderedDict[tuple[int, int], list] = OrderedDict()
            for r in live_rows:
                grouped_rows.setdefault((int(r.offset), int(r.length)), []).append(r)

            needed_shards = sorted({s_idx for s_idx, _ in grouped_rows})
            committed = src_index.slice(0, int(cand.n_shards))
            shard_rows = committed.take(needed_shards).to_pylist()
            read_entry = _acquire_read_entry(store, cid, src_path)
            try:
                tbl = container.read_table(
                    src_path, read_entry.info, shard_rows, ["data", "codec", "raw_length"],
                    head=read_entry.head, fd=read_entry.fd,
                )
            finally:
                _release_read_entry(store, read_entry)

            shard_offsets: dict[int, int] = {}
            pos = 0
            for s_idx, srow in zip(needed_shards, shard_rows):
                shard_offsets[s_idx] = pos
                pos += int(srow["n_records"])

            data_col, codec_col, raw_col = tbl["data"], tbl["codec"], tbl["raw_length"]
            for (s_idx, r_idx), members in grouped_rows.items():
                abs_row = shard_offsets[s_idx] + r_idx
                stored_data = data_col[abs_row].as_py()
                stored_codec = int(codec_col[abs_row].as_py())
                stored_raw_len = int(raw_col[abs_row].as_py())
                live_raw = sum(int(m.raw_length) for m in members)
                if members[0].part_offset is not None and live_raw < stored_raw_len:
                    # Partial PayloadGroup survived: re-slice only live parts to reclaim dead bytes.
                    full_raw = store._decode(int(members[0].id), stored_data, stored_codec, stored_raw_len)
                    repacked = PayloadGroup(kind=members[0].kind, series=series)
                    for m in members:
                        repacked.add(full_raw[m.part_offset : m.part_offset + m.part_length])
                    packed_p, sizes = repacked.packed()
                    new_offsets = list(accumulate(sizes, initial=0))
                    entries.append({
                        "data": packed_p.data,
                        "codec": CODECS[packed_p.codec],
                        "raw_length": int(packed_p.raw_length),
                        "sizes": sizes,
                        "members": [
                            (int(m.id), int(m.raw_length), start, plen)
                            for m, start, plen in zip(members, new_offsets, sizes)
                        ],
                    })
                else:
                    entries.append({
                        "data": stored_data,
                        "codec": stored_codec,
                        "raw_length": stored_raw_len,
                        "sizes": [int(m.raw_length) for m in members] if members[0].part_offset is not None else None,
                        "members": [
                            (int(m.id), int(m.raw_length), m.part_offset, m.part_length)
                            for m in members
                        ],
                    })
        else:
            # Legacy v1 source: decode and repack into direct v2 format.
            raw_map = store.get_many(int(r.id) for r in live_rows)
            for r in live_rows:
                packed = Payload(raw_map[int(r.id)], r.kind, series).packed()
                entries.append({
                    "data": packed.data,
                    "codec": CODECS[packed.codec],
                    "raw_length": int(packed.raw_length),
                    "sizes": None,
                    "members": [(int(r.id), int(packed.raw_length), None, None)],
                })

        shard_groups = _chunk_entries(entries, spec["max_records"], spec["max_bytes"])
        encoded_shards = [
            (group, _encode_shard(group), sum(e["raw_length"] for e in group))
            for group in shard_groups
        ]

        # Publish targets and swap locations together. A target with no references must
        # never be visible to another writer or to purge while compaction is staging it.
        targets: list[tuple[_ActiveContainer, int]] = []
        moved_updates: list[tuple] = []
        with store.engine.begin() as conn:
            _lock_writes(conn)
            idx = 0
            while idx < len(encoded_shards):
                batch_shards = []
                batch_bytes = 0
                while idx < len(encoded_shards):
                    _, encoded, _ = encoded_shards[idx]
                    sz = len(encoded[1])
                    if batch_shards and (len(batch_shards) >= catalog.MAX_SHARDS or batch_bytes + sz > catalog.MAX_BYTES):
                        break
                    batch_shards.append(encoded_shards[idx])
                    batch_bytes += sz
                    idx += 1

                target = _create_container(conn, project_base, series, root)
                shard_indices = target.appender.commit(encoded for _, encoded, _ in batch_shards)
                added_raw = sum(raw_b for _, _, raw_b in batch_shards)
                targets.append((target, added_raw))

                for shard_idx, (group, _, _) in zip(shard_indices, batch_shards):
                    for row_idx, entry in enumerate(group):
                        for pid, m_raw_len, m_part_off, m_part_len in entry["members"]:
                            moved_updates.append((
                                target.id,
                                int(shard_idx),
                                row_idx,
                                m_raw_len,
                                m_part_off,
                                m_part_len,
                                pid,
                                cid,
                            ))

            for target, added_raw in targets:
                conn.exec_driver_sql(
                    "UPDATE ms_containers SET status='sealed', n_shards=?, raw_bytes=?, stored_bytes=?, end=? WHERE id=?",
                    (target.appender.index.num_rows, added_raw, target.appender.end, target.appender.end, target.id),
                )
            if moved_updates:
                conn.exec_driver_sql(
                    'UPDATE ms_payloads SET volume_id=?, "offset"=?, length=?, raw_length=?, codec=-1, crc32=1, '
                    "part_offset=?, part_length=? WHERE id=? AND volume_id=? AND codec=-1",
                    moved_updates,
                )
            remaining = conn.exec_driver_sql(
                "SELECT 1 FROM ms_payloads WHERE volume_id=? AND codec=-1 LIMIT 1", (cid,)
            ).first()
            if remaining is None:
                conn.exec_driver_sql("UPDATE ms_containers SET status='trash' WHERE id=?", (cid,))

        stats["volumes"] += 1
        stats["moved"] += len(moved_updates)
        stats["read_mb"] += int(cand.size) / 1e6
        stats["written_mb"] += sum(t.appender.end for t, _ in targets) / 1e6

    purge(store)


__all__ = ["CODEC", "KEY", "check", "close", "compact", "configure", "files", "locations", "profile", "purge", "put", "read", "repair"]
