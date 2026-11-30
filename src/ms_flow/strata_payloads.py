"""Arrow storage for project assets referenced by a catalog payload ID."""
from __future__ import annotations

from bisect import bisect_right
from collections import defaultdict
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc

from ms_flow.core.data import catalog, container
from ms_flow.payloads import CODECS, CODEC_NONE, Payload, PayloadCorrupt, PayloadGroup, _zstd
from ms_flow.payloads import _STRATA_CODEC as CODEC, _STRATA_KEY as KEY
from ms_flow.strata_layout import _allocate_path, _validate_paths

SCHEMA = pa.schema([("id", pa.int64()), ("kind", pa.string()), ("data", pa.large_binary()),
                    ("codec", pa.uint8()), ("raw_length", pa.uint64())])
_ENCODING = {"kind": "project_payloads", "encoding": "packed"}


def configure(project, series: dict[str, tuple[str, int, int] | tuple[str, int, int, str]],
              *, directory: str = "data") -> None:
    """Declare path and shard limits. A fourth value sets a series root for future containers."""
    if "default" not in series or any(spec[1] < 1 or spec[2] < 1 for spec in series.values()):
        raise ValueError("Strata payloads need positive limits and a default profile")
    requested = {name: list(spec) for name, spec in series.items()}
    value = json.dumps([directory, requested], sort_keys=True)
    with project.engine.begin() as conn:
        conn.exec_driver_sql("INSERT INTO ms_project_meta VALUES (?, ?) ON CONFLICT(key) DO NOTHING", (KEY, value))
        stored_dir, stored_profiles = profile(conn)
        if stored_dir != directory or any(
            name in stored_profiles and stored_profiles[name] != spec
            and (len(spec) != 4 or stored_profiles[name][1:3] != spec[1:3])
            for name, spec in requested.items()
        ):
            raise ValueError("the project already has another Strata payload layout")
        merged = stored_profiles | requested
        roots = defaultdict(list)
        for spec in merged.values():
            roots[spec[3] if len(spec) == 4 else directory].append(spec[0])
        for base, paths in roots.items():
            _validate_paths(base, paths)
        if merged != stored_profiles:
            value = json.dumps([directory, merged], sort_keys=True)
            conn.exec_driver_sql("UPDATE ms_project_meta SET value=? WHERE key=?", (value, KEY))
        conn.exec_driver_sql("""CREATE TABLE IF NOT EXISTS ms_strata_payload_containers (
            id INTEGER PRIMARY KEY REFERENCES ms_volumes(id) ON DELETE CASCADE,
            path TEXT NOT NULL UNIQUE, n_shards INTEGER NOT NULL, last_id INTEGER NOT NULL
        )""")


def profile(conn):
    value = conn.exec_driver_sql("SELECT value FROM ms_project_meta WHERE key=?", (KEY,)).scalar()
    return json.loads(value) if value is not None else None


def _blocks(rows, max_rows, max_bytes):
    block, used = [], 0
    for row in rows:
        length = row[4]
        if block and (len(block) == max_rows or used + length > max_bytes):
            yield block
            block, used = [], 0
        block.append(row)
        used += length
    if block:
        yield block


def _open(conn, root, directory, folder, series, first_id):
    previous = conn.exec_driver_sql("""SELECT v.id, c.path, c.n_shards, c.last_id, v.size
        FROM ms_volumes v JOIN ms_strata_payload_containers c USING (id)
        WHERE v.series=? AND v.state='strata' ORDER BY v.id DESC LIMIT 1""", (series,)).first()
    if previous is not None:
        volume_id, relpath, n_shards, last_id, size = previous
        if (Path(relpath).parent.parent == folder and first_id > last_id
                and n_shards < catalog.MAX_SHARDS and size < catalog.MAX_BYTES):
            writer = container.Appender(root / relpath)
            if writer.info.get("app") == _ENCODING:
                writer.discard_unpublished(n_shards)
                if writer.end != size:
                    raise container.Damaged(f"{writer.path}: index end differs from the catalog")
                return volume_id, writer

    volume_id = conn.exec_driver_sql("INSERT INTO ms_volumes(series,state,size) VALUES (?, 'strata', 0)",
                                    (series,)).lastrowid
    relpath = _allocate_path(conn, Path(directory), folder)
    path = root / relpath
    # SQLite can reuse a sequence value from a rolled-back transaction. Only that orphan can be here.
    path.unlink(missing_ok=True)
    container.index_path(path).unlink(missing_ok=True)
    writer = container.Appender.create(path, SCHEMA, _ENCODING)
    conn.exec_driver_sql("INSERT INTO ms_strata_payload_containers VALUES (?, ?, 0, 0)",
                         (volume_id, relpath.as_posix()))
    return volume_id, writer


def _write(conn, root, settings, rows, reserve_id):
    directory, profiles = settings
    # Serialize container appends with the same SQLite writer transaction that publishes the references.
    conn.exec_driver_sql("UPDATE ms_project_meta SET value=value WHERE key=?", (KEY,))
    by_series = defaultdict(list)
    ids = []
    for payload_id, item in rows:
        if payload_id is None:
            payload_id = reserve_id(item.kind)
        ids.append(payload_id)
        by_series[item.series].append((payload_id, item.kind, item.data, CODECS[item.codec], item.raw_length))
    for series, values in by_series.items():
        name, max_rows, max_bytes, *base = profiles.get(series, profiles["default"])
        series_root = base[0] if base else directory
        folder = Path(series_root) / name / "v1"
        if series not in profiles:
            from hashlib import sha256

            folder = folder.parent / sha256(series.encode()).hexdigest() / folder.name
        pending = list(_blocks(values, max_rows, max_bytes))
        at = 0
        while at < len(pending):
            volume_id, writer = _open(conn, root, series_root, folder, series, pending[at][0][0])
            batch, mappings = [], []
            size = writer.end
            while at < len(pending) and writer.index.num_rows + len(batch) < catalog.MAX_SHARDS:
                block = pending[at]
                first_id, last_id = block[0][0], block[-1][0]
                table = pa.Table.from_arrays(list(zip(*block)), schema=SCHEMA)
                # Split groups contain raw parts. IPC can compress those together again.
                compress = any(record[3] == CODEC_NONE for record in block)
                entry = container.encode(SCHEMA, table.to_batches(), dict(
                    base_id=first_id, slot_count=last_id - first_id + 1, n_records=len(block)), compress=compress)
                if (writer.index.num_rows or batch) and size + len(entry[1]) > catalog.MAX_BYTES:
                    # Mark this file as closed for the next allocation, including after a retry.
                    conn.exec_driver_sql("UPDATE ms_volumes SET state='strata-sealed' WHERE id=?", (volume_id,))
                    break
                batch.append(entry)
                mappings.extend((volume_id, CODEC, record[0]) for record in block)
                size += len(entry[1])
                at += 1
            if batch:
                writer.commit(batch)
                conn.exec_driver_sql("UPDATE ms_volumes SET size=? WHERE id=?", (writer.end, volume_id))
                conn.exec_driver_sql("UPDATE ms_strata_payload_containers SET n_shards=?, last_id=? WHERE id=?",
                                     (writer.index.num_rows, batch[-1][0]["base_id"] + batch[-1][0]["slot_count"] - 1,
                                      volume_id))
                conn.exec_driver_sql('UPDATE ms_payloads SET volume_id=?, codec=?, "offset"=0, length=0, '
                                     'raw_length=0, crc32=0, part_offset=NULL, part_length=NULL WHERE id=?', mappings)
    return ids


def put(store, conn, settings, payloads):
    def unpack():
        for item in payloads:
            if isinstance(item, PayloadGroup):
                item, sizes = item.packed()
                raw = store._decode(0, item.data, CODECS[item.codec], item.raw_length) if sizes else b""
                at = 0
                for size in sizes:
                    yield None, Payload(raw[at:at + size], item.kind, item.series, codec="none", raw_length=size)
                    at += size
            else:
                item = item.packed()
                if item.codec == "zstd" and _zstd().get_frame_parameters(item.data).dict_id:
                    raw = store._decode(0, item.data, CODECS[item.codec], item.raw_length)
                    item = Payload(raw, item.kind, item.series, item.codec).packed()
                yield None, item

    def reserve(kind):
        nonlocal anchor
        if anchor is None:
            conn.exec_driver_sql("INSERT INTO ms_volumes(series,state,size) SELECT '', 'strata-ids', 0 "
                                 "WHERE NOT EXISTS (SELECT 1 FROM ms_volumes WHERE state='strata-ids')")
            anchor = conn.exec_driver_sql("SELECT id FROM ms_volumes WHERE state='strata-ids'").scalar_one()
        return conn.exec_driver_sql("INSERT INTO ms_payloads(volume_id,kind,codec,offset,length,raw_length,crc32) "
                                    "VALUES (?,?,?,0,0,0,0)", (anchor, kind, CODEC)).lastrowid

    anchor = None
    return _write(conn, store.directory.parent, settings, unpack(), reserve)


def read(store, groups):
    found = {}
    with store.engine.connect() as conn:
        for volume_id, ids in groups.items():
            record = conn.exec_driver_sql("SELECT path,n_shards FROM ms_strata_payload_containers WHERE id=?",
                                          (volume_id,)).first()
            if record is None:
                raise PayloadCorrupt(ids[0], "no Arrow container in the catalog")
            path = store.directory.parent / record.path
            info, index = container.read_index_table(path)
            packed = (info.get("app") or {}).get("encoding") == "packed"
            if index.num_rows < record.n_shards:
                raise PayloadCorrupt(ids[0], "Arrow index is shorter than the catalog")
            index = index.slice(0, record.n_shards)
            starts = index["base_id"].to_pylist()
            rows = defaultdict(set)
            for payload_id in ids:
                at = bisect_right(starts, payload_id) - 1
                if at < 0:
                    raise PayloadCorrupt(payload_id, "not in the Arrow index")
                rows[at].add(payload_id)
            for at, wanted in rows.items():
                columns = ["id", "data", "codec", "raw_length"] if packed else ["id", "data"]
                data = container.read_table(path, info, index.slice(at, 1).to_pylist(), columns)
                for i, payload_id in enumerate(data["id"].to_pylist()):
                    if payload_id in wanted:
                        value = data["data"][i].as_py()
                        found[payload_id] = store._decode(payload_id, value, data["codec"][i].as_py(),
                                                         data["raw_length"][i].as_py()) if packed else value
                if missing := wanted - found.keys():
                    raise PayloadCorrupt(min(missing), "not in the indexed Arrow shard")
    return found


def files(store, conn):
    if profile(conn) is None:
        return []
    return conn.exec_driver_sql("SELECT c.id,c.path,c.n_shards,v.size FROM ms_strata_payload_containers c "
                                "JOIN ms_volumes v USING (id) WHERE v.state!='strata-trash' ORDER BY c.id").all()


def _dead(conn, row, index):
    count = conn.exec_driver_sql("SELECT count(*) FROM ms_payloads WHERE volume_id=?", (row.id,)).scalar_one()
    total = pc.sum(index["n_records"].slice(0, row.n_shards)).as_py() or 0
    return 1 - count / max(total, 1)


def check(store, report, *, full):
    with store.engine.connect() as conn:
        for row in files(store, conn):
            path = store.directory.parent / row.path
            try:
                info, index = container.read_index_table(path)
                if (index.num_rows < row.n_shards or path.stat().st_size < row.size
                        or container.index_end(info, index.slice(0, row.n_shards)) != row.size):
                    raise container.Damaged(f"{path}: committed Arrow data is missing")
                dead = _dead(conn, row, index)
                if dead > 0:
                    report.dead[row.id] = dead
                if full:
                    for _ in container.iter_tables(path, info, index.slice(0, row.n_shards).to_pylist()):
                        pass
            except (OSError, ValueError) as error:
                for (payload_id,) in conn.exec_driver_sql("SELECT id FROM ms_payloads WHERE volume_id=?", (row.id,)):
                    report.broken[payload_id] = str(error)
        report.empty.extend(row[0] for row in conn.exec_driver_sql(
            "SELECT id FROM ms_volumes WHERE state='strata-trash'"))


def purge(store) -> None:
    with store.engine.begin() as conn:
        if profile(conn) is None:
            return
        conn.exec_driver_sql("UPDATE ms_volumes SET state='strata-trash' WHERE state IN ('strata','strata-sealed') "
                             "AND NOT EXISTS (SELECT 1 FROM ms_payloads WHERE volume_id=ms_volumes.id)")
        for volume_id, relpath in conn.exec_driver_sql("SELECT v.id,c.path FROM ms_volumes v "
            "JOIN ms_strata_payload_containers c USING (id) WHERE v.state='strata-trash'").all():
            path = store.directory.parent / relpath
            path.unlink(missing_ok=True)
            container.index_path(path).unlink(missing_ok=True)
            conn.exec_driver_sql("DELETE FROM ms_strata_payload_containers WHERE id=?", (volume_id,))
            conn.exec_driver_sql("DELETE FROM ms_volumes WHERE id=?", (volume_id,))


def compact(store, min_dead, stats) -> None:
    with store.engine.connect() as conn:
        candidates = files(store, conn)
    for row in candidates:
        with store.engine.begin() as conn:
            settings = profile(conn)
            # Pin the source until the new files and reference changes both commit.
            series = conn.exec_driver_sql("UPDATE ms_volumes SET state=state WHERE id=? "
                "AND state IN ('strata','strata-sealed') RETURNING series", (row.id,)).scalar()
            if series is None:
                continue
            current = conn.exec_driver_sql("SELECT c.id,c.path,c.n_shards,v.size FROM ms_strata_payload_containers c "
                "JOIN ms_volumes v USING (id) WHERE c.id=?", (row.id,)).one()
            _, index = container.read_index_table(store.directory.parent / current.path)
            if _dead(conn, current, index) < min_dead:
                continue
            size_query = "SELECT coalesce(sum(size),0) FROM ms_volumes WHERE state IN ('strata','strata-sealed')"
            before = conn.exec_driver_sql(size_query).scalar_one()
            conn.exec_driver_sql("UPDATE ms_volumes SET state='strata-sealed' WHERE id=?", (row.id,))
            cursor, moved = 0, 0
            while batch := conn.exec_driver_sql("SELECT id,kind FROM ms_payloads WHERE volume_id=? AND id>? "
                                               "ORDER BY id LIMIT 64", (row.id, cursor)).all():
                raw = store.get_many(item.id for item in batch)
                _write(conn, store.directory.parent, settings,
                       ((item.id, Payload(raw[item.id], item.kind, series).packed()) for item in batch), None)
                moved += len(batch)
                cursor = batch[-1].id
            conn.exec_driver_sql("UPDATE ms_volumes SET state='strata-trash' WHERE id=?", (row.id,))
            written = conn.exec_driver_sql(size_query).scalar_one() + current.size - before
        stats["volumes"] += 1
        stats["moved"] += moved
        stats["read_mb"] += current.size / 1e6
        stats["written_mb"] += written / 1e6
    purge(store)


def migrate(project, *, batch_size: int = 64) -> int:
    """Move old payloads while keeping their catalog IDs. Safe to rerun after interruption."""
    store = project.payloads
    migrated = 0
    while True:
        with store.engine.begin() as conn:
            settings = profile(conn)
            if settings is None:
                raise ValueError("configure Strata payloads before migrating")
            conn.exec_driver_sql("UPDATE ms_project_meta SET value=value WHERE key=?", (KEY,))
            batch = conn.exec_driver_sql("SELECT p.id,v.series,p.kind FROM ms_payloads p "
                "JOIN ms_volumes v ON v.id=p.volume_id WHERE p.codec>=0 ORDER BY p.id LIMIT ?",
                (max(1, int(batch_size)),)).all()
            if not batch:
                return migrated
            raw = store.get_many(row.id for row in batch)
            _write(conn, store.directory.parent, settings,
                   ((row.id, Payload(raw[row.id], row.kind, row.series).packed()) for row in batch), None)
        migrated += len(batch)
