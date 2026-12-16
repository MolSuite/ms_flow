"""Isolated append-only segments for jobs that publish small writes as they finish."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import numpy as np

from ms_flow.core.data import catalog, container

SEGMENT_BYTES = 8 << 20
MAX_REPACK_BYTES = 64 << 20
CHECKED = '{"segment_checked":true}'


def segment_folder(folder: Path, segment: str) -> Path:
    return folder / catalog.SEGMENT_DIRECTORY / hashlib.sha256(segment.encode()).hexdigest()


def is_segment(folder: Path, path: Path) -> bool:
    return path.parent.parent == folder / catalog.SEGMENT_DIRECTORY


def _overlaps_newer(keys: np.ndarray, files) -> bool:
    """Conservatively keep a segment's position if a later file can update any of its IDs."""
    for row in files:
        _head, entries = container.read_index(row["path"])
        for entry in entries[:row["n_rows"]]:
            if entry["retired"]:
                continue
            lo, hi = entry["stat_min"], entry["stat_max"]
            if lo is None or hi is None:
                return True
            at = np.searchsorted(keys, np.nextafter(lo, -np.inf))
            if at < len(keys) and keys[at] <= np.nextafter(hi, np.inf):
                return True
    return False


def _replacement(table, group: str, source: dict):
    if source["n_rows"] < 2:
        return []
    path = source["path"]
    info, rows = container.read_index(path)
    if len(rows) != source["n_rows"] or any(r["retired"] or r["n_dropped"] for r in rows):
        return []
    metas = [json.loads(row["meta"]) for row in rows]
    if (any(m["columns"] is not None or "raw_bytes" not in m for m in metas)
            or sum(m["raw_bytes"] for m in metas) > MAX_REPACK_BYTES):
        return []
    data = container.read_table(path, info, rows).sort_by("id")
    keys = data["id"].to_numpy()
    if len(keys) != source["n_records"] or np.any(keys[1:] == keys[:-1]):
        return []
    newer = catalog.files(table.db, catalog.shard_spec(role=source["role"], generation_id=source["generation_id"],
                                                     id__gt=source["id"]))
    if _overlaps_newer(keys, newer):
        return []
    entries = table._encode(group, data, None)
    return entries if len(entries) < len(rows) else []


def compact(table, group: str) -> int:
    """Replace sealed segments of one group in place in its active generation."""
    db = table.db
    if db.publication is not None:
        raise ValueError("stage segment compaction outside a publication")
    version = table._version(group)
    if version is None:
        return 0
    folder = table._version_folder(group, version)
    role = table._collection(group)
    compacted = 0
    for source in table._segment_files(group):
        if source["status"] != catalog.SEALED or source["summary_json"] == CHECKED:
            continue
        snapshot = table._containers(group)
        if snapshot[0] != version or source["id"] not in {row[0] for row in snapshot[1]}:
            continue
        entries = _replacement(table, group, source)
        if not entries:
            with db.publish():
                if table._containers(group) == snapshot:
                    catalog.update_file(db, source["id"], summary_json=CHECKED)
            continue
        with TemporaryDirectory(prefix=".compact-", dir=folder) as staging:
            temporary = Path(staging) / "segment.arrows"
            container.Appender.create(temporary, table.schema_of(group)).commit(entries)
            counts = catalog.file_row(temporary, role=role, generation_id=version)
            dest = folder / f"packed-{uuid4().hex}.arrows"
            with db.publish():
                if table._containers(group) != snapshot:
                    continue
                db.publication.created.extend((dest, container.index_path(dest)))
                container.move(temporary, dest)
                catalog.add_file(db, dest, generation_id=version, role=role, status=catalog.SEALED, counts=counts)
                # Keep old paths for existing read plans and external row locations. A retired
                # segment is independent of the active generation and its normal pruning.
                catalog.update_file(db, source["id"], status=catalog.RETAINED, generation_id=None)
            compacted += 1
    return compacted


def seal_open_segments(project_db) -> int:
    """Seal the isolated files a job left open, so compaction can take them. Call it while no job
    writes, e.g. when the project is opened: a job interrupted before its own seal leaves them READY."""
    from sqlmodel import select

    from ms_flow.core.database import resolve_project_store
    from ms_flow.core.database.project_models import CatalogFile

    db = resolve_project_store(project_db)
    with db.publish():
        with db.get_session() as session:
            rows = list(session.exec(select(CatalogFile).where(
                CatalogFile.status == catalog.READY, CatalogFile.location == "",
                CatalogFile.path.contains(f"/{catalog.SEGMENT_DIRECTORY}/"))).all())
            for row in rows:
                row.status = catalog.SEALED
                session.add(row)
            session.commit()
    return len(rows)


def release_retained_segments(project_db) -> int:
    """Reclaim superseded files during exclusive project maintenance.

    The caller must quiesce readers and finish using previously returned physical
    locations, including on other hosts. Published data and catalog shard references
    are kept. Ordinary idle maintenance leaves these files available.
    """
    from sqlmodel import select

    from ms_flow.core.data.companions import whole
    from ms_flow.core.database import resolve_project_store
    from ms_flow.core.database.project_models import CatalogFile
    from ms_flow.strata_layout import resolve_path

    db = resolve_project_store(project_db)
    with db.publish():
        with db.get_session() as session:
            retired = list(session.exec(select(CatalogFile).where(CatalogFile.status == catalog.RETAINED)).all())
            if not retired:
                return 0
            referenced = {catalog.split_shard_id(value)[0] for value in catalog.referenced_shards(db)}
            live_paths = {resolve_path(db, path) for path in session.exec(
                select(CatalogFile.path).where(CatalogFile.status != catalog.RETAINED,
                                              CatalogFile.location == "")) if path}
            gone = 0
            for row in retired:
                if row.location or row.id in referenced:
                    continue
                path = resolve_path(db, row.path)
                if path in live_paths:
                    continue
                session.delete(row)
                db.publication.retired.extend(Path(part) for part in whole(path))
                gone += 1
            session.commit()
    return gone
