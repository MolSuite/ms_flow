"""Isolated append-only segments for jobs that publish small writes as they finish."""
from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import numpy as np
import pyarrow as pa

from ms_flow.core.data import catalog, container

SEGMENT_BYTES = 8 << 20
MAX_REPACK_BYTES = 64 << 20
# A job folds its open file after this many shards (`GroupedTable.fold_segment`), into a file
# of at most FOLD_BYTES of raw rows: what one fold rewrites at most.
FOLD_SHARDS, FOLD_BYTES = 64, 16 << 20
CHECKED = '{"segment_checked":true}'


def segment_folder(folder: Path, segment: str) -> Path:
    return folder / catalog.SEGMENT_DIRECTORY / hashlib.sha256(segment.encode()).hexdigest()


def is_segment(folder: Path, path: Path) -> bool:
    return path.parent.parent == folder / catalog.SEGMENT_DIRECTORY


def _overlaps_newer(keys: np.ndarray, files, skip=()) -> bool:
    """Whether a later file holds any of ``keys`` (sorted): it would lose to a file made now.
    A shard whose key range meets them is read (its ids only): a concurrent job's fresh ids
    interleave with these without being them."""
    for row in files:
        if row["id"] in skip:
            continue
        info, entries = container.read_index(row["path"])
        for entry in entries[:row["n_rows"]]:
            if entry["retired"]:
                continue
            lo, hi = entry["stat_min"], entry["stat_max"]
            if lo is None or hi is None:
                return True
            at = np.searchsorted(keys, np.nextafter(lo, -np.inf))
            if at < len(keys) and keys[at] <= np.nextafter(hi, np.inf):
                theirs = container.read_table(row["path"], info, [entry], ["id"])["id"].to_numpy()
                if np.isin(theirs, keys, assume_unique=True).any():
                    return True
    return False


def _rows(source: dict):
    """``(raw bytes, read)`` of a file of whole rows; None for one with partial or retired shards."""
    info, rows = container.read_index(source["path"])
    if len(rows) != source["n_rows"] or any(r["retired"] or r["n_dropped"] for r in rows):
        return None
    metas = [json.loads(row["meta"]) for row in rows]
    if any(m["columns"] is not None or "raw_bytes" not in m for m in metas):
        return None
    return sum(m["raw_bytes"] for m in metas), lambda: container.read_table(source["path"], info, rows)


def _replacement(table, group: str, sources: list[dict]) -> list:
    """The rows of ``sources`` as one id-sorted set of shards, when that is fewer shards and no
    file newer than the oldest of them can update one of their ids."""
    found = [_rows(source) for source in sources]
    if any(f is None for f in found) or sum(f[0] for f in found) > (FOLD_BYTES if len(sources) > 1 else MAX_REPACK_BYTES):
        return []
    data = pa.concat_tables([read() for _, read in found]).sort_by("id")
    keys = data["id"].to_numpy()
    if len(keys) != sum(s["n_records"] for s in sources) or np.any(keys[1:] == keys[:-1]):
        return []
    first = min(source["id"] for source in sources)
    newer = catalog.files(table.db, catalog.shard_spec(role=sources[0]["role"], generation_id=sources[0]["generation_id"],
                                                     id__gt=first))
    if _overlaps_newer(keys, newer, skip={source["id"] for source in sources}):
        return []
    entries = table._encode(data, None, sizes=True)
    return entries if len(entries) < sum(source["n_rows"] for source in sources) else []


def moved(summary: str | None) -> list[tuple[int, int]] | None:
    """``(file id, its rows)`` of the files a compaction replaced with this one: the same rows,
    moved (`GroupedTable.written_since` reads what was new from them). None: not a compaction's."""
    if not summary or '"moved"' not in summary:
        return None
    return [(int(cid), int(n)) for cid, n in json.loads(summary)["moved"]]


def _last_packed(table, group: str, version: int, source: dict) -> dict | None:
    """The newest compaction file of the group, other than ``source``: what it grows into."""
    spec = replace(catalog.shard_spec(role=table._collection(group), generation_id=version),
                   fields=(*catalog.FIELDS, "summary_json"))
    packed = [row for row in catalog.files(table.db, spec)
              if row["status"] == catalog.SEALED and row["id"] != source["id"] and moved(row["summary_json"])]
    return max(packed, key=lambda row: row["id"]) if packed else None


def compact(table, group: str) -> int:
    """Replace sealed segments of one group in place in its active generation, each joined to the
    last file a compaction made while that stays under FOLD_BYTES: a job's small writes become
    whole shards. The new file names the ones it replaced (`moved`), so the indexes patch."""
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
        last = _last_packed(table, group, version, source)
        sources = [last, source] if last is not None else [source]
        entries = _replacement(table, group, sources)
        if not entries and last is not None:
            sources, entries = [source], _replacement(table, group, [source])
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
                made = catalog.add_file(db, dest, generation_id=version, role=role, status=catalog.SEALED, counts=counts)
                catalog.update_file(db, made, summary_json=json.dumps(
                    {"moved": [[s["id"], s["n_rows"]] for s in sources]}))
                # Keep old paths for existing read plans and external row locations. A retired
                # segment is independent of the active generation and its normal pruning.
                for s in sources:
                    catalog.update_file(db, s["id"], status=catalog.RETAINED, generation_id=None)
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
