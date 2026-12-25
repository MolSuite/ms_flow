"""Holding files for jobs that publish small writes as they finish.

A small write goes to a segment, files of the job's own, and is read from there at once. Once the
segments hold enough of an id range, that range goes to the table's own container as one shard
(`GroupedTable.fold_segments`): each row is moved once, and the container only gets whole shards.
What never fills goes when the job ends, or when an interrupted one's project is opened."""
from __future__ import annotations

import hashlib
import os
from pathlib import Path

from ms_flow.core.data import catalog

SEGMENT_BYTES = 8 << 20
FOLD_SHARDS = 64  # nothing moves until this many small shards can go: a commit costs the same for one
WHOLE_BYTES = 4 << 20  # a shard this big is whole, however few its rows


def segment_folder(folder: Path, segment: str) -> Path:
    return folder / catalog.SEGMENT_DIRECTORY / hashlib.sha256(segment.encode()).hexdigest()


def is_segment(path: str | Path) -> bool:
    return f"/{catalog.SEGMENT_DIRECTORY}/" in str(path).replace(os.sep, "/")


def ripe(entries, whole: int) -> list[int]:
    """The id ranges worth moving out of ``entries`` (the segments' shards, oldest first), the
    fullest first: those with ``whole`` rows or WHOLE_BYTES, and those in pieces that stopped
    growing (half of what is here, and FOLD_SHARDS at least, came after their last one). Empty
    while they are fewer than FOLD_SHARDS shards in all."""
    of: dict[int, list[int]] = {}  # range -> shards, rows, bytes, place of its last shard
    for at, entry in enumerate(entries):
        held = of.setdefault(entry.k, [0, 0, 0, 0])
        held[0] += 1
        held[1] += entry.row["n_records"]
        held[2] += entry.row["length"]
        held[3] = at
    still = len(entries) - max(FOLD_SHARDS, len(entries) // 2)
    found = [k for k, (n, rows, size, last) in of.items()
             if n > 1 and (rows >= whole or size >= WHOLE_BYTES or last < still)]
    if sum(of[k][0] for k in found) < FOLD_SHARDS:
        return []
    return sorted(found, key=lambda k: -of[k][1])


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
