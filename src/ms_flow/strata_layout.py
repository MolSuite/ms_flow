"""Physical directories for project IPC containers."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path, PurePosixPath
import re

_KEY = "strata_layout"
_BUCKET_SIZE = 128


def configure(project_db, series: dict[str, str], *, directory: str = "data", version: int = 1) -> None:
    """Select the collection directories used by the existing IPC writers."""
    paths = [PurePosixPath(s) for s in (directory, *series.values())]
    if version < 1 or any(p.is_absolute() or not p.parts or ".." in p.parts for p in paths):
        raise ValueError("invalid container layout")
    if len(set(paths[1:])) != len(paths[1:]):
        raise ValueError("each series needs a distinct directory")
    config = json.dumps(dict(directory=directory, version=version, series=series), sort_keys=True)
    with project_db.engine.begin() as conn:
        conn.exec_driver_sql("INSERT INTO ms_project_meta(key, value) VALUES (?, ?) ON CONFLICT(key) DO NOTHING",
                             (_KEY, config))
        if conn.exec_driver_sql("SELECT value FROM ms_project_meta WHERE key=?", (_KEY,)).scalar_one() != config:
            raise ValueError("the project already uses another container layout")


def for_project(project_db):
    if getattr(project_db, "engine", None) is None:
        return None
    with project_db.engine.connect() as conn:
        value = conn.exec_driver_sql("SELECT value FROM ms_project_meta WHERE key=?", (_KEY,)).scalar()
    return Layout(Path(project_db.db_path).parent, **json.loads(value)) if value else None


class Layout:
    def __init__(self, project: Path, directory: str, version: int, series: dict[str, str]):
        self.directory = project / directory
        self.version = version
        self.series = series

    def root(self, role: str) -> Path | None:
        prefix, _, suffix = role.partition(":")
        if role in self.series:
            directory = self.directory / self.series[role]
        elif prefix in self.series and suffix:
            if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,79}", suffix):
                suffix = hashlib.sha256(suffix.encode()).hexdigest()
            directory = self.directory / self.series[prefix] / suffix
        else:
            return None
        return directory / f"v{self.version}"

    def folder_for(self, path: str | Path, role: str) -> Path:
        path, root = Path(path), self.root(role)
        if root is not None and path.parent.parent == root and path.parent.name.isdecimal():
            return root
        return path.parent

    def allocate(self, db, role: str, generation: int | None, suffix: str) -> Path:
        root = self.root(role)
        if root is None:
            raise ValueError(f"no container directory for {role}")
        with db.engine.begin() as conn:
            conn.exec_driver_sql("BEGIN IMMEDIATE")
            conn.exec_driver_sql("CREATE TABLE IF NOT EXISTS ms_strata_container_sequence "
                                 "(directory TEXT PRIMARY KEY, last_number INTEGER NOT NULL)")
            conn.exec_driver_sql("CREATE TABLE IF NOT EXISTS ms_strata_pending_containers "
                                 "(path TEXT PRIMARY KEY, role TEXT NOT NULL, generation INTEGER)")
            n = conn.exec_driver_sql(
                "INSERT INTO ms_strata_container_sequence VALUES (?, 1) "
                "ON CONFLICT(directory) DO UPDATE SET last_number=last_number + 1 RETURNING last_number",
                (str(root.relative_to(self.directory)),),
            ).scalar_one()
            path = root / f"{(n - 1) // _BUCKET_SIZE:04d}" / f"c{n:06d}{suffix}"
            conn.exec_driver_sql("INSERT INTO ms_strata_pending_containers VALUES (?,?,?)",
                                 (str(path), role, generation))
            return path

    def record_removals(self, conn, role: str, generation: int | None, paths) -> None:
        """Queue cleanup in the same transaction that replaces these catalog rows."""
        conn.exec_driver_sql("INSERT INTO ms_strata_pending_containers VALUES (?,?,?)",
                             [(str(path), role, generation) for path in paths])

    def finish(self, db, paths) -> None:
        params = [(str(path),) for path in paths]
        if params:
            with db.engine.begin() as conn:
                conn.exec_driver_sql("DELETE FROM ms_strata_pending_containers WHERE path=?", params)

    def recover(self, db, role: str, generation: int | None) -> None:
        """Recover only the allocations of the writer whose lock is held."""
        from ms_flow.core.data.catalog import _unlink

        with db.engine.connect() as conn:
            exists = conn.exec_driver_sql("SELECT 1 FROM sqlite_master WHERE type='table' AND "
                                          "name='ms_strata_pending_containers'").first()
            if not exists:
                return
            rows = conn.exec_driver_sql(
                "SELECT p.path, f.id FROM ms_strata_pending_containers p LEFT JOIN ms_shard_files f ON f.path=p.path "
                "WHERE p.role=? AND p.generation IS ?", (role, generation),
            ).all()
        for path, registered in rows:
            if registered is None:
                _unlink(path)
                Path(path + ".index.tmp").unlink(missing_ok=True)
        self.finish(db, (path for path, _ in rows))
