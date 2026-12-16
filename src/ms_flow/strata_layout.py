"""Physical directories and container allocation for project Strata storage."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path, PurePosixPath
import re

_KEY = "strata_layout"
_BUCKET_SIZE = 128
SHARD_SUFFIX = ".arrows"
MAX_SHARD_RECORDS = 1 << 20


def project_root(project_db) -> Path | None:
    db_path = getattr(project_db, "db_path", None)
    return Path(db_path).expanduser().resolve().parent if db_path else None


def store_path(project_db, path: str | Path) -> str:
    """Return a project-relative POSIX path when inside the project directory, else absolute string."""
    raw = str(path or "")
    if not raw:
        return ""
    candidate = Path(raw).expanduser()
    root = project_root(project_db)
    if root is None:
        return candidate.as_posix() if not candidate.is_absolute() else str(candidate)
    resolved = (root / candidate).resolve() if not candidate.is_absolute() else candidate.resolve()
    try:
        return resolved.relative_to(root).as_posix()
    except ValueError:
        return str(resolved)


def resolve_path(project_db, path: str | Path) -> str:
    """Resolve a stored project-relative path back to an absolute filesystem path."""
    raw = str(path or "")
    if not raw:
        return ""
    candidate = Path(raw)
    if candidate.is_absolute():
        return str(candidate)
    root = project_root(project_db)
    return str((root / candidate) if root is not None else candidate)


def _validate_paths(directory, series) -> None:
    paths = [PurePosixPath(s) for s in (directory, *series)]
    if any(p.is_absolute() or not p.parts or ".." in p.parts or "\\" in str(p) for p in paths):
        raise ValueError("invalid container layout")
    if len(set(paths[1:])) != len(paths[1:]):
        raise ValueError("each series needs a distinct directory")


def ensure_collection_conn(
    conn,
    name: str,
    *,
    domain: str = "dataset",
    mode: str = "strata",
    directory: str = "",
    spec_json: str = "{}",
    schema_version: int = 1,
    policy_json: str = "{}",
    parent_collection_id: int | None = None,
    immutable: bool = False,
) -> int:
    """Ensure a collection row exists in ``ms_collections`` inside ``conn`` and return its id."""
    existing = conn.exec_driver_sql(
        "SELECT id, directory, domain, policy_json FROM ms_collections WHERE name=?", (str(name),)).first()
    if existing is not None and existing.domain == "dataset" and existing.policy_json in ("", "{}") and (
        str(domain) != "dataset" or policy_json not in ("", "{}")
    ):
        # A series a layout registered before its typed owner: the owner's domain and policy win.
        conn.exec_driver_sql("UPDATE ms_collections SET domain=?, policy_json=? WHERE id=?",
                             (str(domain), str(policy_json), int(existing.id)))
    if existing is not None and (existing.directory or not directory):
        return int(existing.id)
    row = conn.exec_driver_sql(
        "INSERT INTO ms_collections "
        "(name, domain, mode, directory, spec_json, schema_version, policy_json, "
        "parent_collection_id, immutable, next_seq, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, CURRENT_TIMESTAMP) "
        "ON CONFLICT(name) DO UPDATE SET "
        "directory = CASE WHEN directory = '' AND excluded.directory != '' THEN excluded.directory ELSE directory END "
        "RETURNING id",
        (
            str(name),
            str(domain),
            str(mode),
            str(directory),
            str(spec_json),
            int(schema_version),
            str(policy_json),
            parent_collection_id,
            1 if immutable else 0,
        ),
    ).first()
    return int(row[0])


def configure(project_db, series: dict[str, str], *, directory: str = "data", version: int = 1) -> None:
    """Select the collection directories used by the Strata IPC writers and register them in ``ms_collections``."""
    if version < 1:
        raise ValueError("invalid container layout version")
    _validate_paths(directory, series.values())
    config = dict(directory=directory, version=version, series=series)
    with project_db.engine.begin() as conn:
        conn.exec_driver_sql(
            "INSERT INTO ms_project_meta(key, value) VALUES (?, ?) ON CONFLICT(key) DO NOTHING",
            (_KEY, json.dumps(config, sort_keys=True)),
        )
        stored = json.loads(
            conn.exec_driver_sql("SELECT value FROM ms_project_meta WHERE key=?", (_KEY,)).scalar_one()
        )
        if (directory, version) != (stored["directory"], stored["version"]) or any(
            role in stored["series"] and stored["series"][role] != path for role, path in series.items()
        ):
            raise ValueError("the project already uses another container layout")
        merged = stored["series"] | series
        if merged != stored["series"]:
            _validate_paths(directory, merged.values())
            stored["series"] = merged
            conn.exec_driver_sql(
                "UPDATE ms_project_meta SET value=? WHERE key=?", (json.dumps(stored, sort_keys=True), _KEY)
            )
        for role, rel in merged.items():
            ensure_collection_conn(
                conn,
                role,
                domain="dataset",
                mode="strata",
                directory=f"{directory}/{rel}",
                schema_version=version,
            )


def for_project(project_db):
    if getattr(project_db, "engine", None) is None:
        return None
    with project_db.engine.connect() as conn:
        value = conn.exec_driver_sql("SELECT value FROM ms_project_meta WHERE key=?", (_KEY,)).scalar()
    if not value:
        return None
    root = project_root(project_db) or Path(project_db.db_path).parent
    return Layout(root, **json.loads(value))


def _allocate_with_collection(
    conn,
    project_base: Path,
    folder: Path,
    suffix: str = ".arrows",
    *,
    role: str | None = None,
    domain: str = "dataset",
) -> tuple[int, Path]:
    rel_dir = folder.relative_to(project_base).as_posix() if folder.is_relative_to(project_base) else folder.as_posix()
    name = str(role) if role else f"dir:{rel_dir}"
    row = conn.exec_driver_sql(
        "INSERT INTO ms_collections "
        "(name, domain, mode, directory, spec_json, schema_version, policy_json, "
        "parent_collection_id, immutable, next_seq, created_at) "
        "VALUES (?, ?, 'strata', ?, '{}', 1, '{}', NULL, 0, 1, CURRENT_TIMESTAMP) "
        "ON CONFLICT(name) DO UPDATE SET "
        "next_seq = next_seq + 1, "
        "directory = CASE WHEN directory = '' THEN excluded.directory ELSE directory END "
        "RETURNING id, next_seq",
        (name, str(domain), rel_dir),
    ).first()
    collection_id, n = int(row[0]), int(row[1])
    return collection_id, folder / f"{(n - 1) // _BUCKET_SIZE:04d}" / f"c{n:06d}{suffix}"


def _allocate_path(
    conn,
    project_base: Path,
    folder: Path,
    suffix: str = ".arrows",
    *,
    role: str | None = None,
    domain: str = "dataset",
) -> Path:
    _cid, path = _allocate_with_collection(conn, project_base, folder, suffix, role=role, domain=domain)
    return path


class Layout:
    def __init__(self, project: Path, directory: str, version: int, series: dict[str, str]):
        self.project = Path(project).expanduser().resolve()
        self.directory = self.project / directory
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
        raw = Path(path)
        resolved = (self.project / raw).resolve() if not raw.is_absolute() else raw.resolve()
        root = self.root(role)
        if root is not None and resolved.parent.parent == root and resolved.parent.name.isdecimal():
            return root
        return resolved.parent

    def allocate(self, db, role: str, generation: int | None, suffix: str) -> Path:
        root = self.root(role)
        if root is None:
            raise ValueError(f"no container directory for {role}")
        with db.engine.begin() as conn:
            col_id, path = _allocate_with_collection(conn, self.project, root, suffix, role=role)
            while path.exists():
                col_id, path = _allocate_with_collection(conn, self.project, root, suffix, role=role)
            conn.exec_driver_sql(
                "INSERT INTO ms_containers "
                "(collection_id, generation_id, role, path, status, n_shards, n_records, n_active, "
                "n_shards_excluded, n_rows, n_retired, end, raw_bytes, stored_bytes, scopes, location, error, created_at) "
                "VALUES (?, ?, ?, ?, 'pending', 0, 0, 0, 0, 0, 0, 0, 0, 0, '', '', '', CURRENT_TIMESTAMP)",
                (col_id, generation, str(role), store_path(db, path)),
            )
            return path

    def record_removals(self, conn, role: str, generation: int | None, paths, *, project_db=None) -> None:
        """Queue cleanup in ``ms_containers`` (status='trash') in the same transaction that replaces rows."""
        col_id = ensure_collection_conn(conn, role)
        entries = [
            (col_id, generation, str(role), store_path(project_db, path) if project_db is not None else str(path))
            for path in paths
            if path
        ]
        if entries:
            conn.exec_driver_sql(
                "INSERT INTO ms_containers "
                "(collection_id, generation_id, role, path, status, n_shards, n_records, n_active, "
                "n_shards_excluded, n_rows, n_retired, end, raw_bytes, stored_bytes, scopes, location, error, created_at) "
                "VALUES (?, ?, ?, ?, 'trash', 0, 0, 0, 0, 0, 0, 0, 0, 0, '', '', '', CURRENT_TIMESTAMP)",
                entries,
            )

    def finish(self, db, paths) -> None:
        params = []
        for path in paths:
            stored = store_path(db, path)
            params.append((stored,))
            raw = str(path)
            if raw != stored:
                params.append((raw,))
        if params:
            with db.engine.begin() as conn:
                conn.exec_driver_sql("DELETE FROM ms_containers WHERE path=? AND status='pending'", params)

    def recover(self, db, role: str, generation: int | None) -> None:
        """Recover only pending/trash allocations of the writer whose lock is held."""
        from ms_flow.core.data.catalog import _unlink

        with db.engine.connect() as conn:
            pending = conn.exec_driver_sql(
                "SELECT id, path FROM ms_containers "
                "WHERE role=? AND generation_id IS ? AND status IN ('pending', 'trash')",
                (str(role), generation),
            ).all()
            if not pending:
                return
            known = {
                resolve_path(db, row[0])
                for row in conn.exec_driver_sql(
                    "SELECT path FROM ms_containers WHERE location='' AND status IN ('writing', 'ready', 'sealed')"
                ).all()
                if row[0]
            }
        ids = []
        for row_id, stored in pending:
            ids.append((int(row_id),))
            resolved = resolve_path(db, stored)
            if resolved not in known:
                _unlink(resolved)
                Path(resolved + ".index.tmp").unlink(missing_ok=True)
        if ids:
            with db.engine.begin() as conn:
                conn.exec_driver_sql(
                    "DELETE FROM ms_containers WHERE id=? AND status IN ('pending', 'trash')",
                    ids,
                )
