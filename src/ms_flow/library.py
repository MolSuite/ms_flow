"""Libraries: Strata projects that other projects read from.

A library is a project folder like any other (``project.db`` + containers), registered in the
MolSuite ``projects.db`` with ``kind="library"``. What it holds is the app's business: the app
names the type (``type_id``, opaque here) and claims its own layout mark, so it reads a library
with the same code as one of its projects. Every app sees every library; ``app_id`` (the app
that made it) is the affinity an app filters by.

Opened read-only by default. `edit_library` is the edit mode: one editor at a time (an operating
system lock, freed if the process dies), readers keep reading, and each edit counts a revision.
"""
from __future__ import annotations

import json
import os
import shutil
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from pydantic import BaseModel, Field
from sqlmodel import select

from ms_flow.core.configuration import PydanticConfiguration
from ms_flow.core.database import MasterDB
from ms_flow.core.database.master_models import Project
from ms_flow.core.database.project import ProjectStore
from ms_flow.core.oslock import own
from ms_flow.core.project.repository import ProjectRepository
from ms_flow.core.settings.models import molsuite_home

MARK, TYPE, REVISION = "ms_flow.library", "ms_flow.library.type", "ms_flow.library.revision"
USES = "ms_flow.library.uses"  # in a project: the libraries it took data from, by folder
LOG = "ms_flow.library.log"  # one line per edit: revision, time and the editor's note
CARD, CARD_FIELDS = "ms_flow.library.card", ("description", "license", "citation")
LAYOUT = "1"


class LibrarySettings(BaseModel):
    home: str = Field("", title="Library folder",
                      description="Where new libraries are made. Empty: library/ in the MolSuite home.")


def library_configuration() -> PydanticConfiguration:
    """The library settings every app shares (MolSuite Toolbox edits them under Settings)."""
    return PydanticConfiguration(
        config_id="ms_library", display_name="Library", model_type=LibrarySettings,
        global_path=molsuite_home() / "library.toml",
        description="The libraries of data shared by MolSuite projects.",
    )


def library_home() -> Path:
    """``$MOLSUITE_LIBRARY_HOME``, else the ``home`` setting, else ``<molsuite home>/library``."""
    configured = os.environ.get("MOLSUITE_LIBRARY_HOME", "").strip() or library_configuration().get_value("home").strip()
    return Path(configured).expanduser() if configured else molsuite_home() / "library"


def _catalog(catalog: MasterDB | None) -> MasterDB:
    if catalog is not None:
        return catalog
    from ms_flow.core.settings.manager import SettingsManager

    return MasterDB(SettingsManager().settings.projects_db)


def _set_meta(store: ProjectStore, values: dict[str, str]) -> None:
    with store.publish(), store.engine.connect() as conn:
        for key, value in values.items():
            conn.exec_driver_sql("INSERT INTO ms_project_meta (key, value) VALUES (?, ?) "
                                 "ON CONFLICT (key) DO UPDATE SET value = excluded.value", (key, str(value)))


def create_library(name: str, *, app_id: str, type_id: str, folder: Path | str | None = None,
                   description: str = "", tags: list[str] | None = None,
                   layouts: dict[str, str] | None = None, catalog: MasterDB | None = None) -> Project:
    """Make an empty library and register it. ``layouts``: the app layout marks it carries
    (``{"my_app": "3"}``), so the app opens it as one of its projects."""
    if not (app_id := app_id.strip()) or not (type_id := type_id.strip()):
        raise ValueError("A library needs the app that makes it and its type.")
    folder = Path(folder or library_home() / name).expanduser().resolve()
    repository = ProjectRepository(_catalog(catalog), kind="library")
    repository.assert_unique_path(folder)
    if folder.exists() and any(folder.iterdir()):
        raise ValueError(f"{folder} is not empty.")
    folder.mkdir(parents=True, exist_ok=True)
    store = ProjectStore.open_at(ProjectStore.resolve_db_path(folder), storage_mode="strata")
    try:
        for app, layout in (layouts or {}).items():
            store.claim_layout(app, layout)
        _set_meta(store, {MARK: LAYOUT, TYPE: type_id, REVISION: 0,
                          **({CARD: json.dumps({"description": description})} if description else {})})
    finally:
        store.dispose()
    project_id = uuid4()
    repository.create_project_record(project_id, name, folder, description, app_id=app_id, tags=tags)
    with repository.master_db.get_session() as session:
        row = session.get(Project, project_id)
        row.kind, row.type_id = "library", type_id
        session.add(row)
        session.commit()
        session.refresh(row)
        return row


def list_libraries(*, app_id: str | None = None, type_id: str | None = None,
                   catalog: MasterDB | None = None) -> list[Project]:
    """Registered libraries, newest first; ``app_id`` keeps the ones an app made."""
    statement = select(Project).where(Project.kind == "library")
    if app_id:
        statement = statement.where(Project.app_id == app_id)
    if type_id:
        statement = statement.where(Project.type_id == type_id)
    with _catalog(catalog).get_session() as session:
        return list(session.exec(statement.order_by(Project.updated_at.desc())).all())


def open_library(path: Path | str) -> ProjectStore:
    """The library at ``path``, read-only: what an app reads or references library data with."""
    store = ProjectStore.open_readonly(ProjectStore.resolve_db_path(path))
    if store.project_metadata(MARK) != LAYOUT:
        store.dispose()
        raise ValueError(f"{path} is not a library of layout {LAYOUT!r}.")
    return store


@contextmanager
def edit_library(path: Path | str, *, catalog: MasterDB | None = None, note: dict | None = None,
                 revision: bool = True):
    """The library at ``path``, writable, for one editor (``Busy`` while another edits).

    Readers keep reading the last committed state. Leaving without error counts a revision and
    adds a line to `library_log`: the revision, the time and ``note`` (the app's, JSON-able).
    ``revision=False``: an edit of what describes the library, not of its data; nothing counted.
    """
    open_library(path).dispose()  # a library, or ValueError before anything is locked
    folder = ProjectStore.resolve_db_path(path).parent
    lock = own(folder / "edit.lock")
    try:
        store = ProjectStore.open_at(folder / "project.db")
        try:
            yield store
            if revision:
                number = int(store.project_metadata(REVISION) or 0) + 1
                # ponytail: the whole log rewritten per edit; a table if libraries see thousands of edits
                log = json.loads(store.project_metadata(LOG) or "[]")
                log.append({"revision": number, "at": datetime.now(timezone.utc).isoformat(), **(note or {})})
                _set_meta(store, {REVISION: number, LOG: json.dumps(log)})
        finally:
            store.dispose()
        repository = ProjectRepository(_catalog(catalog), kind="library")
        try:
            repository.touch_project(repository.get_project_by_path(folder).id)
        except ValueError:  # not registered here (a library on a shared disk): nothing to touch
            pass
    finally:
        lock.close()


def rename_library(library_id, name: str, *, catalog: MasterDB | None = None) -> None:
    """A new name in the catalog; the folder stays where it is."""
    if not name.strip():
        raise ValueError("A library needs a name.")
    with _catalog(catalog).get_session() as session:
        row = session.get(Project, ProjectRepository._normalize_id(library_id))
        if row is None or row.kind != "library":
            raise ValueError("Library not found.")
        row.name, row.updated_at = name.strip(), datetime.now()
        session.add(row)
        session.commit()


def delete_library(library_id, *, delete_files: bool = True, catalog: MasterDB | None = None) -> None:
    """Unregister the library and, with ``delete_files``, delete its folder (``Busy`` while it is edited).

    Projects that copied from it keep their copy; references into it break.
    """
    repository = ProjectRepository(_catalog(catalog), kind="library")
    row = repository.get_project_by_id(library_id)
    if row.kind != "library":
        raise ValueError("Library not found.")
    folder = Path(row.path)
    if delete_files and folder.is_dir():
        lock = own(folder / "edit.lock")
        try:
            shutil.rmtree(folder)
        finally:
            lock.close()
    repository.delete_projects([row.id])


def library_info(path: Path | str) -> dict:
    """Type, revision and size on disk of the library at ``path``."""
    store = open_library(path)
    try:
        info = {"type_id": store.project_metadata(TYPE) or "",
                "revision": int(store.project_metadata(REVISION) or 0)}
    finally:
        store.dispose()
    folder = ProjectStore.resolve_db_path(path).parent
    info["n_bytes"] = sum(f.stat().st_size for f in folder.rglob("*") if f.is_file())
    return info


def library_card(path: Path | str) -> dict[str, str]:
    """What describes the library, kept in its folder so it travels with it: ``description``,
    ``license`` and ``citation``."""
    store = open_library(path)
    try:
        return {**dict.fromkeys(CARD_FIELDS, ""), **json.loads(store.project_metadata(CARD) or "{}")}
    finally:
        store.dispose()


def set_library_card(path: Path | str, fields: dict[str, str], *, catalog: MasterDB | None = None) -> None:
    """Write the card ``fields`` given (the others stay); no revision is counted."""
    if unknown := set(fields) - set(CARD_FIELDS):
        raise ValueError(f"unknown card fields: {', '.join(sorted(unknown))}")
    card = {**library_card(path), **{k: str(v) for k, v in fields.items()}}
    with edit_library(path, catalog=catalog, revision=False) as store:
        _set_meta(store, {CARD: json.dumps(card)})


def library_log(path: Path | str) -> list[dict]:
    """The library's edits, oldest first: ``revision``, ``at`` (UTC, ISO) and each edit's note."""
    store = open_library(path)
    try:
        return json.loads(store.project_metadata(LOG) or "[]")
    finally:
        store.dispose()


def record_use(project: ProjectStore, library: Path | str) -> bool:
    """Note in ``project`` that it took data from ``library``, at the library's revision now;
    `library_changes` compares with it. False (nothing noted) when ``library`` is not a library."""
    try:
        source = open_library(library)
    except (ValueError, OSError):
        return False
    try:
        revision = int(source.project_metadata(REVISION) or 0)
    finally:
        source.dispose()
    uses = _uses(project)
    uses[os.path.abspath(ProjectStore.resolve_db_path(library).parent)] = {"revision": revision, "seen": revision}
    _set_meta(project, {USES: json.dumps(uses)})
    return True


def library_changes(project: ProjectStore, *, acknowledge: bool = False, catalog: MasterDB | None = None) -> list[dict]:
    """The libraries ``project`` took data from that changed since: ``path``, ``name`` (in the
    catalog, else its folder's), the
    ``revision`` it took and the one it has ``now`` (None: the library is gone). With
    ``acknowledge`` a change is not listed again until the library changes once more."""
    uses, out = _uses(project), []
    for path, use in uses.items():
        try:
            store = open_library(path) if ProjectStore.resolve_db_path(path).is_file() else None
        except (ValueError, OSError):
            store = None
        if store is None:
            now = None
        else:
            try:
                now = int(store.project_metadata(REVISION) or 0)
            finally:
                store.dispose()
        if now != use["seen"]:
            out.append({"path": path, "name": _name(path, catalog), "revision": use["revision"], "now": now})
            use["seen"] = now
    if acknowledge and out:
        _set_meta(project, {USES: json.dumps(uses)})
    return out


def _name(folder: str, catalog: MasterDB | None) -> str:
    try:
        return ProjectRepository(_catalog(catalog), kind="library").get_project_by_path(folder).name
    except ValueError:  # gone from the catalog, or never in this one
        return Path(folder).name


def _uses(project: ProjectStore) -> dict:
    return json.loads(project.project_metadata(USES) or "{}")


__all__ = ["LibrarySettings", "create_library", "delete_library", "edit_library", "library_configuration", "library_home",
           "library_card", "library_changes", "library_info", "library_log", "list_libraries", "open_library", "record_use", "rename_library",
           "set_library_card"]
