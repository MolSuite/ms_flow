"""Read-only references to committed container entries owned by another project."""
from __future__ import annotations

import os
import shutil
from pathlib import Path
from uuid import UUID, uuid4

from ms_flow.core.data.container import _sync_dir, index_path, read_head, read_index_table
from ms_flow.strata_layout import project_root

_DIRECTORY = ".strata-references"
_PREFIX = "strata:reference:"


class ContainerReferences:
    """Retain places at the origin without copying their Arrow data to the destination.

    A data file is append-only and indexes are replaced atomically. Hard links in the
    origin keep the selected entries and their index readable after catalog compaction.
    """

    def __init__(self, source, destination):
        self.source = project_root(source)
        self.destination = destination
        if self.source is None or self.source == project_root(destination):
            raise ValueError("A container reference requires a different source project.")
        self.id = uuid4().hex
        self.folder = self.source / _DIRECTORY / self.id
        self._files: dict[str, int] = {}
        self._registered = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        if exc_type is not None and (
            not self._registered or self.destination.project_metadata(_PREFIX + self.id) is None
        ):
            self._discard()

    def _discard(self):
        shutil.rmtree(self.folder, ignore_errors=True)

    def keep(self, place) -> tuple[str, int, int, int]:
        """Return (reference id, file number, shard, row) for a place resolved at the origin."""
        raw_path, shard, row = place
        key = os.fspath(raw_path)
        if key not in self._files:
            path = Path(key).resolve()
            number = len(self._files)
            retained = self.folder / f"{number}.arrows"
            try:
                self.folder.mkdir(parents=True, exist_ok=True)
                os.link(path, retained)
                os.link(index_path(path), index_path(retained))
            except OSError as error:
                raise OSError(f"Could not retain the source container {path}. "
                              "Linking requires hard-link support and write access to the source reference folder.") from error
            info, _entries = read_index_table(retained)
            read_head(retained, info)
            self._files[key] = number
        return self.id, self._files[key], int(shard), int(row)

    def register(self):
        """Publish the locator in the destination's catalog alongside the importing rows."""
        if self._files:
            for folder in (self.folder, self.folder.parent, self.source):
                _sync_dir(folder)
            if publication := self.destination.publication:
                publication.on_rollback.append(self._discard)
            with self.destination.engine.begin() as conn:
                conn.exec_driver_sql("INSERT INTO ms_project_meta (key, value) VALUES (?, ?)",
                                     (_PREFIX + self.id, str(self.source)))
            self._registered = True

    @staticmethod
    def resolve(destination, refs) -> dict:
        """Resolve a batch of stored references to places readable by `read_places`."""
        roots = {}
        files = {}
        out = {}
        with destination.engine.connect() as conn:
            for key, (link, number, shard, row) in refs.items():
                if link not in roots:
                    link_id = UUID(link).hex
                    root = conn.exec_driver_sql("SELECT value FROM ms_project_meta WHERE key=?",
                                                (_PREFIX + link_id,)).scalar()
                    if root is None:
                        raise FileNotFoundError(f"Unknown Strata reference {link}.")
                    roots[link] = Path(root) / _DIRECTORY / link_id
                file_key = (link, number)
                if file_key not in files:
                    path = roots[link] / f"{int(number)}.arrows"
                    if not path.is_file() or not index_path(path).is_file():
                        raise FileNotFoundError(f"Referenced Strata container is unavailable: {path}")
                    files[file_key] = str(path)
                out[key] = (files[file_key], shard, row)
        return out

    @staticmethod
    def relocate(destination, link: str, source):
        """Point a locator to the same retained input set after the origin moves."""
        link = UUID(link).hex
        root = project_root(source)
        if root is None or not (root / _DIRECTORY / link).is_dir():
            raise FileNotFoundError(f"Reference {link} was not found at the selected origin.")
        with destination.engine.begin() as conn:
            result = conn.exec_driver_sql("UPDATE ms_project_meta SET value=? WHERE key=?",
                                          (str(root), _PREFIX + link))
            if result.rowcount != 1:
                raise ValueError(f"Unknown Strata reference {link}.")
