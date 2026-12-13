"""Versioned Arrow table snapshots published from staged worker parts."""
from __future__ import annotations

from collections.abc import Iterable
from itertools import batched
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa

from ms_flow.core.data import catalog
from ms_flow.core.data.versioned import _TableFile, write_part
from ms_flow.core.database import resolve_project_store


def stage_snapshot(folder, table: pa.Table) -> list[Path]:
    """Stage a table in worker parts, preserving its Arrow schema and metadata."""
    pieces = table.to_batches(max_chunksize=8192) or [None]
    paths = []
    offset = 0
    for group in batched(pieces, 512):
        path = Path(folder) / f"snapshot-{uuid4().hex}.arrows"

        def shards():
            nonlocal offset
            for batch in group:
                chunk = table.slice(0, 0) if batch is None else pa.Table.from_batches([batch], table.schema)
                count = chunk.num_rows
                yield chunk, dict(base_id=offset, slot_count=count, n_records=count)
                offset += count

        write_part(path, table.schema, shards())
        paths.append(path)
    return paths


class _Snapshots:
    """Named table versions with an atomic pointer to the latest complete set of files."""

    def __init__(self, project, *, key_prefix, role_prefix):
        self.db = resolve_project_store(project)
        self.key_prefix = key_prefix
        self.role_prefix = role_prefix

    def _role(self, name):
        with self.db.engine.connect() as conn:
            return conn.exec_driver_sql("SELECT value FROM ms_project_meta WHERE key=?",
                                        (self.key_prefix + name,)).scalar()

    def names(self) -> list[str]:
        with self.db.engine.connect() as conn:
            rows = conn.exec_driver_sql(
                "SELECT key FROM ms_project_meta WHERE substr(key, 1, ?) = ? ORDER BY rowid",
                (len(self.key_prefix), self.key_prefix),
            ).all()
        return [row[0][len(self.key_prefix):] for row in rows]

    def exists(self, name) -> bool:
        return self._role(name) is not None

    def publish(self, name, data: pa.Table | Iterable[Path]) -> None:
        """Publish an Arrow table or the paths of staged worker parts."""
        if isinstance(data, pa.Table):
            scratch = Path(self.db.db_path).parent / "tmp"
            scratch.mkdir(exist_ok=True)
            with TemporaryDirectory(dir=scratch) as folder:
                self._publish_parts(name, stage_snapshot(folder, data))
        else:
            self._publish_parts(name, data)

    def _publish_parts(self, name, parts) -> None:
        parts = [Path(path) for path in parts]
        if not parts:
            raise ValueError("A snapshot needs at least one part.")
        role = f"{self.role_prefix}:{name}-{uuid4().hex[:12]}"
        folder = Path(self.db.db_path).parent / "data" / "snapshots"
        key = self.key_prefix + name
        try:
            with catalog.ContainerWriter(self.db, folder, role=role, generation_id=None) as writer:
                receipts = [catalog.file_row(path, generation_id=None, role=role, part=str(i))
                            for i, path in enumerate(parts)]
                for result in writer.commit_parts(receipts):
                    if result.get("error"):
                        raise RuntimeError(result["error"])
            with self.db.engine.begin() as conn:
                conn.exec_driver_sql("BEGIN IMMEDIATE")
                previous = conn.exec_driver_sql("SELECT value FROM ms_project_meta WHERE key=?", (key,)).scalar()
                conn.exec_driver_sql(
                    "INSERT INTO ms_project_meta(key, value) VALUES (?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, role),
                )
        except BaseException:
            catalog.remove(self.db, role)
            raise
        if previous:
            catalog.remove(self.db, previous)

    def read(self, name, columns=None) -> pa.Table | None:
        for _ in range(3):
            role = self._role(name)
            if role is None:
                return None
            tables = []
            try:
                spec = catalog.shard_spec(role=role, generation_id=None, location="")
                for row in catalog.files(self.db, spec):
                    file = _TableFile(row["path"])
                    live = [entry for entry in file.index.slice(0, row["n_rows"]).to_pylist() if not entry["retired"]]
                    if live:
                        tables.append(file.read(live, columns))
                if not tables:
                    raise FileNotFoundError(f"No data for snapshot {role}")
                return tables[0] if len(tables) == 1 else pa.concat_tables(tables)
            except FileNotFoundError:
                if self._role(name) == role:
                    raise
        raise RuntimeError(f"Snapshot {name} changed while being read")

    def clear(self, name) -> None:
        with self.db.engine.begin() as conn:
            role = conn.exec_driver_sql("DELETE FROM ms_project_meta WHERE key=? RETURNING value",
                                        (self.key_prefix + name,)).scalar()
        if role:
            catalog.remove(self.db, role)
