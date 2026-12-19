"""Versioned Strata tables and the indexed Arrow parts their workers write."""
from __future__ import annotations

from dataclasses import replace
from functools import cached_property
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
from sqlmodel import select

from ms_flow.core.data import catalog, container, segments
from ms_flow.core.database import resolve_project_store


_ACTIVE = object()


class _TableFile:
    """One indexed Arrow file. A handle reads its index once."""

    def __init__(self, path, sidecar=None):
        self.path = Path(path)
        self._sidecar = Path(sidecar) if sidecar is not None else container.index_path(self.path)

    @property
    def sidecar(self) -> Path:
        return self._sidecar

    @cached_property
    def _indexed(self):
        if self.sidecar != container.index_path(self.path):
            return container.parse_index(self.sidecar.read_bytes(), self.path)
        return container.read_index_table(self.path)

    @property
    def index(self):
        return self._indexed[1]

    @cached_property
    def schema(self):
        return container.read_schema(self.path, self._indexed[0])

    def read(self, entries, columns=None):
        return container.read_table(self.path, self._indexed[0], entries, columns)

    def read_encoded(self, entry):
        """Read one shard's checksummed IPC messages without decoding them."""
        return container.read_raw(self.path, entry)

    def batches(self, columns=None):
        """Read live data in file order, in bounded segments."""
        entries = (entry for entry in self.index.to_pylist() if not entry["retired"])
        for table in container.iter_tables(self.path, self._indexed[0], entries, columns):
            yield from table.to_batches()

    def move(self, path) -> None:
        """Publish this file and its index at a new path on the same filesystem."""
        if self.sidecar != container.index_path(self.path):
            raise ValueError("Move requires the index beside its Strata file.")
        container.move(self.path, Path(path))

    def unlink(self) -> None:
        """Remove a staged file and its index."""
        self.sidecar.unlink(missing_ok=True)
        self.path.unlink(missing_ok=True)


def part_writer(path, schema=None, *, app=None, durable=True):
    """Create a part for encoded shards, or continue writing one if no schema is supplied."""
    if schema is None:
        return container.Appender(path, durable=durable)
    return container.Appender.create(path, schema, app=app, durable=durable)


def write_part(path, schema, shards, *, app=None):
    """Write a worker part from (Arrow table, shard metadata) pairs."""
    writer = part_writer(path, schema, app=app, durable=False)
    writer.commit(container.encode(schema, table.to_batches(), attrs) for table, attrs in shards)


def write_batches(path, schema, batches):
    """Store a stream of batches as a self-indexed Strata file and return the row count."""
    path = Path(path)
    count = 0

    def shards():
        nonlocal count
        for batch in batches:
            n = batch.num_rows
            if n:
                records = batch.to_batches() if isinstance(batch, pa.Table) else [batch]
                yield container.encode(schema, records, dict(base_id=count, slot_count=n, n_records=n))
                count += n

    sidecar = container.index_path(path)
    if sidecar.exists():
        raise FileExistsError(sidecar)
    path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=path.parent) as folder:
        staged = Path(folder) / path.name
        part_writer(staged, schema).commit(shards())
        container.move(staged, path)
    return count


class _PartPublisher(catalog.ContainerWriter):
    def commit(self, receipts, *, role_mask=0):
        """Commit worker receipts idempotently and record the roles on each destination file."""
        done = self.commit_parts(receipts)
        if role_mask:
            files = {catalog.split_shard_id(sid)[0] for result in done for sid in result.get("shards", ()) or ()}
            if files:
                catalog.or_container_role_mask(self.db, files, role_mask)
        return done


class _VersionedTable:
    def __init__(self, project, name):
        self.db = resolve_project_store(project)
        self.name = name

    def version(self) -> int | None:
        return catalog.active_version_id(self.db, self.name)

    def policy(self) -> dict:
        """The recorded write policy of the collection, or the default empty policy."""
        import json

        row = catalog.get_collection(self.db, self.name)
        return json.loads(row["policy_json"] or "{}") if row else {}

    def declare(self, *, directory, policy_json, step) -> int:
        """Declare the table and return its active version, creating it on first use."""
        with self.db.publish():
            catalog.ensure_collection(self.db, self.name, domain="dataset", mode="strata",
                                      directory=directory, policy_json=policy_json, immutable=True)
            version = self.version()
            if version is None:
                version = self.new_version(step=step)
                self.publish(version)
        return version

    def new_version(self, *, step) -> int:
        return catalog.create_version(self.db, collection=self.name, step=step)

    def publish(self, version, *, replace_parent=False) -> None:
        with self.db.publish():
            if replace_parent:
                from ms_flow.core.database.project_models import CollectionVersion

                with self.db.get_session() as session:
                    session.get(CollectionVersion, int(version)).parent_id = None
                    session.commit()
            catalog.activate_version(self.db, version)

    def files(self, *, version=_ACTIVE, role_mask_any=None, summary=False):
        """File metadata, defaulting to the table's active version."""
        if version is _ACTIVE:
            version = self.version()
            if version is None:
                return
        spec = catalog.shard_spec(role=self.name, generation_id=version)
        if summary:
            spec = replace(spec, fields=(*spec.fields, "summary_json"))
        for row in catalog.files(self.db, spec, role_mask_any=role_mask_any):
            yield {**row, "ready": row["status"] in catalog.READABLE}

    def count(self) -> int:
        """Number of records in the active version, including excluded ones."""
        version = self.version()
        if version is None:
            return 0
        spec = catalog.shard_spec(role=self.name, generation_id=version)
        return catalog.record_count(self.db, spec, whole=True)

    def part_writer(self, folder, *, version, prefix="", index_summary=None, isolated=False,
                    append_in_publication=False, segment=""):
        """Open a writer that publishes completed worker parts to `version`. ``isolated`` and
        ``append_in_publication``: as `catalog.ContainerWriter` takes them. A ``segment`` names a
        folder of its own under ``folder`` (a job's or a transaction's): a resume under the same
        name finds what it committed, and two writers never meet on one lock."""
        if segment:
            folder = segments.segment_folder(Path(folder), segment)
        return _PartPublisher(self.db, folder, role=self.name, generation_id=version, prefix=prefix,
                              index_summary=index_summary, isolated=isolated,
                              append_in_publication=append_in_publication)


def merge_files(project) -> int:
    """Merge small and fragmented local files, one table and version at a time."""
    from ms_flow.core.database.project_models import CatalogFile

    db = resolve_project_store(project)
    with db.get_session() as session:
        pairs = session.exec(select(CatalogFile.generation_id, CatalogFile.role)
                             .where(CatalogFile.location == "").distinct()).all()
    return sum(catalog.merge(db, version, name) for version, name in pairs)
