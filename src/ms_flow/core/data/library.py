"""Strata's versioned libraries and the indexed Arrow parts their workers write."""
from __future__ import annotations

from dataclasses import replace
from functools import cached_property
from pathlib import Path

from sqlmodel import select

from ms_flow.core.data import catalog, container
from ms_flow.core.database import resolve_project_store


_ACTIVE = object()


class _TableFile:
    """One indexed Arrow file. A handle reads its index once."""

    def __init__(self, path):
        self.path = Path(path)

    @property
    def sidecar(self) -> Path:
        return container.index_path(self.path)

    @cached_property
    def _indexed(self):
        return container.read_index_table(self.path)

    @property
    def index(self):
        return self._indexed[1]

    @cached_property
    def schema(self):
        return container.read_schema(self.path, self._indexed[0])

    def read(self, entries, columns=None):
        return container.read_table(self.path, self._indexed[0], entries, columns)


def part_writer(path, schema=None, *, app=None, durable=True):
    """Create a part for encoded shards, or continue writing one if no schema is supplied."""
    if schema is None:
        return container.Appender(path, durable=durable)
    return container.Appender.create(path, schema, app=app, durable=durable)


def write_part(path, schema, shards, *, app=None):
    """Write a worker part from (Arrow table, shard metadata) pairs."""
    writer = part_writer(path, schema, app=app, durable=False)
    writer.commit(container.encode(schema, table.to_batches(), attrs) for table, attrs in shards)


class _LibraryWriter(catalog.ContainerWriter):
    def commit(self, receipts, *, role_mask=0):
        """Commit worker receipts idempotently and record the roles on each destination file."""
        done = self.commit_parts(receipts)
        if role_mask:
            files = {catalog.split_shard_id(sid)[0] for result in done for sid in result.get("shards", ()) or ()}
            if files:
                catalog.or_container_role_mask(self.db, files, role_mask)
        return done


class _LibraryTable:
    def __init__(self, project, name):
        self.db = resolve_project_store(project)
        self.name = name

    def version(self) -> int | None:
        return catalog.active_version_id(self.db, self.name)

    def declare(self, *, directory, policy_json, step) -> int:
        """Declare the library and return its active version, creating it on first use."""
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
        """File metadata, defaulting to this library's active version."""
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

    def part_writer(self, folder, *, version, prefix="", index_summary=None):
        """Open a writer that publishes completed worker parts to `version`."""
        return _LibraryWriter(self.db, folder, role=self.name, generation_id=version,
                              prefix=prefix, index_summary=index_summary)


def merge_files(project) -> int:
    """Merge small and fragmented local files, one table and version at a time."""
    from ms_flow.core.database.project_models import CatalogFile

    db = resolve_project_store(project)
    with db.get_session() as session:
        pairs = session.exec(select(CatalogFile.generation_id, CatalogFile.role)
                             .where(CatalogFile.location == "").distinct()).all()
    return sum(catalog.merge(db, version, name) for version, name in pairs)
