from __future__ import annotations

from datetime import datetime
from typing import Optional

from sqlalchemy import DateTime, Index, UniqueConstraint
from sqlmodel import Field, SQLModel


class ProjectArtifact(SQLModel, table=True):
    """Persisted project artifact (exclusions, sidecars, app artifacts)."""

    __tablename__ = "ms_artifacts"

    id: Optional[int] = Field(default=None, primary_key=True)
    app_id: str = Field(default="", index=True)
    entity_kind: str = Field(default="", index=True)
    entity_id: Optional[int] = Field(default=None, index=True)
    artifact_kind: str = Field(default="", index=True)
    role: str = Field(default="", index=True)
    path: str = ""
    ref: str = ""
    format: str = Field(default="", index=True)
    status: str = Field(default="available", index=True)
    producer_job_id: str = Field(default="", index=True)
    metadata_json: str = "{}"


class ProjectArtifactCapability(SQLModel, table=True):
    """Capability attached to a project artifact (created on demand)."""

    __tablename__ = "ms_artifact_capabilities"

    id: Optional[int] = Field(default=None, primary_key=True)
    artifact_id: int = Field(index=True)
    capability: str = Field(index=True)
    value_json: str = "{}"
    method: str = Field(default="", index=True)
    params_json: str = "{}"
    metadata_json: str = "{}"


class ProjectOperationRun(SQLModel, table=True):
    """Thin app-level operation run index linked to one or more jobs (created on demand)."""

    __tablename__ = "ms_operation_runs"

    id: Optional[int] = Field(default=None, primary_key=True)
    app_id: str = Field(default="", index=True)
    operation_name: str = Field(default="", index=True)
    job_id: str = Field(default="", index=True)
    status: str = Field(default="pending", index=True)
    input_ref_json: str = "{}"
    output_ref_json: str = "{}"
    params_json: str = "{}"
    created_at: datetime = Field(default_factory=datetime.now, sa_type=DateTime)
    finished_at: Optional[datetime] = Field(default=None, sa_type=DateTime)


class ProjectMeta(SQLModel, table=True):
    """Project-level metadata: `uid`, layout config, snapshot pointers, counters."""

    __tablename__ = "ms_project_meta"

    key: str = Field(primary_key=True)
    value: str = ""


class RemoteLocation(SQLModel, table=True):
    """A project file mirrored on another machine at the same project-relative path."""

    __tablename__ = "ms_locations"
    __table_args__ = (UniqueConstraint("host", "path"),)

    id: Optional[int] = Field(default=None, primary_key=True)
    host: str = Field(index=True)
    path: str = ""
    size: int = 0
    sha256: str = ""
    verified_at: datetime = Field(default_factory=datetime.now, sa_type=DateTime)


class StrataCollection(SQLModel, table=True):
    """Registry entry for a logical collection (dataset, derived role, payload series, or table)."""

    __tablename__ = "ms_collections"
    __table_args__ = (
        UniqueConstraint("name"),
        {"sqlite_autoincrement": True},
    )

    id: Optional[int] = Field(default=None, primary_key=True)
    name: str = Field(index=True)
    domain: str = Field(default="dataset", index=True)  # dataset | payload | table | snapshot
    mode: str = Field(default="strata", index=True)  # strata | ipc | sqlite | sqlite+volumes
    directory: str = ""  # project-relative POSIX folder
    spec_json: str = "{}"
    schema_version: int = 1
    policy_json: str = "{}"
    parent_collection_id: Optional[int] = Field(default=None, foreign_key="ms_collections.id", index=True)
    immutable: bool = False
    next_seq: int = 0
    created_at: datetime = Field(default_factory=datetime.now, sa_type=DateTime)


class CollectionVersion(SQLModel, table=True):
    """One version (generation) of a collection. Each collection has at most one active version."""

    __tablename__ = "ms_collection_versions"
    __table_args__ = (
        Index("ix_ms_collection_versions_col_active", "collection_id", "is_active"),
        {"sqlite_autoincrement": True},
    )

    id: Optional[int] = Field(default=None, primary_key=True)
    collection_id: Optional[int] = Field(default=None, foreign_key="ms_collections.id", index=True)
    parent_id: Optional[int] = Field(default=None, foreign_key="ms_collection_versions.id", index=True)
    step: str = ""
    folder: str = ""
    job_id: str = ""
    is_active: bool = Field(default=False, index=True)
    kept: bool = False
    created_at: datetime = Field(default_factory=datetime.now, sa_type=DateTime)


class StrataContainer(SQLModel, table=True):
    """Unified catalog entry for every Strata container file (sharded datasets, derived collections,
    payload containers, and pending/trash lifecycle states). One row per container file, never per shard."""

    __tablename__ = "ms_containers"
    __table_args__ = (
        Index("ix_ms_containers_col_gen_status", "collection_id", "generation_id", "status"),
        Index("ix_ms_containers_role_gen_status", "role", "generation_id", "status"),
        {"sqlite_autoincrement": True},  # container_id in entity/shard IDs: never reused
    )

    id: Optional[int] = Field(default=None, primary_key=True)
    collection_id: Optional[int] = Field(default=None, foreign_key="ms_collections.id", index=True)
    generation_id: Optional[int] = Field(default=None, foreign_key="ms_collection_versions.id", index=True)
    role: str = Field(default="source", index=True)
    path: str = Field(default="", index=True)
    # pending | writing | ready | sealed | trash
    status: str = Field(default="ready", index=True)
    n_shards: int = 0
    n_records: int = 0
    n_active: int = 0
    n_shards_excluded: int = 0
    n_rows: int = 0
    n_retired: int = 0
    end: int = 0
    raw_bytes: int = 0
    stored_bytes: int = 0
    scopes: str = ""
    summary_json: str = Field(default="", sa_column_kwargs={"server_default": ""})
    role_mask: int = Field(default=0, index=True, sa_column_kwargs={"server_default": "0"})
    location: str = Field(default="", index=True)
    error: str = ""
    created_at: datetime = Field(default_factory=datetime.now, sa_type=DateTime)


class PayloadVolume(SQLModel, table=True):
    """One append-only volume file, `volumes/<id:09d>.vol` (legacy `sqlite+volumes` mode)."""

    __tablename__ = "ms_volumes"
    __table_args__ = {"sqlite_autoincrement": True}

    id: Optional[int] = Field(default=None, primary_key=True)
    series: str = Field(default="", index=True)
    state: str = Field(default="active", index=True)  # active | sealed | trash
    size: int = 0


class PayloadRecord(SQLModel, table=True):
    """Pointer to one stored payload, in a volume or in a Strata container (exactly one is set).

    Volumes mode: `volume_id` -> `ms_volumes.id`, needle at `offset` (`length`, `codec`, `crc32`).
    Strata mode: `container_id` -> `ms_containers.id`, record `row` of shard `shard`."""

    __tablename__ = "ms_payloads"
    __table_args__ = {"sqlite_autoincrement": True}

    id: Optional[int] = Field(default=None, primary_key=True)
    volume_id: Optional[int] = Field(default=None, index=True)
    container_id: Optional[int] = Field(default=None, index=True)
    shard: Optional[int] = None
    row: Optional[int] = None
    offset: Optional[int] = None
    length: Optional[int] = None
    raw_length: int = 0
    codec: Optional[int] = None
    crc32: Optional[int] = None
    kind: str = ""
    part_offset: Optional[int] = None
    part_length: Optional[int] = None


class PayloadDictionary(SQLModel, table=True):
    """A zstd dictionary of one series, `volumes/dicts/<id>.zdict`."""

    __tablename__ = "ms_payload_dicts"
    __table_args__ = {"sqlite_autoincrement": True}

    id: Optional[int] = Field(default=None, primary_key=True)
    series: str = Field(default="", index=True)
    samples: int = 0


# Compatibility aliases
ShardGeneration = CollectionVersion
CatalogFile = StrataContainer

# Modular table groups for on-demand / mode-aware project creation
class StrataRelation(SQLModel, table=True):
    """A declared relation: ``child.child_column`` holds values of ``parent.parent_column``;
    ``on_delete`` is cascade | set_null | restrict (`ms_flow.core.data.relations`)."""

    __tablename__ = "ms_relations"

    child: str = Field(primary_key=True)
    child_column: str = Field(primary_key=True)
    parent: str = Field(primary_key=True, index=True)
    parent_column: str = "id"
    on_delete: str = "cascade"


STRATA_CATALOG_TABLES = (
    ProjectMeta.__table__,
    StrataCollection.__table__,
    CollectionVersion.__table__,
    StrataContainer.__table__,
    ProjectArtifact.__table__,
    RemoteLocation.__table__,
    StrataRelation.__table__,
)
PAYLOAD_TABLES = (
    PayloadVolume.__table__,
    PayloadRecord.__table__,
    PayloadDictionary.__table__,
)
STRATA_PAYLOAD_TABLES = (
    PayloadRecord.__table__,
    PayloadDictionary.__table__,
)
OPTIONAL_ARTIFACT_TABLES = (
    ProjectArtifactCapability.__table__,
    ProjectOperationRun.__table__,
)
OPTIONAL_PROJECT_TABLE_NAMES = {table.name for table in OPTIONAL_ARTIFACT_TABLES}
MS_PROJECT_TABLE_NAMES = {
    table.name
    for table in (*STRATA_CATALOG_TABLES, *PAYLOAD_TABLES, *OPTIONAL_ARTIFACT_TABLES)
}
