"""Recommended public surface: the facade, projects, settings, and the names to write a job.

The engine itself (`Engine`, executors, `Flow`) is `ms_flow.engine`.
"""

from ms_flow.core.apps import AppManifest, AppRegistry
from ms_flow.core.app_settings import AppSettingSpec
from ms_flow.core.configuration import ConfigurationEntry, PydanticConfiguration
from ms_flow.artifacts import ArtifactRegistry
from ms_flow.core.data import FileArtifact, FileInputSpec, ProjectOutputDirSpec
from ms_flow.engine import JobSnapshot, job, report, task
from ms_flow.main import Workspace
from ms_flow.core.project.catalog import (
    AppProjectCatalog,
    ProjectCatalog,
    ProjectCatalogBackend,
    ProjectCatalogEditor,
    ProjectLauncher,
)
from ms_flow.core.project.resources import (
    ProjectResource,
    ProjectResourceContract,
    ProjectResourceSpec,
)
from ms_flow.runtime import AppRuntime
from ms_flow.sinks import file_sink, graph_sink, table_sink
from ms_flow.core.database import (
    LayoutMismatch, ProjectStore, ensure_project_tables, register_lazy_tables, resolve_project_store,
)
from ms_flow.core.database.project_models import CollectionVersion, StrataCollection, StrataContainer
from ms_flow.specs import (
    inline_items,
    project_file,
    project_file_out,
    project_query,
    project_table,
    project_table_out,
)

_STRATA_EXPORTS = {
    "IdSet", "RecordRange", "RecordRanges",
    "STORAGE_MODES", "StorageMode", "Table", "active_role_overrides", "configure_strata",
    "format_entity_id", "is_entity_id", "pack_entity_id", "read_entity_set", "read_entity_set_bits", "set_role_overrides",
    "strata", "unpack_entity_id", "write_entity_set",
}


def __getattr__(name):
    if name not in _STRATA_EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    from ms_flow import strata

    value = strata if name == "strata" else getattr(strata, "configure_project" if name == "configure_strata" else name)
    globals()[name] = value
    return value


__all__ = [
    "AppManifest",
    "AppProjectCatalog",
    "AppRegistry",
    "AppRuntime",
    "AppSettingSpec",
    "ArtifactRegistry",
    "CollectionVersion",
    "ConfigurationEntry",
    "FileArtifact",
    "FileInputSpec",
    "IdSet",
    "JobSnapshot",
    "LayoutMismatch",
    "ProjectCatalog",
    "ProjectCatalogBackend",
    "ProjectCatalogEditor",
    "ProjectLauncher",
    "ProjectOutputDirSpec",
    "ProjectResource",
    "ProjectResourceContract",
    "ProjectResourceSpec",
    "ProjectStore",
    "PydanticConfiguration",
    "RecordRange",
    "RecordRanges",
    "STORAGE_MODES",
    "StorageMode",
    "StrataCollection",
    "StrataContainer",
    "Table",
    "Workspace",
    "active_role_overrides",
    "configure_strata",
    "ensure_project_tables",
    "file_sink",
    "format_entity_id",
    "graph_sink",
    "inline_items",
    "is_entity_id",
    "job",
    "pack_entity_id",
    "project_file",
    "project_file_out",
    "project_query",
    "project_table",
    "project_table_out",
    "read_entity_set",
    "read_entity_set_bits",
    "register_lazy_tables",
    "report",
    "resolve_project_store",
    "set_role_overrides",
    "strata",
    "table_sink",
    "task",
    "unpack_entity_id",
    "write_entity_set",
]
