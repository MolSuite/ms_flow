"""Main MolSuite package.

Recommended path:
- `ms_flow.api` for the normal public API

Specialised surfaces:
- `ms_flow.engine` for the engine without a project
- `ms_flow.query` for query helpers
- `ms_flow.core.*` for internal/advanced extensions
"""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ms_flow.api import AppRuntime, Workspace
    from ms_flow.engine import chain, cleanup, job, report, task
    from ms_flow.runtime import BaseRuntime
    from ms_flow.selection import MultipleResultsFound, NoResultFound, Selection
    from ms_flow.sinks import file_sink, graph_sink, table_sink

# Loaded on first use: a worker process that only runs chunks must not pay for the whole API.
_LAZY = {
    "AppRuntime": "ms_flow.api",
    "Workspace": "ms_flow.api",
    "BaseRuntime": "ms_flow.runtime",
    "MultipleResultsFound": "ms_flow.selection",
    "NoResultFound": "ms_flow.selection",
    "Selection": "ms_flow.selection",
    "chain": "ms_flow.engine",
    "cleanup": "ms_flow.engine",
    "job": "ms_flow.engine",
    "report": "ms_flow.engine",
    "task": "ms_flow.engine",
    "file_sink": "ms_flow.sinks",
    "graph_sink": "ms_flow.sinks",
    "table_sink": "ms_flow.sinks",
    "Collection": "ms_flow.strata",
    "CollectionStore": "ms_flow.strata",
    "RecordRange": "ms_flow.strata",
    "RecordRanges": "ms_flow.strata",
    "TableSnapshot": "ms_flow.strata",
    "configure_strata": "ms_flow.api",
    "pack_entity_id": "ms_flow.strata",
    "unpack_entity_id": "ms_flow.strata",
    "is_entity_id": "ms_flow.strata",
}


def __getattr__(name: str):
    if name not in _LAZY:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    from importlib import import_module

    value = globals()[name] = getattr(import_module(_LAZY[name]), name)
    return value


__all__ = [
    "AppRuntime",
    "BaseRuntime",
    "MultipleResultsFound",
    "NoResultFound",
    "Selection",
    "Workspace",
    "chain",
    "cleanup",
    "file_sink",
    "graph_sink",
    "job",
    "report",
    "table_sink",
    "Collection",
    "CollectionStore",
    "RecordRange",
    "RecordRanges",
    "TableSnapshot",
    "configure_strata",
    "is_entity_id",
    "pack_entity_id",
    "task",
    "unpack_entity_id",
]
