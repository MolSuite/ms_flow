from __future__ import annotations

from typing import TYPE_CHECKING


if TYPE_CHECKING:
    from ms_flow.core.database import ProjectStore
    from ms_flow.core.project.context import ProjectContext
    from ms_flow.main import Workspace


class WorkspaceAdvancedAccess:
    """
    Explicit door to the active project's store.

    The happy path should use `ms_flow.api`.
    If explicit typing/imports are needed, the advanced public surface lives in
    `ms_flow.advanced.WorkspaceAdvancedAccess`.
    """

    def __init__(self, workspace: "Workspace"):
        self._workspace = workspace

    @property
    def active_context(self) -> "ProjectContext | None":
        return self._workspace.active_context

    @property
    def project_store(self) -> "ProjectStore":
        self._workspace._require_runtime()
        store = self._workspace.project_store
        if store is None:
            raise RuntimeError("ProjectStore is not initialised. Activate a project first.")
        return store


__all__ = ["WorkspaceAdvancedAccess"]
