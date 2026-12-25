from __future__ import annotations

import os
import threading
from typing import Optional
from uuid import UUID

from ms_flow._api_impl import (
    WorkspaceAdvancedAccess,
    WorkspaceJobApiMixin,
    WorkspaceProjectRuntimeMixin,
)
from ms_flow.artifacts import ArtifactRegistry
from ms_flow.core.app_settings import coerce_app_setting_specs
from ms_flow.core.data.held import ram
from ms_flow.core.data.shard import ZSTD_ENV
from ms_flow.core.database import MasterDB, ProjectStore
from ms_flow.core.project import ProjectResourceContract
from ms_flow.core.project import ProjectRuntimeState
from ms_flow.core.project.context import ProjectContext
from ms_flow.core.project.resources import coerce_project_resource_specs
from ms_flow.core.project.manager import ProjectManager
from ms_flow.core.settings.manager import SettingsManager
from ms_flow.logger import LoggingManager


class Workspace(WorkspaceJobApiMixin, WorkspaceProjectRuntimeMixin):
    """
    Main core facade.

    - Lightweight global bootstrap.
    - Per-process persistent runtime.
    - Swappable active project.
    """

    def __init__(
        self,
        *,
        app_id: str,
        host_namespace: str | None = None,
        project_resources=None,
        app_settings=None,
        engine_host: str | None = None,
        read_host: str | None = None,
    ):
        """`engine_host` is where the engine runs: `inline` (threads of this process) or `process`
        (a child process of this one, see `ms_flow._api_impl.engine_host`; POSIX only). By default
        `MSFLOW_ENGINE_HOST` says, and without it, `inline`: `process` asks the app's jobs to travel
        by name (see `Workspace.submit`).

        `read_host` is where `Workspace.read` runs: `engine` (where the engine does) or `process` (a
        child process that only reads; POSIX only). By default `MSFLOW_READ_HOST` says, and without
        it, `engine`."""
        self.app_id = str(app_id).strip()
        if not self.app_id:
            raise ValueError("Workspace requires a non-empty app_id.")
        self.host_namespace = str(host_namespace or "").strip() or self.app_id
        self.settings_manager = SettingsManager()
        legacy_specs = coerce_app_setting_specs(app_settings)
        if legacy_specs:
            self.settings_manager.register_app_settings(self.app_id, legacy_specs)
        logging_cfg = self.settings_manager.settings.logging
        self.logging_manager = LoggingManager(
            global_log_dir=self.settings_manager.settings.projects_db.parent / "logs",
            max_bytes=logging_cfg.max_file_size_mb * 1024 * 1024,
            backup_count=logging_cfg.backup_count,
            retention_days=logging_cfg.retention_days,
            queue_size=logging_cfg.queue_size,
            app_level=logging_cfg.app_level,
            executor_level=logging_cfg.executor_level,
            project_level=logging_cfg.project_level,
            console_level=logging_cfg.console_level,
            root_namespace=self.host_namespace,
        )
        self.logging_manager.start()
        self.app_logger = self.logging_manager.get_app_logger("core")

        self._master_db_path = self.settings_manager.settings.projects_db

        self.master_db = MasterDB(self._master_db_path)
        self.project_manager = ProjectManager(self.master_db, app_id_filter=self.app_id)
        if self.settings_manager.settings.general.prune_missing_projects:
            pruned = self.project_manager.repository.delete_missing_projects()
            if pruned:
                self.app_logger.info("Pruned %d registry entries with missing project folders.", pruned)
        self._project_resource_contract = ProjectResourceContract(
            app_id=self.app_id,
            specs=coerce_project_resource_specs(project_resources),
        )

        from ms_flow._api_impl.job_api import warn_login_node
        from ms_flow.engine.tokens import physical_memory_mb

        warn_login_node(self.app_logger)
        ram.share_of_machine(physical_memory_mb())
        # the engine's process and the workers of this machine inherit it
        os.environ.setdefault(ZSTD_ENV, str(self.settings_manager.settings.general.zstd_level))
        self._runtime_state = ProjectRuntimeState()
        self._engine = self._flow = None  # see `Workspace.engine` and `Workspace.submit`
        self._host = engine_host or os.environ.get("MSFLOW_ENGINE_HOST") or "inline"
        if self._host not in ("process", "inline"):
            raise ValueError(f"engine_host is `process` or `inline`, not `{self._host}`")
        if self._host == "process" and os.name != "posix":
            raise ValueError("engine_host `process` needs a POSIX system (its pipe is a socketpair)")
        self._read_host = read_host or os.environ.get("MSFLOW_READ_HOST") or "engine"
        if self._read_host not in ("process", "engine"):
            raise ValueError(f"read_host is `process` or `engine`, not `{self._read_host}`")
        if self._read_host == "process" and os.name != "posix":
            raise ValueError("read_host `process` needs a POSIX system (its pipe is a socketpair)")
        self._reader, self._reading = None, threading.Lock()  # see `Workspace.read`
        # what the engine's process builds its Workspace with
        self._init = {"app_id": self.app_id, "host_namespace": self.host_namespace,
                      "project_resources": project_resources, "app_settings": app_settings}
        self._hosting, self._warming = threading.Lock(), None  # see `_activate_context`
        # see `Workspace.activate`: who put the pool of this machine aside, who is starting, one at a time
        self._aside, self._starting, self._activation = None, set(), threading.Lock()
        self.project_logger = None
        self._advanced = WorkspaceAdvancedAccess(self)

    def app_setting_specs(self):
        return self.settings_manager.app_setting_specs(self.app_id)

    def get_app_setting(self, key: str):
        return self.settings_manager.get_app_setting(self.app_id, key)

    def update_app_setting(self, key: str, value, *, save_global_too: bool = False) -> None:
        self.settings_manager.update_app_setting(
            self.app_id,
            key,
            value,
            save_global_too=save_global_too,
        )

    @property
    def project_db(self) -> ProjectStore | None:
        runtime = self._runtime_state.active_project
        return runtime.project_db if runtime is not None else None

    @property
    def project_store(self) -> ProjectStore | None:
        runtime = self._runtime_state.active_project
        return runtime.project_store if runtime is not None else None

    @property
    def active_context(self) -> Optional[ProjectContext]:
        runtime = self._runtime_state.active_project
        return runtime.context if runtime is not None else None

    @property
    def project_logger(self):
        runtime = self._runtime_state.active_project
        return runtime.project_logger if runtime is not None else None

    @project_logger.setter
    def project_logger(self, value):
        runtime = self._runtime_state.active_project
        if runtime is not None:
            runtime.project_logger = value

    @property
    def advanced(self) -> WorkspaceAdvancedAccess:
        """Explicit access to advanced surfaces outside the public happy path."""
        return self._advanced

    @property
    def artifacts(self) -> ArtifactRegistry:
        if self.project_db is None:
            raise RuntimeError("There is no active project to access the artifact registry.")
        return ArtifactRegistry(self.project_db, app_id=self.app_id)

    @staticmethod
    def _normalize_id(project_id: str | UUID) -> UUID:
        try:
            return UUID(str(project_id))
        except ValueError as exc:
            raise ValueError("Invalid project id.") from exc

    def _validate_project_access(self, project_id: str | UUID):
        project = self.project_manager.get_project_by_id_global(project_id)
        project_app_id = (project.app_id or "").strip()
        if project_app_id != self.app_id:
            raise ValueError(
                f"Project '{project.name}' belongs to app_id='{project_app_id or '<empty>'}' "
                f"and cannot be activated from app '{self.app_id}'."
            )
        return project


if __name__ == "__main__":
    ms = Workspace(app_id="molsuite")
    print(ms)
