from __future__ import annotations

from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import DateTime
from sqlmodel import Field, SQLModel


class Project(SQLModel, table=True):
    """Strict representation of the row in the MasterDB."""

    __tablename__ = "projects"

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    name: str
    path: str
    app_id: str = ""  # the app that made it; for a library, the apps it shows up in first
    kind: str = "project"  # or "library": a Strata project other projects read from
    type_id: str = ""  # of a library: what it holds, as its app names it (opaque to ms_flow)
    description: str = ""
    scope: str = "full"
    tags: str = ""
    favorite: bool = False
    created_at: datetime = Field(default_factory=datetime.now, sa_type=DateTime)
    updated_at: datetime = Field(default_factory=datetime.now, sa_type=DateTime)


class ProjectJobIndex(SQLModel, table=True):
    """Lightweight per-project job summary for fast global queries."""

    __tablename__ = "project_job_index"

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    project_id: UUID = Field(index=True)
    job_id: str = Field(index=True, unique=True)
    origin_id: str = ""
    task_type: str = ""
    status: str = Field(default="pending", index=True)
    progress: float = 0.0
    scheduler_reason: str = ""
    created_at: datetime = Field(default_factory=datetime.now, sa_type=DateTime)
    updated_at: datetime = Field(default_factory=datetime.now, sa_type=DateTime, index=True)
