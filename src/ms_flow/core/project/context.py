from datetime import datetime
from pathlib import Path
from uuid import UUID, uuid4

from pydantic import AliasChoices, BaseModel, Field

from ms_flow.core.settings.manager import Settings


class ProjectContext(BaseModel):
    name: str
    path: Path
    app_id: str = ""
    scope: str = "full"
    settings: Settings
    id: UUID = Field(default_factory=uuid4)
    description: str = ""
    created_at: datetime = Field(default_factory=datetime.now)
    updated_at: datetime = Field(
        default_factory=datetime.now,
        validation_alias=AliasChoices("updated_at", "update_at"),
    )
