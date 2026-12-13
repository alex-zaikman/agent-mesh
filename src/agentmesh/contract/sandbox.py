"""Identify one trusted allocation independently of its runtime or grant."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field

POLL_SECONDS = 0.2
GATEWAY_ERROR_DOMAIN = "openshell.nvidia.com"


class SandboxIdentity(BaseModel):
    """Identify a sandbox allocated by the trusted runtime."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    workspace: str = Field(min_length=1)
    name: str = Field(min_length=1)
    id: str = Field(min_length=1)

    def matches(self, workspace: str, name: str, sandbox_id: str) -> bool:
        return (self.workspace, self.name, self.id) == (workspace, name, sandbox_id)
