"""The wire policy a process reads from its environment."""

from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict

from agentmesh.contract.wire import UnknownFields


class WireSettings(BaseSettings):
    """The wire settings a process reads from its environment at startup."""

    model_config = SettingsConfigDict(
        env_prefix="agentmesh_wire_",
        extra="ignore",
        case_sensitive=False,
        env_ignore_empty=True,
        frozen=True,
    )

    unknown_fields: UnknownFields = UnknownFields.REJECT
