"""The wire policy a process reads from its environment."""

from __future__ import annotations

from pydantic_settings import SettingsConfigDict

from agentmesh.contract.wire import UnknownFields
from agentmesh.settings.env import EnvSettings, Seconds


class WireSettings(EnvSettings):
    """The wire settings a process reads from its environment at startup."""

    model_config = SettingsConfigDict(env_prefix="agentmesh_wire_")

    unknown_fields: UnknownFields = UnknownFields.REJECT
    io_timeout: Seconds = 30
    wait_timeout: Seconds = 30
