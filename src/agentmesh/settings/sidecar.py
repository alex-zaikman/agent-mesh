"""Configure the trusted sidecar's queue budgets."""

from __future__ import annotations

from pydantic import Field, PositiveInt
from pydantic_settings import SettingsConfigDict

from agentmesh.contract.protocol import MAX_FRAME_BYTES
from agentmesh.settings.env import EnvSettings, Seconds


class SidecarSettings(EnvSettings):
    """Read per-agent inbox and per-socket queue limits at startup."""

    model_config = SettingsConfigDict(env_prefix="agentmesh_sidecar_")

    inbox_capacity: PositiveInt = 32
    socket_queue_bytes: int = Field(default=MAX_FRAME_BYTES, ge=MAX_FRAME_BYTES)
    startup_timeout: Seconds = 60
    turn_timeout: Seconds = 300
    shutdown_timeout: Seconds = 30
