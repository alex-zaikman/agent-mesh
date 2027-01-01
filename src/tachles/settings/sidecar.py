"""Configure the trusted sidecar's queue budgets and delivery deadlines."""

from __future__ import annotations

from pydantic import Field, PositiveInt, field_validator
from pydantic_settings import SettingsConfigDict

from tachles.contract.protocol import MAX_FRAME_BYTES
from tachles.contract.subjects import AGENT_PREFIX, name_token
from tachles.settings.env import EnvSettings, Seconds


class SidecarSettings(EnvSettings):
    """Read per-agent inbox and per-socket queue limits at startup."""

    model_config = SettingsConfigDict(env_prefix="tachles_sidecar_")

    state_handles: PositiveInt = 8
    state_mesh_handles: PositiveInt = 64
    state_spool_bytes: PositiveInt = 256 << 20
    state_mesh_spool_bytes: PositiveInt = 1 << 30
    state_idle_timeout: Seconds = 60
    inbox_capacity: PositiveInt = 32
    socket_queue_bytes: int = Field(default=MAX_FRAME_BYTES, ge=MAX_FRAME_BYTES)
    startup_timeout: Seconds = 60
    turn_timeout: Seconds = 300
    # For meshes where every turn answers, such as request and reply teams.
    # Elsewhere an agent may answer a delivery from a later turn.
    reply_required: bool = False
    shutdown_timeout: Seconds = 30
    ack_wait: Seconds = 30
    max_deliver: PositiveInt = 5
    retry_delays: tuple[Seconds, ...] = Field(default=(1, 5, 30, 60), min_length=1)
    # One frame leaves space for broker headers on a maximum envelope.
    stream_max_bytes: int = Field(default=1 << 30, ge=MAX_FRAME_BYTES)
    durable_roots: tuple[str, ...] = (AGENT_PREFIX,)

    @field_validator("durable_roots")
    @classmethod
    def _roots(cls, roots: tuple[str, ...]) -> tuple[str, ...]:
        if len(set(roots)) != len(roots) or AGENT_PREFIX not in roots:
            raise ValueError(f"expected unique roots including {AGENT_PREFIX}")
        return tuple(name_token(root) for root in roots)

    @property
    def heartbeat_interval(self) -> float:
        return self.ack_wait / 3
