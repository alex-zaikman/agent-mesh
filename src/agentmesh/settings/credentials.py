"""Read customer configuration for the OpenShell credential adapter."""

from __future__ import annotations

from pydantic import Field, FiniteFloat
from pydantic_settings import SettingsConfigDict

from agentmesh.settings.env import EnvSettings


class OpenShellSettings(EnvSettings):
    """Configure gateway RPC deadlines in seconds."""

    model_config = SettingsConfigDict(env_prefix="agentmesh_openshell_")

    rpc_timeout: FiniteFloat = Field(default=30.0, gt=0)
