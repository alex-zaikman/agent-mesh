"""Read customer configuration for the trusted credential journal and adapter."""

from __future__ import annotations

from pydantic import Field, FiniteFloat, SecretStr
from pydantic_settings import SettingsConfigDict

from agentmesh.settings.env import EnvSettings


class CredentialDatabaseSettings(EnvSettings):
    """Read the connection URL when the caller does not supply a database."""

    model_config = SettingsConfigDict(
        env_prefix="agentmesh_credentials_", hide_input_in_errors=True
    )

    database_url: SecretStr = Field(min_length=1)


class OpenShellSettings(EnvSettings):
    """Configure gateway RPC deadlines in seconds."""

    model_config = SettingsConfigDict(env_prefix="agentmesh_openshell_")

    rpc_timeout: FiniteFloat = Field(default=30.0, gt=0)
