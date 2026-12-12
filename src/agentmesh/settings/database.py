"""Read configuration used to open a database engine."""

from __future__ import annotations

from pydantic import AliasChoices, Field, SecretStr
from pydantic_settings import SettingsConfigDict

from agentmesh.settings.env import EnvSettings


class DatabaseSettings(EnvSettings):
    """Read the connection URL when startup does not supply a database."""

    model_config = SettingsConfigDict(
        env_prefix="agentmesh_", hide_input_in_errors=True, validate_by_name=True
    )

    database_url: SecretStr = Field(
        min_length=1,
        validation_alias=AliasChoices(
            "agentmesh_database_url", "agentmesh_credentials_database_url"
        ),
    )
