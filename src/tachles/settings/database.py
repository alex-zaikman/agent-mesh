"""Read configuration used to open a database engine."""

from __future__ import annotations

from pydantic import Field, SecretStr
from pydantic_settings import SettingsConfigDict

from tachles.settings.env import EnvSettings


class DatabaseSettings(EnvSettings):
    """Read the connection URL when startup does not supply a database."""

    model_config = SettingsConfigDict(env_prefix="tachles_", hide_input_in_errors=True)

    database_url: SecretStr = Field(min_length=1)
