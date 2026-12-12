"""How every settings class reads its environment."""

from __future__ import annotations

from typing import Annotated

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

Seconds = Annotated[float, Field(gt=0, allow_inf_nan=False)]


class EnvSettings(BaseSettings):
    """A process setting read from its environment.

    A subclass sets `env_prefix`. That prefix plus the field name is the
    variable `env_var` returns.
    """

    model_config = SettingsConfigDict(
        extra="ignore",
        case_sensitive=False,
        env_ignore_empty=True,
        frozen=True,
    )

    @classmethod
    def env_var(cls, field: str) -> str:
        if field not in cls.model_fields:
            raise KeyError(field)
        return f"{cls.model_config['env_prefix']}{field}"
