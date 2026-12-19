"""The log level and formatter a process reads from its environment."""

from __future__ import annotations

import logging
from enum import StrEnum
from typing import Annotated

from pydantic import BeforeValidator
from pydantic_settings import SettingsConfigDict

from agentmesh.settings.env import EnvSettings


class LogFormat(StrEnum):
    """How a log record is written."""

    JSON = "json"
    TEXT = "text"


def _known_level(value: object) -> int:
    # Pydantic reports ValueError as a validation error and lets TypeError escape.
    if isinstance(value, bool) or not isinstance(value, int | str):
        raise ValueError("a log level is a name or a number")  # noqa: TRY004
    names = logging.getLevelNamesMapping()
    if isinstance(value, str):
        try:
            return names[value]
        except KeyError:
            raise ValueError(f"unknown log level: {value!r}") from None
    if logging.getLevelName(value) not in names:
        raise ValueError(f"unknown log level: {value}")
    return value


_Level = Annotated[int, BeforeValidator(_known_level)]


class LogSettings(EnvSettings):
    """The logging settings a process reads from its environment at startup."""

    model_config = SettingsConfigDict(env_prefix="agentmesh_log_")

    level: _Level = logging.WARNING
    otlp_level: _Level = logging.INFO
    format: LogFormat = LogFormat.JSON
