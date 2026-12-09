"""The log level and formatter a process reads from its environment."""

from __future__ import annotations

from enum import StrEnum

from pydantic_settings import BaseSettings, SettingsConfigDict


class LogLevel(StrEnum):
    """A level the root logger can run at."""

    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


class LogFormat(StrEnum):
    """How a log record is written."""

    JSON = "json"
    TEXT = "text"


class LogSettings(BaseSettings):
    """The logging settings a process reads from its environment at startup."""

    model_config = SettingsConfigDict(
        env_prefix="agentmesh_log_",
        extra="ignore",
        case_sensitive=False,
        env_ignore_empty=True,
        frozen=True,
    )

    level: LogLevel = LogLevel.WARNING
    format: LogFormat = LogFormat.JSON
