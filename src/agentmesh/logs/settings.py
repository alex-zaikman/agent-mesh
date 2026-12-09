"""Read the log level and formatter from the environment and apply them."""

from __future__ import annotations

import logging.config
from enum import StrEnum
from typing import Any

from pydantic_settings import BaseSettings, SettingsConfigDict
from pythonjsonlogger.json import JsonFormatter

# Stop at seconds so a line stays short enough to scan.
TIME_FORMAT = "%Y-%m-%dT%H:%M:%S"
LINE_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"
JSON_FIELDS = {"asctime": "time", "levelname": "level", "name": "logger"}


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
        extra="ignore", case_sensitive=False, env_ignore_empty=True, frozen=True
    )

    agentmesh_log_level: LogLevel = LogLevel.WARNING
    agentmesh_log_format: LogFormat = LogFormat.JSON


def configure(settings: LogSettings | None = None) -> None:
    """Point the root logger at stderr using `settings`.

    Omitting `settings` reads the environment. Loggers created earlier keep
    emitting, and calling this again replaces the root handler.
    """
    chosen = LogSettings() if settings is None else settings
    logging.config.dictConfig(
        {
            "version": 1,
            # Leave loggers that imports already created able to emit.
            "disable_existing_loggers": False,
            "formatters": {"chosen": _formatter(chosen.agentmesh_log_format)},
            "handlers": {
                "stderr": {
                    "class": "logging.StreamHandler",
                    "formatter": "chosen",
                    "stream": "ext://sys.stderr",
                }
            },
            "root": {
                "level": chosen.agentmesh_log_level.value,
                "handlers": ["stderr"],
            },
        }
    )


def _formatter(style: LogFormat) -> dict[str, Any]:
    match style:
        case LogFormat.JSON:
            return {
                "()": JsonFormatter,
                "fmt": LINE_FORMAT,
                "datefmt": TIME_FORMAT,
                "rename_fields": JSON_FIELDS,
                "json_ensure_ascii": False,
            }
        case LogFormat.TEXT:
            return {"format": LINE_FORMAT, "datefmt": TIME_FORMAT}
