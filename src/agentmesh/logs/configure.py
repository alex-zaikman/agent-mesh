"""Apply the log settings to the root logger."""

from __future__ import annotations

import logging

from pythonjsonlogger.json import JsonFormatter

from agentmesh.contract.trace import TRACE_ID_FIELD
from agentmesh.logs.context import SPAN_ID_FIELD, ContextFilter
from agentmesh.logs.events import ExportField
from agentmesh.logs.routing import refresh_level
from agentmesh.settings.logs import LogFormat, LogSettings

# Stop at seconds so a line stays short enough to scan.
TIME_FORMAT = "%Y-%m-%dT%H:%M:%S"
LINE_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"
JSON_FIELDS = {"asctime": "time", "levelname": "level", "name": "logger"}


def configure(settings: LogSettings | None = None) -> None:
    """Point the root logger at stderr using `settings`.

    Omitting `settings` reads the environment. Loggers created earlier keep
    emitting, and calling this again replaces the root handler.
    """
    chosen = LogSettings() if settings is None else settings
    stderr = logging.StreamHandler()
    stderr.setLevel(chosen.level)
    stderr.setFormatter(_formatter(chosen.format))
    stderr.addFilter(ContextFilter())
    logging.basicConfig(level=chosen.level, handlers=[stderr], force=True)
    refresh_level()


def _formatter(style: LogFormat) -> logging.Formatter:
    match style:
        case LogFormat.JSON:
            return JsonFormatter(
                fmt=LINE_FORMAT,
                datefmt=TIME_FORMAT,
                rename_fields=JSON_FIELDS,
                json_ensure_ascii=False,
            )
        case LogFormat.TEXT:
            return ContextFormatter(fmt=LINE_FORMAT, datefmt=TIME_FORMAT)


class ContextFormatter(logging.Formatter):
    """Append present identifiers to text logs."""

    def format(self, record: logging.LogRecord) -> str:
        line = super().format(record)
        fields = (
            TRACE_ID_FIELD,
            SPAN_ID_FIELD,
            ExportField.MESSAGE_ID.value,
            ExportField.OPERATION_ID.value,
            "mesh_id",
            ExportField.LAUNCH_ID.value,
            "agent_name",
        )
        suffix = "".join(
            f" {field}={record.__dict__[field]}"
            for field in fields
            if field in record.__dict__
        )
        return line + suffix
