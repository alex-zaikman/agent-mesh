"""Route mesh events to independently filtered local and export handlers."""

import logging

from agentmesh.logs.events import MeshLogs

_MESH = logging.getLogger(__name__.partition(".")[0])
_EXPORT = f"{_MESH.name}.otlp"


def attach_exporter(handler: logging.Handler, level: int) -> None:
    handler.name = _EXPORT
    handler.setLevel(level)
    handler.addFilter(MeshLogs(_MESH.name))
    _MESH.addHandler(handler)
    refresh_level()


def refresh_level() -> None:
    """Let both destinations see their requested records in either startup order."""
    handler = logging.getHandlerByName(_EXPORT)
    if handler is not None and handler in _MESH.handlers:
        level = min(logging.getLogger().level, handler.level)
        # NOTSET on a child would inherit the root's threshold.
        _MESH.setLevel(level or logging.NOTSET + 1)
