"""Exercise both logging startup orders in a fresh process."""

import json
import logging
import sys

from agentmesh.logs.configure import configure
from agentmesh.logs.events import ExportEvent
from agentmesh.spawner.telemetry import configure_telemetry
from agentmesh.telemetry import context, names
from tests.toolkit.otlp import Receiver, host_process, receiver

LOCAL_ONLY = "local only"
PRIVATE = "private-extra-field"


def capture(first: str) -> tuple[list[dict[str, str | int]], Receiver]:
    with receiver() as peer:
        result = host_process(__name__, first, peer.url)
    lines = [
        entry
        for entry in map(json.loads, result.stderr.splitlines())
        if entry["logger"] == names.SCOPE
    ]
    return lines, peer


def emit() -> None:
    log = logging.getLogger(names.SCOPE)
    log.debug(ExportEvent.MESH_OPENING)
    log.info(ExportEvent.MESH_OPENED)
    log.warning(ExportEvent.LAUNCH_FAILED, extra={"attempt": 2, "payload": PRIVATE})
    log.warning(LOCAL_ONLY)


if __name__ == "__main__":
    local_first = sys.argv[1] == "local"
    if local_first:
        configure()
    configure_telemetry(service_name="test-host")
    if not local_first:
        configure()
    with context.operation(names.LAUNCH):
        emit()
