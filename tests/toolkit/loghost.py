"""Exercise both logging startup orders in a fresh process."""

import logging
import sys

from agentmesh.logs.configure import configure
from agentmesh.logs.events import ExportEvent
from agentmesh.spawner.telemetry import configure_telemetry
from agentmesh.telemetry import names


def emit() -> None:
    log = logging.getLogger(names.SCOPE)
    log.debug(ExportEvent.MESH_OPENING)
    log.info(ExportEvent.MESH_OPENED)
    log.warning(ExportEvent.LAUNCH_FAILED)
    log.warning("local only")


if __name__ == "__main__":
    local_first = sys.argv[1] == "local"
    if local_first:
        configure()
    configure_telemetry(service_name="test-host")
    if not local_first:
        configure()
    emit()
