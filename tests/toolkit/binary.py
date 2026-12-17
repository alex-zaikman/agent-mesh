"""Development server location."""

from agentmesh.broker.installer import BINARY_NAME, VERSION, install
from tests.paths import TOOLS_DIR

NATS_SERVER = TOOLS_DIR / f"{BINARY_NAME}-v{VERSION}" / BINARY_NAME

if __name__ == "__main__":
    install(NATS_SERVER)
