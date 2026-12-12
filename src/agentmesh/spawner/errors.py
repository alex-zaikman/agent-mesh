"""Public outcomes of mesh and launch lifecycle operations."""

from agentmesh.broker.errors import ServerStopped


class MeshClosed(Exception):
    """The mesh no longer accepts launches."""


class AgentNameInUse(Exception):
    """The name still belongs to a launch."""


class SidecarExited(Exception):
    """The sidecar ended while the broker was available."""


class ShutdownTimeout(TimeoutError):
    """Local work did not settle within the cleanup budget."""


class CleanupUnconfirmed(Exception):
    """The mesh could not prove credential retirement."""


class ServerExited(ServerStopped):
    """The mesh broker stopped unexpectedly."""

    def __init__(self, returncode: int) -> None:
        self.returncode = returncode
        super().__init__(f"mesh broker exited with status {returncode}")
