"""Own single-use admission and request accounting for sandbox transports."""

from abc import ABC, abstractmethod
from asyncio import StreamWriter
from collections.abc import Sequence
from uuid import uuid4

from agentmesh.contract.relay import Exchanges, Setup, Start, record
from agentmesh.runtimes.sandbox import SandboxError


def checked_argv(argv: Sequence[str]) -> tuple[str, ...]:
    """Validate the complete setup frame before allocating a sandbox."""
    setup = Setup(argv=tuple(argv), challenge=uuid4())
    record(setup)
    return setup.argv


class RelaySession(ABC):
    def __init__(self) -> None:
        self._work: Start | None = None
        self._started = False
        self.exchanges = Exchanges()

    @abstractmethod
    def _available(self) -> bool: ...

    def can_start(self) -> bool:
        return self._work is None and self._available()

    def start(self, work: Start) -> None:
        if not self.can_start():
            raise SandboxError("relay unavailable")
        self._work = work

    def _begin(self) -> Start:
        if self._work is None or self._started:
            raise SandboxError("missing or reused admission")
        self._started = True
        return self._work

    async def _forward(self, data: bytes, writer: StreamWriter) -> None:
        self.exchanges.received(data)
        writer.write(data)
        await writer.drain()
