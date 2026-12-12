"""Run sidecars with broker grants and drive their Unix wire boundary."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Callable, Iterator
from contextlib import (
    AbstractAsyncContextManager,
    AbstractContextManager,
    asynccontextmanager,
    contextmanager,
    suppress,
)
from pathlib import Path
from socket import MSG_PEEK
from tempfile import TemporaryDirectory

from agentmesh.broker.directory import Credential, Directory
from agentmesh.broker.server import RunningServer
from agentmesh.bus.client import Connection, connect
from agentmesh.contract.envelope import MAX_ENVELOPE_BYTES, Envelope, encode_envelope
from agentmesh.contract.protocol import (
    FRAME_END,
    MAX_FRAME_BYTES,
    Failure,
    FailureCode,
    Request,
    Response,
    decode_response,
    encode_frame,
)
from agentmesh.contract.spawn import SpawnContract
from agentmesh.sidecar.generation import RuntimeFactory
from agentmesh.sidecar.notices import Notice
from agentmesh.sidecar.service import serve, serve_supervised
from agentmesh.sidecar.supervisor import Supervisor
from tests.toolkit.messages import a_failure, a_wait, an_envelope, sized
from tests.toolkit.processes import HUNG_TEST_GUARD, pause_stream_reads


def large_delivery(subject: str) -> Envelope:
    """Build a delivery large enough to stall a paused Unix reader."""
    return sized(MAX_ENVELOPE_BYTES, an_envelope, encode_envelope).model_copy(
        update={"target": subject}
    )


def pending_failure(request_id: int) -> Failure:
    return a_failure(
        id=request_id,
        code=FailureCode.INVALID_REQUEST,
        detail="a wait is already pending",
    )


class Sidecars:
    """Issue contract-derived credentials on the test's real server."""

    def __init__(self, server: RunningServer) -> None:
        self._server = server
        self._directory = Directory(server)

    async def _issue(self, contract: SpawnContract) -> Credential:
        return await self._directory.issue(contract, wait=HUNG_TEST_GUARD)

    @asynccontextmanager
    async def serve(self, contract: SpawnContract) -> AsyncGenerator[Path]:
        """Run one sidecar and yield its socket path when ready."""
        credential = await self._issue(contract)
        with socket_path() as path:
            async with serve(
                contract,
                path,
                self._server.url,
                user=credential.user,
                password=credential.password,
                inbox_prefix=credential.inbox_prefix,
            ):
                yield path

    @asynccontextmanager
    async def supervise(
        self,
        contract: SpawnContract,
        path: Path,
        factory: RuntimeFactory,
        *,
        on_notice: Callable[[Notice], None] | None = None,
    ) -> AsyncGenerator[Supervisor]:
        """Run a supervised sidecar with contract-derived grants."""
        credential = await self._issue(contract)
        async with serve_supervised(
            contract,
            path,
            self._server.url,
            factory,
            on_notice=on_notice,
            user=credential.user,
            password=credential.password,
            inbox_prefix=credential.inbox_prefix,
        ) as control:
            yield control

    async def observer(
        self, *, publish: tuple[str, ...], subscribe: tuple[str, ...] = ()
    ) -> AbstractAsyncContextManager[Connection]:
        """Prepare a broker participant with only the test's needed grants."""
        credential = await self._issue(
            SpawnContract("observer", can_talk_to=publish, listen_to=subscribe)
        )
        return connect(
            self._server.url,
            user=credential.user,
            password=credential.password,
            inbox_prefix=credential.inbox_prefix,
        )


class WirePeer:
    """Read and write the real sidecar's Unix wire protocol."""

    def __init__(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.reader = reader
        self.writer = writer

    async def send(self, *requests: Request) -> None:
        """Submit frames in request order."""
        await self.raw(b"".join(map(encode_frame, requests)))

    async def start_wait(self, timeout: float | None = None) -> None:
        """Confirm intake by observing rejection of a concurrent wait."""
        await self.send(a_wait(timeout=timeout), a_wait(id=2))
        assert await self.reply() == pending_failure(2)

    async def raw(self, data: bytes) -> None:
        """Submit bytes without validation."""
        self.writer.write(data)
        await self.writer.drain()

    async def reply(self) -> Response:
        """Read and validate one complete response."""
        return decode_response(await self.reader.readuntil(FRAME_END))

    def has_eof(self) -> bool:
        """Observe closure without waiting for the asyncio reader callback."""
        socket = self.writer.get_extra_info("socket")
        with socket.dup() as peer:
            peer.setblocking(False)
            try:
                return peer.recv(1, MSG_PEEK) == b""
            except BlockingIOError:
                return False

    def pause_reads(self) -> AbstractContextManager[asyncio.Event]:
        """Pause incoming reads and observe the first unread bytes."""
        socket = self.writer.get_extra_info("socket")
        return pause_stream_reads(self.writer.transport, socket.fileno())


@asynccontextmanager
async def wire_peer(path: Path) -> AsyncGenerator[WirePeer]:
    """Connect a raw Unix peer and release its link on exit."""
    reader, writer = await asyncio.open_unix_connection(path, limit=MAX_FRAME_BYTES)
    try:
        yield WirePeer(reader, writer)
    finally:
        writer.transport.abort()
        with suppress(OSError):
            await writer.wait_closed()


@contextmanager
def socket_path() -> Iterator[Path]:
    """Allocate a private path within the platform's Unix socket length limit."""
    with TemporaryDirectory(prefix="mesh-") as directory:
        yield Path(directory) / "sidecar.sock"
