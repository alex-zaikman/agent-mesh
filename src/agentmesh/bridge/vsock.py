"""One boot, one host connection, one unprivileged command."""

from __future__ import annotations

import asyncio
import os
import socket
import sys
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path

from agentmesh.bridge.relay import TRANSPORT_ERRORS, run
from agentmesh.contract.protocol import MAX_FRAME_BYTES
from agentmesh.contract.relay import VSOCK_PORT, RelayExit, packet, terminal


@contextmanager
def agent_listener(uid: int) -> Generator[tuple[socket.socket, str]]:
    directory = Path("/run/mesh")
    directory.mkdir(mode=0o710)
    os.chown(directory, 0, uid)
    path = str(directory / "bridge")
    with socket.socket(socket.AF_UNIX) as listener:
        listener.bind(path)
        os.chown(path, 0, uid)
        os.chmod(path, 0o660)
        listener.listen(1)
        listener.setblocking(False)
        yield listener, path


@asynccontextmanager
async def host_connection() -> AsyncGenerator[
    tuple[asyncio.StreamReader, asyncio.StreamWriter]
]:
    link = socket.socket(socket.AF_VSOCK, socket.SOCK_STREAM)  # pyrefly: ignore[missing-attribute]
    try:
        link.connect((socket.VMADDR_CID_HOST, VSOCK_PORT))  # pyrefly: ignore[missing-attribute]
        source, host = await asyncio.open_connection(sock=link, limit=MAX_FRAME_BYTES)
    except BaseException:
        link.close()
        raise
    try:
        yield source, host
    finally:
        host.close()
        await host.wait_closed()


async def serve(uid: int) -> None:
    async with host_connection() as (source, host):

        async def emit(data: bytes) -> None:
            host.write(packet(data))
            await host.drain()

        try:
            with agent_listener(uid) as (listener, path):
                status = await run(listener, path, source, emit, uid)
        except TRANSPORT_ERRORS:
            status = RelayExit.TRANSPORT
        host.write(terminal(status))
        await host.drain()


if __name__ == "__main__":
    if sys.platform != "linux":
        raise RuntimeError("guest requires Linux")
    agent = int(sys.argv[1])
    if agent <= 0:
        raise ValueError("expected an unprivileged guest UID")
    asyncio.run(serve(agent))
