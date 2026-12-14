"""One boot, one host connection, one unprivileged command."""

import asyncio
import os
import socket
import sys
from pathlib import Path

from agentmesh.bridge.relay import run
from agentmesh.contract.protocol import MAX_FRAME_BYTES
from agentmesh.contract.relay import VSOCK_PORT, RelayExit, packet, terminal

AGENT = 1000


async def main() -> None:
    if sys.platform != "linux":
        raise RuntimeError("guest requires Linux")
    directory = Path("/run/mesh")
    directory.mkdir(mode=0o710)
    os.chown(directory, 0, AGENT)
    path = str(directory / "bridge")
    with socket.socket(socket.AF_UNIX) as listener:
        listener.bind(path)
        os.chown(path, 0, AGENT)
        os.chmod(path, 0o660)
        listener.listen(1)
        listener.setblocking(False)
        link = socket.socket(socket.AF_VSOCK, socket.SOCK_STREAM)  # pyrefly: ignore[missing-attribute]
        link.connect((socket.VMADDR_CID_HOST, VSOCK_PORT))  # pyrefly: ignore[missing-attribute]
        source, host = await asyncio.open_connection(sock=link, limit=MAX_FRAME_BYTES)

        async def emit(data: bytes) -> None:
            host.write(packet(data))
            await host.drain()

        try:
            try:
                status = await run(listener, path, source, emit, AGENT)
            except (
                OSError,
                ValueError,
                EOFError,
                ExceptionGroup,
                asyncio.LimitOverrunError,
            ):
                status = RelayExit.TRANSPORT
            host.write(terminal(status))
            await host.drain()
        finally:
            host.close()
            await host.wait_closed()


if __name__ == "__main__":
    asyncio.run(main())
