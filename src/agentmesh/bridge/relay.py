"""Run one admitted command and forward its private Unix bridge over stdio."""

from __future__ import annotations

import asyncio
import os
import socket
import sys
from asyncio import StreamReader, StreamWriter
from collections.abc import Awaitable, Callable
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from agentmesh.contract.protocol import FRAME_END, MAX_FRAME_BYTES
from agentmesh.contract.relay import (
    CHUNK_SIZE,
    GUEST_PYTHON,
    IDLE_ARGUMENT,
    PLACEHOLDER_ENV,
    SOCKET_ENV,
    Exchanges,
    RelayExit,
    Setup,
    Start,
)
from agentmesh.contract.trace import DELIVERY_ENV, TRACE_ENV

GUEST_WORKSPACE = "/work"

TRANSPORT_ERRORS = (
    OSError,
    ValueError,
    EOFError,
    ExceptionGroup,
    asyncio.LimitOverrunError,
)

type Output = Callable[[bytes], Awaitable[None]]


async def output(data: bytes) -> None:
    await asyncio.to_thread(sys.stdout.buffer.write, data)
    await asyncio.to_thread(sys.stdout.buffer.flush)


async def probe(
    listener: socket.socket, path: str, challenge: bytes, emit: Output = output
) -> None:
    loop = asyncio.get_running_loop()

    async def transfer(sender: socket.socket, receiver: socket.socket) -> None:
        await loop.sock_sendall(sender, challenge)
        remaining = challenge
        while remaining:
            chunk = await loop.sock_recv(receiver, len(remaining))
            if not chunk or not remaining.startswith(chunk):
                raise ConnectionError("socket probe failed")
            remaining = remaining[len(chunk) :]

    with socket.socket(socket.AF_UNIX) as client:
        client.setblocking(False)
        await loop.sock_connect(client, path)
        endpoint, _ = await loop.sock_accept(listener)
        with endpoint:
            await transfer(client, endpoint)
            await transfer(endpoint, client)
    await emit(challenge)


async def replies(
    source: StreamReader, client: StreamWriter, exchanges: Exchanges
) -> None:
    while data := await source.read(CHUNK_SIZE):
        client.write(data)
        await client.drain()
        exchanges.answered(data)
    raise EOFError("relay input ended")


async def bridge(listener: socket.socket, source: StreamReader, emit: Output) -> None:
    endpoint, _ = await asyncio.get_running_loop().sock_accept(listener)
    listener.close()
    reader, writer = await asyncio.open_unix_connection(sock=endpoint)
    try:
        async with asyncio.TaskGroup() as group:
            exchanges = Exchanges()
            pump = group.create_task(replies(source, writer, exchanges))
            while data := await reader.read(CHUNK_SIZE):
                exchanges.received(data)
                await emit(data)
            if exchanges.pending:
                raise EOFError("client closed before reply")
            pump.cancel()
    finally:
        writer.close()
        await writer.wait_closed()


async def command(
    argv: tuple[str, ...], work: Start, path: str, uid: int | None
) -> int:
    env = {
        **(
            os.environ
            if uid is None
            else {"HOME": GUEST_WORKSPACE, "PATH": "/bin", "TMPDIR": GUEST_WORKSPACE}
        ),
        SOCKET_ENV: path,
        DELIVERY_ENV: work.delivery.model_dump_json(),
        TRACE_ENV: work.trace_id.hex,
        PLACEHOLDER_ENV: work.placeholder,
    }
    try:
        process = await asyncio.create_subprocess_exec(
            *argv,
            env=env,
            user=uid,
            group=uid,
            extra_groups=[] if uid is not None else None,
            cwd=GUEST_WORKSPACE if uid is not None else None,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
    except OSError:
        return RelayExit.LAUNCH
    try:
        stdin = process.stdin
        if stdin is None:
            return RelayExit.INPUT
        try:
            stdin.write(work.payload.encode())
            await stdin.drain()
            stdin.close()
            await stdin.wait_closed()
        except OSError:
            return RelayExit.INPUT
        return RelayExit.CHILD if await process.wait() else 0
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


async def serve(listener: socket.socket, path: str) -> int:
    loop = asyncio.get_running_loop()
    source = StreamReader(limit=MAX_FRAME_BYTES)
    pipe, _ = await loop.connect_read_pipe(
        lambda: asyncio.StreamReaderProtocol(source), sys.stdin.buffer
    )
    with closing(pipe):
        return await run(listener, path, source, output)


async def command_ready(executable: Path, uid: int | None) -> bool:
    if not executable.is_file() or not os.access(executable, os.X_OK):
        return False
    if uid is None:
        return True

    # Probe the shim and executable under the same UID as the guest command.
    check = await asyncio.create_subprocess_exec(
        GUEST_PYTHON,
        "-I",
        "-c",
        "import os, sys, agentmesh.bridge.mcp\n"
        "sys.exit(not os.access(sys.argv[1], os.X_OK))",
        str(executable),
        user=uid,
        group=uid,
        extra_groups=[],
        env={},
    )
    return await check.wait() == 0


async def run(
    listener: socket.socket,
    path: str,
    source: StreamReader,
    emit: Output,
    uid: int | None = None,
) -> int:
    setup = Setup.model_validate_json(await source.readuntil(FRAME_END))
    if not await command_ready(Path(setup.argv[0]), uid):
        return RelayExit.LAUNCH
    await probe(listener, path, setup.probe, emit)
    work = Start.model_validate_json(await source.readuntil(FRAME_END))
    await emit(work.admitted)
    async with asyncio.TaskGroup() as group:
        pump = group.create_task(bridge(listener, source, emit))
        status = await command(setup.argv, work, path, uid)
        # Once accepted, drain the client's last bytes before reporting exit.
        if listener.fileno() != -1 or status:
            pump.cancel()
    return status


async def main() -> int:
    if sys.argv[1:] == [IDLE_ARGUMENT]:
        await asyncio.Event().wait()
    try:
        with (
            TemporaryDirectory() as directory,
            socket.socket(socket.AF_UNIX) as listener,
        ):
            path = str(Path(directory) / "bridge")
            listener.setblocking(False)
            listener.bind(path)
            listener.listen(1)
            return await serve(listener, path)
    except TRANSPORT_ERRORS:
        # Diagnostics on this stream must never become application frames.
        return RelayExit.TRANSPORT


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
