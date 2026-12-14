"""Keep MCP stdio output cancellable when the host stops reading."""

from __future__ import annotations

import asyncio
import os
import stat
import sys
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager, closing, contextmanager
from pathlib import Path
from typing import TextIO

from anyio import AsyncFile, CancelScope, ClosedResourceError, wait_writable

from agentmesh.contract.protocol import MAX_FRAME_BYTES

# A single ASCII byte can occupy six bytes as a JSON Unicode escape.
MAX_MCP_LINE = 6 * MAX_FRAME_BYTES


class MCPInput(AsyncFile[str]):
    """Keep cancellation independent of a blocked stdin thread."""

    def __init__(self, pipe: TextIO, reader: asyncio.StreamReader) -> None:
        super().__init__(pipe)
        self.reader = reader

    async def readline(self) -> str:
        oversized = False
        while True:
            try:
                data = await self.reader.readuntil()
            except asyncio.LimitOverrunError as exc:
                oversized = True
                await self.reader.readexactly(exc.consumed)
                continue
            except asyncio.IncompleteReadError as exc:
                data = exc.partial
            # Let the SDK report a parse error without parsing a truncated request.
            if oversized:
                return "\n"
            return data.decode("utf-8", errors="replace")


@contextmanager
def _private_stdin() -> Generator[TextIO]:
    fd = sys.stdin.fileno()
    with os.fdopen(os.dup(fd), "r") as saved, Path(os.devnull).open() as empty:
        blocking = os.get_blocking(fd)
        os.dup2(empty.fileno(), fd)
        try:
            yield saved
        finally:
            os.set_blocking(saved.fileno(), blocking)
            os.dup2(saved.fileno(), fd)


@asynccontextmanager
async def mcp_input() -> AsyncGenerator[MCPInput | None]:
    mode = os.fstat(sys.stdin.fileno()).st_mode
    if not (stat.S_ISFIFO(mode) or stat.S_ISSOCK(mode)):
        # Regular files and /dev/null cannot be registered with every selector.
        yield None
        return
    reader = asyncio.StreamReader(limit=MAX_MCP_LINE)
    with _private_stdin() as saved, os.fdopen(os.dup(saved.fileno()), "rb") as pipe:
        transport, _ = await asyncio.get_running_loop().connect_read_pipe(
            lambda: asyncio.StreamReaderProtocol(reader), pipe
        )
        with closing(transport):
            yield MCPInput(saved, reader)


class MCPOutput(AsyncFile[str]):
    """Write UTF-8 through a nonblocking descriptor so EOF can stop a stalled writer."""

    def __init__(self, pipe: TextIO, scope: CancelScope, timeout: float) -> None:
        super().__init__(pipe)
        self.scope = scope
        self.timeout = timeout

    async def write(self, b: str) -> int:
        try:
            async with asyncio.timeout(self.timeout):
                return await self._write(b)
        except TimeoutError, BrokenPipeError:
            self.scope.cancel()
            raise ClosedResourceError from None

    async def _write(self, b: str) -> int:
        """Write a complete SDK record while the host is draining the pipe."""
        fd = self.wrapped.fileno()
        pending = memoryview(b.encode("utf-8"))
        while pending:
            try:
                count = os.write(fd, pending)
            except BlockingIOError:
                await wait_writable(fd)
            else:
                pending = pending[count:]
        return len(b)

    async def flush(self) -> None:
        """Leave flushing to the preceding unbuffered write."""


@contextmanager
def mcp_output(scope: CancelScope, timeout: float) -> Generator[MCPOutput]:
    """Reserve stdout for the SDK and divert other writes to stderr."""
    fd = sys.stdout.fileno()
    with os.fdopen(os.dup(fd), "w", encoding="utf-8") as pipe:
        os.dup2(sys.stderr.fileno(), fd)
        blocking = os.get_blocking(pipe.fileno())
        try:
            os.set_blocking(pipe.fileno(), False)
            yield MCPOutput(pipe, scope, timeout)
        finally:
            os.set_blocking(pipe.fileno(), blocking)
            os.dup2(pipe.fileno(), fd)
