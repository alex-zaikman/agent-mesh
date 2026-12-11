"""Keep MCP stdio output cancellable when the host stops reading."""

from __future__ import annotations

import os
import sys
from collections.abc import Generator
from contextlib import contextmanager

from anyio import AsyncFile, ClosedResourceError, wait_writable


class MCPOutput(AsyncFile[str]):
    """Write UTF-8 through a nonblocking descriptor so EOF can stop a stalled writer."""

    async def write(self, b: str) -> int:
        """Write a complete SDK record while the host is draining the pipe."""
        fd = self.wrapped.fileno()
        pending = memoryview(b.encode("utf-8"))
        while pending:
            try:
                count = os.write(fd, pending)
            except BlockingIOError:
                await wait_writable(fd)
            except BrokenPipeError:
                raise ClosedResourceError from None
            else:
                pending = pending[count:]
        return len(b)

    async def flush(self) -> None:
        """Leave flushing to the preceding unbuffered write."""


@contextmanager
def mcp_output() -> Generator[MCPOutput]:
    """Reserve stdout for the SDK and divert other writes to stderr."""
    fd = sys.stdout.fileno()
    with os.fdopen(os.dup(fd), "w", encoding="utf-8") as pipe:
        os.dup2(sys.stderr.fileno(), fd)
        blocking = os.get_blocking(pipe.fileno())
        try:
            os.set_blocking(pipe.fileno(), False)
            yield MCPOutput(pipe)
        finally:
            os.set_blocking(pipe.fileno(), blocking)
            os.dup2(pipe.fileno(), fd)
