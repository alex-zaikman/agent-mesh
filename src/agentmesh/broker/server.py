"""A local `nats-server`: start it, confirm it answers, stop it, clean up.

Readiness needs no NATS client. The server logs the port it listens on once
its listener is open, and greets every new connection with an `INFO` line;
the greeting is the proof, the log line only names the port.
"""

from __future__ import annotations

import asyncio
import logging
import re
import shutil
import tempfile
from collections import deque
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Annotated

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationInfo,
    field_validator,
)

from agentmesh.broker.errors import ServerStartError
from agentmesh.broker.ownership import Ownership, ownership
from agentmesh.logs.context import without_request_context
from agentmesh.proc.child import spawn, stop

logger = logging.getLogger(__name__)

# The server listens on the loopback address only: the project opens no
# inbound port.
HOST = "127.0.0.1"
# Asks the server to bind a free port of its own choosing.
ANY_PORT = -1
WORK_PREFIX = "agentmesh-broker-"
CREATED_STORE = "store"
CONFIG_NAME = "server.conf"
LOG_TAIL_LINES = 20
GREETING_PREFIX = b"INFO "
# Logged once the client listener is bound, followed by `<host>:<port>`.
LISTENING_ON = "Listening for client connections on "
LISTENING_PORT = re.compile(re.escape(LISTENING_ON) + r".*:(\d+)$")

Port = Annotated[int, Field(ge=1, le=65535)]
Seconds = Annotated[float, Field(ge=0)]


class ServerConfig(BaseModel):
    """How to run one local server."""

    model_config = ConfigDict(
        strict=True, frozen=True, extra="forbid", allow_inf_nan=False
    )

    executable: Path
    port: Port | None = None
    jetstream: bool = False
    store_dir: Path | None = None
    ready_timeout: Seconds = 10.0
    stop_timeout: Seconds = 5.0

    @field_validator("store_dir")
    @classmethod
    def _store_needs_jetstream(
        cls, store_dir: Path | None, info: ValidationInfo
    ) -> Path | None:
        if store_dir is not None and not info.data.get("jetstream"):
            raise ValueError("a store directory needs JetStream on")
        return store_dir


class ServerInfo(BaseModel):
    """What a server says about itself in its greeting."""

    model_config = ConfigDict(frozen=True)

    version: str
    host: str
    jetstream: bool = False


class ServerLog:
    """Lines a server has written, and a mark a later wait can start from."""

    def __init__(self) -> None:
        self._lines: list[str] = []
        self._eof = False
        self._waiters: list[asyncio.Future[None]] = []

    def mark(self) -> int:
        """Return the index of the next line."""
        return len(self._lines)

    def append(self, line: str) -> None:
        """Record one line and wake anyone waiting for output."""
        self._lines.append(line)
        self._wake()

    def close(self) -> None:
        """Record that the server will write nothing more."""
        self._eof = True
        self._wake()

    def since(self, start: int) -> tuple[str, ...]:
        """Return the lines recorded at and after `start`."""
        return tuple(self._lines[start:])

    async def until(
        self, start: int, needles: tuple[str, ...], timeout: float
    ) -> str | None:
        """Return the next matching line at or after `start`.

        `None` means the server closed its output without one.
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while True:
            found = self._find(start, needles)
            if found is not None:
                return found
            if self._eof:
                return None
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise TimeoutError
            waiter: asyncio.Future[None] = loop.create_future()
            self._waiters.append(waiter)
            try:
                async with asyncio.timeout(remaining):
                    await waiter
            except TimeoutError:
                # The line can land in the same turn the deadline cancels
                # this wait. A timeout must not hide a line already buffered.
                found = self._find(start, needles)
                if found is not None:
                    return found
                raise
            finally:
                if waiter in self._waiters:
                    self._waiters.remove(waiter)

    def _find(self, start: int, needles: tuple[str, ...]) -> str | None:
        for line in self._lines[start:]:
            if any(needle in line for needle in needles):
                return line
        return None

    def _wake(self) -> None:
        waiters = self._waiters
        self._waiters = []
        for waiter in waiters:
            if not waiter.done():
                waiter.set_result(None)


@dataclass(frozen=True)
class RunningServer:
    """A server that answers on `url` until its block is left."""

    url: str
    port: int
    pid: int
    store_dir: Path | None
    config_path: Path
    ready_timeout: float
    log: ServerLog
    _process: asyncio.subprocess.Process | None = None

    @property
    def returncode(self) -> int | None:
        """Return the child exit status, if observed."""
        return self._process.returncode if self._process is not None else None

    async def wait_exited(self) -> int:
        """Wait for the owned process to exit."""
        if self._process is None:
            raise RuntimeError("server handle does not own a process")
        return await self._process.wait()


async def server_info(port: int) -> ServerInfo:
    """Connect to the server on `port` and return what its greeting says."""
    reader, writer = await asyncio.open_connection(HOST, port)
    try:
        line = await reader.readline()
    finally:
        writer.close()
        await writer.wait_closed()
    if not line:
        raise ConnectionResetError(f"port {port} closed before its greeting")
    if not line.startswith(GREETING_PREFIX):
        raise ValueError(f"port {port} did not greet like a NATS server")
    return ServerInfo.model_validate_json(line.removeprefix(GREETING_PREFIX))


@asynccontextmanager
async def local_server(config: ServerConfig) -> AsyncGenerator[RunningServer]:
    async with configured_server(config, ()) as server:
        yield server


@asynccontextmanager
async def configured_server(
    config: ServerConfig, extra: tuple[str, ...]
) -> AsyncGenerator[RunningServer]:
    """Run a server for the length of the block, then stop it and clean up."""
    with ownership(config.store_dir, mesh=False, managed=False) as owner:
        async with _run_server(config, extra, owner) as server:
            yield server


@asynccontextmanager
async def mesh_server(
    config: ServerConfig, extra: tuple[str, ...], *, managed: bool
) -> AsyncGenerator[RunningServer]:
    if config.jetstream and not extra:
        raise ServerStartError("missing mesh authorization")
    with ownership(config.store_dir, mesh=True, managed=managed) as owner:
        async with _run_server(config, extra, owner) as server:
            yield server


@asynccontextmanager
async def _run_server(
    config: ServerConfig, extra: tuple[str, ...], owner: Ownership | None
) -> AsyncGenerator[RunningServer]:
    work = Path(tempfile.mkdtemp(prefix=WORK_PREFIX))
    try:
        store = _store_dir(config, work)
        process = await _start_broker(config, work, store, extra, owner)
        output = None
        try:
            if process.stdout is None:
                raise ServerStartError("missing server output pipe")
            output = ServerOutput(process.stdout)
            if owner:
                owner.record(process.pid)
            port = await _ready_port(process, output, config.ready_timeout)
            yield RunningServer(
                url=f"nats://{HOST}:{port}",
                port=port,
                pid=process.pid,
                store_dir=store,
                config_path=work / CONFIG_NAME,
                ready_timeout=config.ready_timeout,
                log=output.log,
                _process=process,
            )
        finally:
            await _stop_broker(process, output, owner, config.stop_timeout)
    finally:
        shutil.rmtree(work)


async def _start_broker(
    config: ServerConfig,
    work: Path,
    store: Path | None,
    extra: tuple[str, ...],
    owner: Ownership | None,
) -> asyncio.subprocess.Process:
    try:
        return await _spawn(
            config, work, store, extra, () if owner is None else (owner.fd,)
        )
    except BaseException:
        if owner:
            owner.owner.unlink()
        raise


async def _stop_broker(
    process: asyncio.subprocess.Process,
    output: ServerOutput | None,
    owner: Ownership | None,
    timeout: float,
) -> None:
    try:
        await _stop(process, timeout)
    finally:
        if owner and process.returncode is not None:
            owner.owner.unlink()
        if output is not None:
            await output.close()


class ServerOutput:
    """Drain a server's output for its whole life, so the pipe never fills.

    Keeps the last lines for errors, and reports the port from the line the
    server logs once its listener is bound. `None` means the output ended
    without one: the process exited.
    """

    def __init__(self, stream: asyncio.StreamReader) -> None:
        self.tail: deque[str] = deque(maxlen=LOG_TAIL_LINES)
        self.port: asyncio.Future[int | None] = (
            asyncio.get_running_loop().create_future()
        )
        self.log = ServerLog()
        self._drain = asyncio.create_task(
            self._read(stream), context=without_request_context()
        )

    async def close(self) -> None:
        """Stop draining; call once the process is reaped."""
        self._drain.cancel()
        await asyncio.gather(self._drain, return_exceptions=True)
        self.log.close()

    def text(self) -> str:
        """Return the last lines of output, for an error."""
        return "\n".join(self.tail)

    async def _read(self, stream: asyncio.StreamReader) -> None:
        async for raw in stream:
            line = raw.decode(errors="replace").rstrip()
            self.tail.append(line)
            self.log.append(line)
            found = LISTENING_PORT.search(line)
            if found and not self.port.done():
                self.port.set_result(int(found[1]))
        if not self.port.done():
            self.port.set_result(None)
        self.log.close()


def _store_dir(config: ServerConfig, work: Path) -> Path | None:
    if not config.jetstream or config.store_dir is not None:
        return config.store_dir
    store = work / CREATED_STORE
    store.mkdir()
    return store


def write_config(
    path: Path,
    port: int,
    store: Path | None,
    extra: tuple[str, ...] = (),
) -> None:
    """Write the server file: listen, optional JetStream, then `extra`."""
    listen = f"{HOST}:{port}"
    lines = [f"listen: {quoted(listen)}"]
    if store is not None:
        lines.append("jetstream {")
        lines.append(f"  store_dir: {quoted(str(store))}")
        lines.append("}")
    lines.extend(extra)
    path.write_text("\n".join(lines) + "\n")
    path.chmod(0o600)


def quoted(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def _command(
    config: ServerConfig, work: Path, store: Path | None, extra: tuple[str, ...]
) -> list[str]:
    port = ANY_PORT if config.port is None else config.port
    write_config(work / CONFIG_NAME, port, store, extra)
    return [str(config.executable), "-c", str(work / CONFIG_NAME)]


async def _spawn(
    config: ServerConfig,
    work: Path,
    store: Path | None,
    extra: tuple[str, ...],
    pass_fds: tuple[int, ...],
) -> asyncio.subprocess.Process:
    try:
        # Inherit the caller's environment. The broker does not build a private one.
        return await spawn(
            _command(config, work, store, extra),
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            pass_fds=pass_fds,
        )
    except OSError as error:
        raise ServerStartError(
            f"cannot run {config.executable}: {error.strerror}"
        ) from error


def _ignored_stop(process: asyncio.subprocess.Process, timeout: float) -> None:
    logger.warning(
        "server %s ignored the stop signal for %s s; killing it",
        process.pid,
        timeout,
    )


async def _ready_port(
    process: asyncio.subprocess.Process, output: ServerOutput, timeout: float
) -> int:
    try:
        async with asyncio.timeout(timeout):
            port = await output.port
            if port is None:
                code = await process.wait()
                raise ServerStartError(
                    f"server exited with code {code} before it was ready",
                    output.text(),
                    process.pid,
                )
            await _greeting(port, output, process.pid)
            return port
    except TimeoutError:
        raise ServerStartError(
            f"server was not ready within {timeout} s", output.text(), process.pid
        ) from None


async def _greeting(port: int, output: ServerOutput, pid: int) -> None:
    try:
        await server_info(port)
    except OSError as error:
        raise ServerStartError(
            f"server did not greet on port {port}: {error}", output.text(), pid
        ) from error


async def _stop(process: asyncio.subprocess.Process, timeout: float) -> None:
    await stop(process, timeout, partial(_ignored_stop, process, timeout))
