"""A local `nats-server`: start it, confirm it answers, stop it, clean up.

Readiness needs no NATS client: the server writes a ports file once its
listeners are open, and greets every new connection with an `INFO` line.
"""

from __future__ import annotations

import asyncio
import json
import logging
import shutil
import signal
import tempfile
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated
from urllib.parse import urlsplit

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationInfo,
    field_validator,
)

from agentmesh.broker.errors import ServerStartError

logger = logging.getLogger(__name__)

# The server listens on the loopback address only: the project opens no
# inbound port.
HOST = "127.0.0.1"
# Asks the server to bind a free port of its own choosing.
ANY_PORT = -1
WORK_PREFIX = "agentmesh-broker-"
LOG_FILE = "server.log"
CREATED_STORE = "store"
LOG_TAIL_LINES = 20
READY_POLL_SECONDS = 0.01
GREETING_PREFIX = b"INFO "
# The server writes `<name>_<pid>.ports` into this directory, as JSON that
# lists its client URLs under PORTS_KEY.
PORTS_FILE_DIR_FLAG = "--ports_file_dir"
PORTS_FILE_SUFFIX = ".ports"
PORTS_KEY = "nats"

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
    jetstream: bool = False


@dataclass(frozen=True)
class RunningServer:
    """A server that answers on `url` until its block is left."""

    url: str
    port: int
    pid: int
    store_dir: Path | None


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
    """Run a server for the length of the block, then stop it and clean up."""
    work = Path(tempfile.mkdtemp(prefix=WORK_PREFIX))
    try:
        store = _store_dir(config, work)
        process = await _spawn(config, work, store)
        try:
            port = await _ready_port(process, work, config.ready_timeout)
            yield RunningServer(
                url=f"nats://{HOST}:{port}", port=port, pid=process.pid, store_dir=store
            )
        finally:
            await _stop(process, config.stop_timeout)
    finally:
        shutil.rmtree(work)


def _store_dir(config: ServerConfig, work: Path) -> Path | None:
    if not config.jetstream or config.store_dir is not None:
        return config.store_dir
    store = work / CREATED_STORE
    store.mkdir()
    return store


def _command(config: ServerConfig, work: Path, store: Path | None) -> list[str]:
    port = ANY_PORT if config.port is None else config.port
    command = [str(config.executable), "-a", HOST, "-p", str(port)]
    command += [PORTS_FILE_DIR_FLAG, str(work)]
    if store is not None:
        command += ["-js", "-sd", str(store)]
    return command


async def _spawn(
    config: ServerConfig, work: Path, store: Path | None
) -> asyncio.subprocess.Process:
    # The log goes to a file: a pipe nobody reads would fill and block the server.
    with (work / LOG_FILE).open("wb") as log:
        try:
            return await asyncio.create_subprocess_exec(
                *_command(config, work, store),
                stdin=asyncio.subprocess.DEVNULL,
                stdout=log,
                stderr=asyncio.subprocess.STDOUT,
            )
        except OSError as error:
            raise ServerStartError(
                f"cannot run {config.executable}: {error.strerror}"
            ) from error


async def _ready_port(
    process: asyncio.subprocess.Process, work: Path, timeout: float
) -> int:
    listening = asyncio.ensure_future(_answering_port(work))
    exited = asyncio.ensure_future(process.wait())
    try:
        await asyncio.wait(
            [listening, exited], timeout=timeout, return_when=asyncio.FIRST_COMPLETED
        )
    finally:
        listening.cancel()
        exited.cancel()
        await asyncio.gather(listening, exited, return_exceptions=True)
    if listening.done() and not listening.cancelled():
        return listening.result()
    if process.returncode is not None:
        raise ServerStartError(
            f"server exited with code {process.returncode} before it was ready",
            _log_tail(work),
            process.pid,
        )
    raise ServerStartError(
        f"server was not ready within {timeout} s", _log_tail(work), process.pid
    )


async def _answering_port(work: Path) -> int:
    # The ports file has no change notification to wait on, so it is re-checked.
    while True:
        port = _listening_port(work)
        if port is not None and await _answers(port):
            return port
        await asyncio.sleep(READY_POLL_SECONDS)


def _listening_port(work: Path) -> int | None:
    ports_file = next(work.glob(f"*{PORTS_FILE_SUFFIX}"), None)
    if ports_file is None:
        return None
    try:
        ports = json.loads(ports_file.read_text())
    except FileNotFoundError, json.JSONDecodeError:
        # The server writes the file non-atomically, and removes it on a
        # clean shutdown.
        return None
    return urlsplit(ports[PORTS_KEY][0]).port


async def _answers(port: int) -> bool:
    try:
        await server_info(port)
    except OSError:
        return False
    return True


def _log_tail(work: Path) -> str:
    lines = (work / LOG_FILE).read_text(errors="replace").splitlines()
    return "\n".join(lines[-LOG_TAIL_LINES:])


async def _stop(process: asyncio.subprocess.Process, timeout: float) -> None:
    if process.returncode is not None:
        return
    process.send_signal(signal.SIGTERM)
    try:
        await asyncio.wait_for(process.wait(), timeout)
    except TimeoutError:
        logger.warning(
            "server %s ignored the stop signal for %s s; killing it",
            process.pid,
            timeout,
        )
    finally:
        # Also reached when the caller is cancelled during the wait.
        if process.returncode is None:
            process.kill()
        await _reaped(process)


async def _reaped(process: asyncio.subprocess.Process) -> None:
    """Wait until the process is reaped, then re-raise any cancellation."""
    reaping = asyncio.ensure_future(process.wait())
    cancelled: asyncio.CancelledError | None = None
    while not reaping.done():
        try:
            await asyncio.shield(reaping)
        except asyncio.CancelledError as error:
            cancelled = error
    if cancelled is not None:
        raise cancelled
