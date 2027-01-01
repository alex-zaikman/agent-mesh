"""Inject provider keys on the trusted side for one sandboxed turn."""

from __future__ import annotations

import asyncio
import logging
import ssl
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from tachles.contract.relay import (
    ANTHROPIC_HOST,
    ANTHROPIC_KEYS,
    CHUNK_SIZE,
    OPENAI_HOST,
    OPENAI_KEYS,
)
from tachles.credentials.framing import Exchange
from tachles.credentials.observations import Observations
from tachles.telemetry import names

logger = logging.getLogger(__name__)

HEADER_LIMIT = 64 * 1024
BODY_LIMIT = 16 * 1024 * 1024


@dataclass(frozen=True)
class Upstream:
    host: str
    port: int
    tls: bool


def production_upstreams() -> dict[str, Upstream]:
    return {
        OPENAI_HOST: Upstream(OPENAI_HOST, 443, True),
        ANTHROPIC_HOST: Upstream(ANTHROPIC_HOST, 443, True),
    }


def loopback_upstream(url: str) -> Upstream:
    parsed = urlsplit(url)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError("provider peer needs an HTTP URL")
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    return Upstream(parsed.hostname, port, parsed.scheme == "https")


class ProviderProxy:
    """Accept guest provider traffic and replace a turn placeholder with the real key."""

    def __init__(
        self,
        keys: Mapping[str, str],
        upstreams: Mapping[str, Upstream] | None = None,
        *,
        observations: Observations | None = None,
    ) -> None:
        self.observations = observations
        self._keys = dict(keys)
        self._upstreams = dict(upstreams or production_upstreams())
        self._placeholder = ""
        self._server: asyncio.AbstractServer | None = None
        self._unix: asyncio.AbstractServer | None = None
        self._upstream_writers: set[asyncio.StreamWriter] = set()
        self._handlers: set[asyncio.Task[None]] = set()

    async def listen_unix(self, path: Path) -> None:
        path.unlink(missing_ok=True)
        self._unix = await asyncio.start_unix_server(self._accept, path=str(path))

    async def listen_tcp(self, host: str, port: int) -> int:
        self._server = await asyncio.start_server(self._accept, host=host, port=port)
        sockets = self._server.sockets
        if not sockets:
            raise RuntimeError("provider proxy did not bind")
        return int(sockets[0].getsockname()[1])

    def bind(self, placeholder: str) -> None:
        if not placeholder:
            raise ValueError("placeholder required")
        self._placeholder = placeholder
        logger.info("provider proxy bound")

    def unbind(self) -> None:
        self._placeholder = ""
        logger.info("provider proxy unbound")

    def interrupt(self) -> None:
        """Withdraw access and discard queued data for a stopped guest."""
        self.unbind()
        for server in (self._server, self._unix):
            if server is not None:
                server.close()
                server.abort_clients()
        for writer in self._upstream_writers:
            writer.transport.abort()

    async def close(self) -> None:
        self.interrupt()
        servers = [
            server for server in (self._server, self._unix) if server is not None
        ]
        handlers = list(self._handlers)
        for handler in handlers:
            handler.cancel()
        if handlers:
            await asyncio.gather(*handlers, return_exceptions=True)
        for server in servers:
            await server.wait_closed()
        self._server = self._unix = None

    async def _accept(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        handler = asyncio.current_task()
        if handler is not None:
            self._handlers.add(handler)
        try:
            await self._proxy(reader, writer)
        except (
            asyncio.IncompleteReadError,
            asyncio.LimitOverrunError,
            ConnectionError,
            ValueError,
            OSError,
        ):
            logger.info("provider proxy refused a request")
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except ConnectionError, OSError:
                logger.info("provider proxy client closed")
            finally:
                if handler is not None:
                    self._handlers.discard(handler)

    async def _proxy(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        header = await reader.readuntil(b"\r\n\r\n")
        if len(header) > HEADER_LIMIT:
            raise ValueError("header too large")
        request, headers = _parse(header)
        host = headers.get("host", "").split(":")[0].lower()
        token = _token(headers)
        if (
            not self._placeholder
            or token != self._placeholder
            or host not in self._upstreams
        ):
            writer.write(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
            await writer.drain()
            logger.info("provider proxy denied request")
            return
        key = self._key_for(host)
        headers = _inject(headers, key)
        body = await _body(reader, headers)
        upstream = self._upstreams[host]
        exchange = (
            Exchange(self.observations, host, request, headers)
            if self.observations
            else None
        )
        try:
            remote_reader, remote_writer = await _connect(upstream)
        except OSError:
            if exchange:
                exchange.flags[names.CONNECTION_FAILED] = True
            raise
        if exchange:
            exchange.flags[names.CONNECTED] = True
        self._upstream_writers.add(remote_writer)
        try:
            remote_writer.write(_render(request, headers) + body)
            await remote_writer.drain()
            if headers.get("upgrade", "").lower() == "websocket":
                await _tunnel(reader, writer, remote_reader, remote_writer, exchange)
                return
            await _copy_response(remote_reader, writer, exchange)
            logger.info("provider proxy allowed host=%s", host)
        finally:
            if exchange:
                exchange.close()
            remote_writer.close()
            try:
                await remote_writer.wait_closed()
            finally:
                self._upstream_writers.discard(remote_writer)

    def _key_for(self, host: str) -> str:
        names = ANTHROPIC_KEYS if host == ANTHROPIC_HOST else OPENAI_KEYS
        for name in names:
            if key := self._keys.get(name):
                return key
        raise ValueError("provider key missing")


def _parse(header: bytes) -> tuple[str, dict[str, str]]:
    lines = header.decode("iso-8859-1").split("\r\n")
    request = lines[0]
    headers: dict[str, str] = {}
    for line in lines[1:]:
        if not line:
            continue
        name, _, value = line.partition(":")
        headers[name.strip().lower()] = value.strip()
    return request, headers


def _token(headers: Mapping[str, str]) -> str:
    if key := headers.get("x-api-key"):
        return key
    authorization = headers.get("authorization", "")
    scheme, _, value = authorization.partition(" ")
    if scheme.lower() == "bearer":
        return value
    return ""


def _inject(headers: dict[str, str], key: str) -> dict[str, str]:
    updated = dict(headers)
    if "x-api-key" in updated:
        updated["x-api-key"] = key
    if "authorization" in updated:
        updated["authorization"] = f"Bearer {key}"
    if "x-api-key" not in updated and "authorization" not in updated:
        updated["authorization"] = f"Bearer {key}"
    updated.pop("proxy-connection", None)
    return updated


async def _body(reader: asyncio.StreamReader, headers: Mapping[str, str]) -> bytes:
    length = int(headers.get("content-length", "0") or 0)
    if length < 0 or length > BODY_LIMIT:
        raise ValueError("body too large")
    return await reader.readexactly(length) if length else b""


def _render(request: str, headers: Mapping[str, str]) -> bytes:
    lines = [request, *[f"{name}: {value}" for name, value in headers.items()], "", ""]
    return "\r\n".join(lines).encode("iso-8859-1")


async def _connect(
    upstream: Upstream,
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    if upstream.tls:
        return await asyncio.open_connection(
            upstream.host,
            upstream.port,
            ssl=ssl.create_default_context(),
            server_hostname=upstream.host,
        )
    return await asyncio.open_connection(upstream.host, upstream.port)


async def _copy_response(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    exchange: Exchange | None,
) -> None:
    header = await reader.readuntil(b"\r\n\r\n")
    status, headers = _parse(header)
    writer.write(header)
    if exchange:
        exchange.begin(status, headers)
    if headers.get("transfer-encoding", "").lower() == "chunked":
        complete = False
        try:
            while not complete:
                line = await reader.readuntil(b"\r\n")
                writer.write(line)
                size = int(line.split(b";", 1)[0], 16)
                chunk = await reader.readexactly(size + 2)
                writer.write(chunk)
                complete = size == 0
                if exchange and size:
                    exchange.feed(memoryview(chunk)[:size])
        finally:
            if not complete and exchange and exchange.decoder:
                exchange.owner.gap(exchange.host)
                exchange.release(exchange.decoder)
    else:
        length = int(headers.get("content-length", "0") or 0)
        if length:
            body = await reader.readexactly(length)
            writer.write(body)
            if exchange:
                exchange.feed(body)
    await writer.drain()


async def _tunnel(
    left_reader: asyncio.StreamReader,
    left_writer: asyncio.StreamWriter,
    right_reader: asyncio.StreamReader,
    right_writer: asyncio.StreamWriter,
    exchange: Exchange | None,
) -> None:
    header = await right_reader.readuntil(b"\r\n\r\n")
    left_writer.write(header)
    if exchange:
        exchange.begin(*_parse(header))
    await left_writer.drain()

    async def copy(source: asyncio.StreamReader, dest: asyncio.StreamWriter) -> None:
        while data := await source.read(CHUNK_SIZE):
            dest.write(data)
            if exchange and source is right_reader:
                exchange.feed(data)
            await dest.drain()

    await asyncio.gather(
        copy(left_reader, right_writer),
        copy(right_reader, left_writer),
        return_exceptions=True,
    )
