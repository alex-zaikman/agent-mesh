"""Dedicated loopback leaf for one outbound host pair."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from secrets import token_hex
from urllib.parse import quote

from agentmesh.broker.errors import ServerStartError
from agentmesh.broker.server import ServerConfig, configured_server, quoted
from agentmesh.contract.subjects import relay_subject

MAX_LEASE = 5.0


def principal(host: str, peer: str, password: str) -> str:
    publish = quoted(relay_subject(host, peer))
    subscribe = quoted(relay_subject(peer, host))
    return f"{{user:{quoted(host)}, password:{quoted(password)}, permissions:{{publish:[{publish}], subscribe:[{subscribe}]}}}}"


@asynccontextmanager
async def leaf(
    executable: Path, hub: str, ca: Path, host: str, peer: str, password: str
) -> AsyncGenerator[tuple[str, str]]:
    local = token_hex(32)
    remote = quoted(f"tls://{host}:{quote(password, safe='')}@{hub}")
    extra = (
        f"authorization {{ users:[{principal(host, peer, local)}] }}",
        f'leafnodes {{reconnect: "{int(MAX_LEASE * 2)}s", remotes:[{{url:{remote}, tls:{{ca_file:{quoted(str(ca.resolve()))}}}}}]}}',
    )
    try:
        async with configured_server(
            ServerConfig(executable=executable), extra=extra
        ) as server:
            yield server.url, local
    except ServerStartError:
        # Parser diagnostics can include the remote URL.
        raise ServerStartError("relay broker failed to start") from None
