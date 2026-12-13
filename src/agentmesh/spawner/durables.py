"""Provision persistent subscriptions with the mesh operator before launch."""

from __future__ import annotations

import asyncio
from hashlib import sha256

from agentmesh.broker.directory import Credential, Directory
from agentmesh.bus.client import connect
from agentmesh.bus.consumers import ensure_consumer
from agentmesh.bus.streams import ensure_stream
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.subjects import MESH_STREAM
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.spawner.pull import Pulls


class Durables:
    """Serialize first use of a stream or pool without holding a lock during turns."""

    def __init__(
        self, directory: Directory, url: str, settings: SidecarSettings
    ) -> None:
        self._directory = directory
        self._url = url
        self._settings = settings
        self._pulls = Pulls(directory)
        self._lock = asyncio.Lock()
        self._ready = False

    async def check_replacement(self, contract: SpawnContract) -> None:
        """Check retained consumers before the incumbent loses its grant."""
        if contract.durable:
            await self._prepare(contract, None)

    async def provision(
        self, contract: SpawnContract, credential: Credential
    ) -> tuple[str, ...]:
        return await self._prepare(contract, credential)

    async def _prepare(
        self, contract: SpawnContract, credential: Credential | None
    ) -> tuple[str, ...]:
        async with self._lock:
            if self._ready and not contract.durable:
                return ()
            operator = self._directory.operator_credential()
            settings = self._settings
            timeout = settings.startup_timeout
            async with connect(
                self._url,
                user=operator.user,
                password=operator.password,
                inbox_prefix=operator.inbox_prefix,
                reconnect=False,
                bounded_close=True,
            ) as connection:
                if not self._ready and credential is not None:
                    await ensure_stream(
                        connection,
                        settings.durable_roots,
                        settings.stream_max_bytes,
                        timeout=timeout,
                    )
                    self._ready = True
                names = []
                for sub in contract.subscriptions:
                    if not sub.durable:
                        continue
                    # A group cannot begin with an underscore. Hash wildcard filters
                    # because a broker consumer name cannot contain subject syntax.
                    name = (
                        sub.queue_group
                        or f"_{contract.name}_{sha256(sub.subject.encode()).hexdigest()}"
                    )
                    await ensure_consumer(
                        connection,
                        MESH_STREAM,
                        name,
                        sub.subject,
                        ack_wait=settings.ack_wait,
                        max_deliver=settings.max_deliver,
                        check_only=credential is None,
                        timeout=timeout,
                    )
                    if credential is None:
                        continue
                    await self._pulls.authorize(
                        connection, credential, sub, MESH_STREAM, name, timeout=timeout
                    )
                    names.append(name)
                return tuple(names)
