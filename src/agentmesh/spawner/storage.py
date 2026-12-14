"""Provision the host catalog before admitting any state-enabled launch."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from agentmesh.broker.directory import Directory, authorization, initial_users
from agentmesh.broker.server import RunningServer, ServerConfig, mesh_server
from agentmesh.bus.buckets import create, exists, reconcile
from agentmesh.bus.client import connect
from agentmesh.bus.storage import Backend
from agentmesh.contract.errors import ContractError
from agentmesh.contract.storage import Bucket, Store
from agentmesh.database.catalog import Catalog, catalog_url
from agentmesh.database.connection import open_engine
from agentmesh.settings.sidecar import SidecarSettings


@asynccontextmanager
async def provision(
    config: ServerConfig, definitions: tuple[Bucket, ...], settings: SidecarSettings
) -> AsyncGenerator[tuple[RunningServer, Directory, dict[str, Backend]]]:
    definitions = tuple(definitions)
    if definitions and (
        not config.jetstream or len({b.name for b in definitions}) != len(definitions)
    ):
        raise ContractError("state requires JetStream and unique bucket names")
    users = initial_users(definitions) if config.jetstream else None
    async with mesh_server(
        config, authorization(users) if users else (), managed=bool(definitions)
    ) as server:
        directory = Directory(server, users)
        backends = {}
        if users and definitions:
            for adapter in users.adapters:
                c = adapter.credential
                backends[adapter.bucket.name] = Backend(
                    adapter.bucket, server.url, c.user, c.password, c.inbox_prefix
                )
            async with asyncio.timeout(settings.startup_timeout):
                await _prepare(server, directory, definitions, backends)
        yield server, directory, backends


async def _prepare(
    server: RunningServer,
    directory: Directory,
    definitions: tuple[Bucket, ...],
    backends: dict[str, Backend],
) -> None:
    assert server.store_dir is not None
    c = directory.operator_credential()
    async with connect(
        server.url,
        user=c.user,
        password=c.password,
        inbox_prefix=c.inbox_prefix,
        reconnect=False,
        bounded_close=True,
    ) as conn:
        with open_engine(catalog_url(server.store_dir)) as engine:
            catalog = Catalog(engine, definitions)
            missing = []
            for b in definitions:
                found = await exists(conn, b)
                if found and b.name not in catalog.saved:
                    raise ContractError("unowned storage stream")
                if not found:
                    if catalog.saved.get(b.name):
                        raise ContractError("missing retained stream")
                    missing.append(b)
            for b in missing:
                if b.name not in catalog.saved:
                    catalog.reserve(b)
                await create(conn, b)
            for b in definitions:
                if not catalog.saved.get(b.name):
                    catalog.confirm(b)
                if b.kind == Store.OBJECT:
                    backend = backends[b.name]
                    async with connect(
                        server.url,
                        user=backend.user,
                        password=backend.password,
                        inbox_prefix=backend.inbox,
                        reconnect=False,
                        bounded_close=True,
                    ) as adapter:
                        await reconcile(adapter, b)
