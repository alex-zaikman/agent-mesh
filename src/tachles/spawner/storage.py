"""Provision the host catalog before admitting any state-enabled launch."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from tachles.broker.directory import Adapter, Directory, authorization, initial_users
from tachles.broker.server import RunningServer, ServerConfig, mesh_server
from tachles.bus.buckets import create, exists, reconcile
from tachles.bus.client import Connection, connect
from tachles.bus.storage import Backend
from tachles.contract.errors import ContractError
from tachles.contract.storage import Bucket, Store
from tachles.database.catalog import Catalog, catalog_url
from tachles.database.connection import open_engine
from tachles.settings.sidecar import SidecarSettings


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
            backends = {a.bucket.name: _backend(server, a) for a in users.adapters}
            async with asyncio.timeout(settings.startup_timeout):
                await _prepare(server, directory, definitions, backends)
        yield server, directory, backends


async def _prepare(
    server: RunningServer,
    directory: Directory,
    definitions: tuple[Bucket, ...],
    backends: dict[str, Backend],
) -> None:
    if server.store_dir is None:
        raise ContractError("state requires a JetStream store directory")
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
            await _prepare_buckets(conn, catalog, definitions, backends)


def _backend(server: RunningServer, adapter: Adapter) -> Backend:
    credential = adapter.credential
    return Backend(
        adapter.bucket,
        server.url,
        credential.user,
        credential.password,
        credential.inbox_prefix,
    )


async def _prepare_buckets(
    conn: Connection,
    catalog: Catalog,
    definitions: tuple[Bucket, ...],
    backends: dict[str, Backend],
) -> None:
    missing = await _missing(conn, catalog, definitions)
    for bucket in missing:
        if bucket.name not in catalog.saved:
            catalog.reserve(bucket)
        await create(conn, bucket)
    for bucket in definitions:
        if not catalog.saved.get(bucket.name):
            catalog.confirm(bucket)
        if bucket.kind == Store.OBJECT:
            async with backends[bucket.name].connection() as adapter:
                await reconcile(adapter, bucket)


async def _missing(
    conn: Connection, catalog: Catalog, definitions: tuple[Bucket, ...]
) -> list[Bucket]:
    """Validate the entire catalog before creating any streams."""
    missing = []
    for bucket in definitions:
        found = await exists(conn, bucket)
        if found and bucket.name not in catalog.saved:
            raise ContractError("unowned storage stream")
        if found:
            continue
        if catalog.saved.get(bucket.name):
            raise ContractError("missing retained stream")
        missing.append(bucket)
    return missing
