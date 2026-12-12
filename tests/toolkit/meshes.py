"""Own a public mesh over the pinned real broker."""

from collections.abc import AsyncGenerator, Awaitable, Callable
from functools import partial

import pytest

from agentmesh.spawner import Mesh, open_mesh
from agentmesh.spawner.revocation import confirm_revoked
from tests.toolkit.servers import pinned


@pytest.fixture
async def mesh() -> AsyncGenerator[Mesh]:
    """Run one mesh and retire any remaining launches at test exit."""
    async with open_mesh(pinned()) as running:
        yield running


def retirement_probe(mesh: Mesh, name: str) -> Callable[[], Awaitable[None]]:
    """Capture the exact trusted issuance and later verify it against real NATS."""
    directory = mesh._directory
    return partial(
        confirm_revoked,
        mesh._server,
        directory.credential(name),
        directory.operator_credential(),
    )
