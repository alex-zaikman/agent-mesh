"""Own a public mesh over the pinned real broker."""

from collections.abc import AsyncGenerator

import pytest

from agentmesh.spawner import Mesh, open_mesh
from tests.toolkit.servers import pinned


@pytest.fixture
async def mesh() -> AsyncGenerator[Mesh]:
    """Run one mesh and retire any remaining launches at test exit."""
    async with open_mesh(pinned()) as running:
        yield running
