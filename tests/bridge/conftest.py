"""Fixtures for bridge scenarios."""

from __future__ import annotations

from collections.abc import AsyncGenerator

import pytest

from tests.toolkit.bridgepeer import SidecarPeer, sidecar_peer


@pytest.fixture
async def peer() -> AsyncGenerator[SidecarPeer]:
    """Run a real Unix listener for one scenario."""
    async with sidecar_peer() as peer:
        yield peer
