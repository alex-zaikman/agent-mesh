"""A text agent must be an async function wrapped by `on_text`."""

from __future__ import annotations

import pytest

from agentmesh.spawner import SpawnContract, on_text, open_mesh
from tests.toolkit.servers import pinned


def test_a_plain_function_is_rejected_before_spawn() -> None:
    def handle(_text: str) -> None:
        return None

    with pytest.raises(TypeError, match="handler must be an async function"):
        on_text(handle)  # pyrefly: ignore[bad-argument-type]


async def test_a_bare_handler_passed_to_spawn_names_on_text() -> None:
    async def handle(_text: str) -> None:
        return None

    async with open_mesh(pinned()) as mesh:
        with pytest.raises(TypeError, match="wrap a handler in on_text"):
            await mesh.spawn(SpawnContract("sink"), handle)  # pyrefly: ignore[bad-argument-type]
        # The refused spawn reserved nothing, so the name is still free.
        await mesh.spawn(SpawnContract("sink"), on_text(handle))
