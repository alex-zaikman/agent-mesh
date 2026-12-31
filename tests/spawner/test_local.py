"""A text agent wraps an async function and logs a failed turn."""

from __future__ import annotations

import pytest

from agentmesh.bridge.client import BridgeClient
from agentmesh.bridge.errors import SendUnconfirmed
from agentmesh.contract.protocol import FRAME_END
from agentmesh.spawner import Kind, SpawnContract, on_text, open_mesh
from tests.toolkit.bridgepeer import sidecar_peer
from tests.toolkit.logs import drain, warnings
from tests.toolkit.messages import REPLY_OPTIONS
from tests.toolkit.processes import guard_process_test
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


@guard_process_test
async def test_a_send_cut_short_by_a_protocol_fault_is_logged_with_its_traceback() -> (
    None
):
    async def reply(_text: str, bridge: BridgeClient) -> None:
        await bridge.reply(Kind.RESULT, "hello", **REPLY_OPTIONS)

    with warnings() as logged:
        async with sidecar_peer() as peer, on_text(reply)(peer.path) as started:
            link = await peer.connection()
            turn = peer.task(started.runtime.wake("hello"))
            await link.request()
            await link.raw(b"?" + FRAME_END)
            with pytest.raises(SendUnconfirmed):
                await turn

    assert drain(logged) == [
        (
            "agentmesh.bridge.client",
            "Sidecar connection retired: invalid sidecar reply frame",
            False,
        ),
        ("agentmesh.spawner.local", "handler failed", True),
    ]
