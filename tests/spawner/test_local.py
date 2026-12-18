"""A text agent must be an async function, refused at spawn time."""

from __future__ import annotations

import pytest

from agentmesh.spawner import on_text


def test_a_plain_function_is_rejected_before_spawn() -> None:
    def handle(_text: str) -> None:
        return None

    with pytest.raises(TypeError, match="handler must be an async function"):
        on_text(handle)  # pyrefly: ignore[bad-argument-type]
