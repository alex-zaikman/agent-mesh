"""An in-process turn awaits an async handler after the model accepts the payload."""

from __future__ import annotations

import pytest
from pydantic import BaseModel, ConfigDict, ValidationError

from agentmesh.runtimes.handler import InProcessRuntime, in_process
from tests.toolkit.checks import failure_types


class Note(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    text: str


class TestInProcessRuntime:
    async def test_invalid_json_is_rejected_and_the_next_turn_runs(self) -> None:
        received: list[Note] = []

        async def take(note: Note) -> None:
            received.append(note)

        runtime = InProcessRuntime(Note, take)
        await runtime.start()
        await runtime.wake('{"text": "one"}')
        with pytest.raises(ValidationError) as caught:
            await runtime.wake('{"text": 1}')
        await runtime.wake('{"text": "two"}')

        assert (received, failure_types(caught.value)) == (
            [Note(text="one"), Note(text="two")],
            ["string_type"],
        )

    async def test_handler_exception_is_raised_and_the_next_turn_runs(self) -> None:
        received: list[Note] = []

        async def take(note: Note) -> None:
            received.append(note)
            if note.text == "bad":
                raise RuntimeError("bad turn")

        runtime = InProcessRuntime(Note, take)
        await runtime.start()
        with pytest.raises(RuntimeError, match="bad turn"):
            await runtime.wake('{"text": "bad"}')
        await runtime.wake('{"text": "good"}')

        assert received == [Note(text="bad"), Note(text="good")]

    def test_plain_function_is_rejected(self) -> None:
        def handle(_note: Note) -> None:
            return None

        with pytest.raises(TypeError, match="handler must be an async function"):
            in_process(Note)(handle)
