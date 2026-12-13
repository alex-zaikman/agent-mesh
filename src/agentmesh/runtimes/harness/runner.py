"""One bounded invocation per delivery, with explicit task sessions."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from collections.abc import Callable
from pathlib import Path
from tempfile import NamedTemporaryFile

from agentmesh.contract.protocol import MAX_FRAME_BYTES
from agentmesh.contract.trace import WAKE_DELIVERY_FIELD, DeliveryContext
from agentmesh.logs.context import current_delivery
from agentmesh.runtimes.harness.api import Command, Launch
from agentmesh.runtimes.launch import Child
from agentmesh.runtimes.lifecycle import join_shutdown

logger = logging.getLogger(__name__)
type Observer = Callable[[DeliveryContext, str], None]


class HarnessResumeError(RuntimeError):
    """The provider did not confirm the requested session."""


def atomic_write(path: Path, data: str) -> None:
    with NamedTemporaryFile(
        dir=path.parent, delete_on_close=False, mode="w", encoding="utf-8"
    ) as file:
        file.write(data)
        file.close()
        os.replace(file.name, path)


def encode(delivery: DeliveryContext, payload: str) -> bytes:
    return json.dumps(
        {WAKE_DELIVERY_FIELD: delivery.model_dump(mode="json"), "payload": payload},
        ensure_ascii=False,
    ).encode()


async def _output(stream: asyncio.StreamReader) -> bytes:
    result = bytearray()
    while chunk := await stream.read(65536):
        result.extend(chunk)
        if len(result) > MAX_FRAME_BYTES:
            raise ValueError("CLI output limit exceeded")
    return bytes(result)


async def _invoke(child: Child, data: bytes) -> bytes:
    process = await child.spawn(
        asyncio.subprocess.PIPE, asyncio.subprocess.PIPE, one_shot=True
    )
    assert process.stdin and process.stdout
    reader = asyncio.create_task(_output(process.stdout))
    try:
        process.stdin.write(data)
        process.stdin.close()
        output = await reader
        await process.stdin.wait_closed()
        if await process.wait():
            raise ValueError("CLI exited unsuccessfully")
        return output
    finally:

        async def cleanup() -> None:
            assert process.stdout
            if not reader.done():
                reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)

            async def discard() -> None:
                assert process.stdout
                while await process.stdout.read(65536):
                    pass

            await asyncio.gather(discard(), child.stop(process))

        await join_shutdown(asyncio.create_task(cleanup()))


class Runner:
    def __init__(
        self,
        launch: Launch,
        command: Command,
        state: Path,
        digest: str,
        observer: Observer | None,
    ) -> None:
        self.launch = launch
        self.command = command
        self.observer = observer
        self.path = state / "sessions.json"
        self.digest = digest
        self.sessions: dict[str, str] = {}
        self.context_lost = False
        if self.path.exists():
            saved = json.loads(self.path.read_bytes())
            if saved["digest"] == digest:
                self.sessions = saved["sessions"]
            else:
                self.context_lost = True
        self._save(self.sessions)

    def _save(self, sessions: dict[str, str]) -> None:
        atomic_write(
            self.path, json.dumps({"digest": self.digest, "sessions": sessions})
        )

    async def turn(self, payload: str) -> None:
        delivery = current_delivery()
        if delivery is None:
            raise ValueError("delivery required")
        key = str(delivery.task_id)
        previous = self.sessions.get(key)
        data = (self.command.encode_input or encode)(delivery, payload)
        if len(data) > MAX_FRAME_BYTES:
            raise ValueError("CLI input limit exceeded")
        data.decode()
        try:
            child = Child(
                (str(self.launch.executable), *self.command.arguments(previous)),
                self.launch.env,
                2,
                cwd=self.launch.workspace,
            )
            output = await _invoke(child, data)
            session = self.command.read_session(output)
            if (
                not isinstance(session, str)
                or not session.strip()
                or session.startswith("-")
                or (previous and previous != session)
            ):
                raise ValueError("invalid CLI session")
        except Exception:  # noqa: BLE001 - isolate provider and observer failures
            if previous:
                raise HarnessResumeError("session restoration failed") from None
            raise RuntimeError("harness turn failed") from None
        updated = self.sessions | {key: session}
        self._save(updated)
        self.sessions = updated
        if self.observer:
            try:
                self.observer(delivery, payload)
            except Exception:  # noqa: BLE001 - isolate provider and observer failures
                logger.warning("turn observer failed")
