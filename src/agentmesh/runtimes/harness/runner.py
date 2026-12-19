"""One bounded invocation per delivery, with explicit task sessions."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from collections.abc import Callable
from pathlib import Path
from tempfile import NamedTemporaryFile

from opentelemetry import trace

from agentmesh.contract.protocol import MAX_FRAME_BYTES
from agentmesh.contract.trace import WAKE_DELIVERY_FIELD, DeliveryContext
from agentmesh.logs.context import current_delivery
from agentmesh.proc.child import drain
from agentmesh.runtimes.harness.api import Command, Launch, TurnResult
from agentmesh.runtimes.harness.native import Gate, Report, app_server
from agentmesh.runtimes.launch import Child
from agentmesh.runtimes.lifecycle import join_shutdown
from agentmesh.telemetry import instruments, names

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


async def invoke(child: Child, data: bytes) -> bytes:
    process, stdout, stdin = await child.spawn_piped()
    reader = asyncio.create_task(_output(stdout))
    try:
        stdin.write(data)
        stdin.close()
        output = await reader
        await stdin.wait_closed()
        if await process.wait():
            raise ValueError("CLI exited unsuccessfully")
        return output
    finally:

        async def cleanup() -> None:
            if not reader.done():
                reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)

            await asyncio.gather(drain(stdout), child.stop(process))

        await join_shutdown(asyncio.create_task(cleanup()))


def record_usage(agent: str, result: TurnResult) -> None:
    span = trace.get_current_span()
    for direction, value, attribute in (
        ("input", result.usage.get("input_tokens"), names.INPUT),
        ("output", result.usage.get("output_tokens"), names.OUTPUT),
        ("cached", result.usage.get("cached_input_tokens"), names.CACHED),
    ):
        if value is not None:
            span.set_attribute(attribute, value)
            instruments.counter(names.TOKENS).add(
                value, {names.AGENT: agent, names.DIRECTION: direction}
            )
    if result.cost is not None:
        span.set_attribute(names.COST, result.cost)


class Runner:
    def __init__(
        self,
        launch: Launch,
        command: Command,
        state: Path,
        digest: str,
        observer: Observer | None,
        *,
        fresh: bool = False,
        gate: Gate | None = None,
        report: Report | None = None,
    ) -> None:
        self.launch = launch
        self.approval: tuple[Gate, Report] | None = None
        if gate is not None:
            if launch.agent_telemetry_endpoint:
                raise ValueError("app-server cannot export agent telemetry")
            if report is None:
                raise ValueError("approval gate requires a reporter")
            self.approval = gate, report
        self.command = command
        self.observer = observer
        self.path = state / "sessions.json"
        self.digest = digest
        self.sessions: dict[str, str] = {}
        self.context_lost = self.path.exists()
        if self.context_lost and not fresh:
            saved = json.loads(self.path.read_bytes())
            if saved["digest"] == digest:
                self.sessions = saved["sessions"]
                self.context_lost = False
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
            result = await self._invoke(delivery, data, previous)
            self._validate_session(result.session, previous)
        except Exception:  # noqa: BLE001 - isolate provider and observer failures
            if previous:
                raise HarnessResumeError("session restoration failed") from None
            raise RuntimeError("harness turn failed") from None
        if self.approval is None:
            record_usage(self.launch.name, result)
        updated = self.sessions | {key: result.session}
        self._save(updated)
        self.sessions = updated
        self._notify(delivery, payload)

    def _child(self, previous: str | None) -> Child:
        args = (
            self.command.server_args
            if self.approval
            else self.command.arguments(previous)
        )
        if not args:
            raise ValueError("missing harness driver")
        return Child(
            (str(self.launch.executable), *args),
            self.launch.env,
            2,
            cwd=self.launch.workspace,
            group=True,
            propagate=self.command.propagate and not self.approval,
            telemetry_env=self.command.telemetry_env if not self.approval else None,
        )

    async def _invoke(
        self, delivery: DeliveryContext, data: bytes, previous: str | None
    ) -> TurnResult:
        child = self._child(previous)
        if self.approval is None:
            return self.command.read_session(await invoke(child, data))
        session = await app_server(
            child, self.launch.workspace, data, previous, delivery, *self.approval
        )
        return TurnResult(session, {})

    @staticmethod
    def _validate_session(session: str, previous: str | None) -> None:
        if (
            not isinstance(session, str)
            or not session.strip()
            or session.startswith("-")
            or (previous and previous != session)
        ):
            raise ValueError("invalid CLI session")

    def _notify(self, delivery: DeliveryContext, payload: str) -> None:
        if self.observer:
            try:
                self.observer(delivery, payload)
            except Exception:  # noqa: BLE001 - isolate provider and observer failures
                logger.warning("turn observer failed")
