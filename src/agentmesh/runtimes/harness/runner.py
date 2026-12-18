"""One bounded invocation per delivery, with explicit task sessions."""

from __future__ import annotations

import asyncio
import json
import logging
import math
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
from agentmesh.telemetry import context as ot
from agentmesh.telemetry import names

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

            await asyncio.gather(drain(process.stdout), child.stop(process))

        await join_shutdown(asyncio.create_task(cleanup()))


def record_usage(agent: str, result: TurnResult) -> None:
    span = trace.get_current_span()
    if isinstance(result.usage, dict):
        for direction, key, attribute in (
            ("input", "input_tokens", names.INPUT),
            ("output", "output_tokens", names.OUTPUT),
            ("cached", "cached_input_tokens", names.CACHED),
        ):
            value = result.usage.get(key)
            if direction == "cached" and value is None:
                value = result.usage.get("cache_read_input_tokens")
            if type(value) is int and 0 <= value < 2**63:
                span.set_attribute(attribute, value)
                ot.counter(names.TOKENS).add(
                    value, {names.AGENT: agent, names.DIRECTION: direction}
                )
    if (
        isinstance(result.cost, (float, int))
        and 0 <= result.cost < 2**63
        and math.isfinite(result.cost)
    ):
        span.set_attribute(names.COST, float(result.cost))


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
        if gate and launch.agent_telemetry_endpoint:
            raise ValueError("app-server cannot export agent telemetry")
        self.gate = gate
        self.report = report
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
        result = None
        try:
            args = (
                self.command.server_args
                if self.gate
                else self.command.arguments(previous)
            )
            if not args:
                raise ValueError("missing harness driver")
            child = Child(
                (str(self.launch.executable), *args),
                self.launch.env,
                2,
                cwd=self.launch.workspace,
                group=True,
                propagate=self.command.propagate and not self.gate,
                telemetry_env=self.command.telemetry_env if not self.gate else None,
            )
            if self.gate:
                assert self.report
                session = await app_server(
                    child,
                    self.launch.workspace,
                    data,
                    previous,
                    delivery,
                    self.gate,
                    self.report,
                )
            else:
                output = await invoke(child, data)
                result = self.command.read_session(output)
                session = result.session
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
        if result is not None:
            record_usage(self.launch.name, result)
        updated = self.sessions | {key: session}
        self._save(updated)
        self.sessions = updated
        if self.observer:
            try:
                self.observer(delivery, payload)
            except Exception:  # noqa: BLE001 - isolate provider and observer failures
                logger.warning("turn observer failed")
