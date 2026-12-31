"""A Python text agent receives messages; deliveries and failures are reported."""

from __future__ import annotations

import asyncio
import logging
import shutil
from dataclasses import replace
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from opentelemetry import trace

from agentmesh.bridge.client import BridgeClient, connect
from agentmesh.bridge.errors import BridgeClosed, SendUnconfirmed
from agentmesh.spawner import (
    AgentNotice,
    Kind,
    NoticeKind,
    Received,
    SpawnContract,
    on_text,
    open_mesh,
    presets,
)
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.harnesses import Harnesses
from tests.toolkit.logs import drain, summary, warnings
from tests.toolkit.servers import pinned

if TYPE_CHECKING:
    from agentmesh.spawner.local import TextHandler
    from tests.toolkit.telemetry import Capture

pytest_plugins = ["tests.toolkit.telemetry"]
TASK_LOGGER = "agentmesh.sidecar.tasks"
HANDLER_FAILED = ("agentmesh.spawner.local", "handler failed", True)
HELD_REPLY = "held reply"


async def test_text_agent_gets_the_text_and_the_observer_sees_the_delivery() -> None:
    seen: list[tuple[str, str, str, str]] = []
    texts: asyncio.Queue[str] = asyncio.Queue()

    def observe(recipient: str, message: Received) -> None:
        seen.append((message.sender, recipient, message.kind, message.payload))

    async def take(text: str) -> None:
        texts.put_nowait(text)

    async with open_mesh(pinned(), on_message=observe) as mesh:
        source = await mesh.spawn(SpawnContract("source", ["sink"]), on_text(take))
        await mesh.spawn(SpawnContract("sink"), on_text(take))
        await mesh.start_task(
            source, "sink", "hello sink", conversation=presets.notification()
        )

        assert (await texts.get(), seen) == (
            "hello sink",
            [("source", "sink", Kind.NOTICE, "hello sink")],
        )


async def test_observer_sees_a_wait_claimed_delivery_once_without_counting_a_wake(
    caplog: pytest.LogCaptureFixture,
) -> None:
    seen: list[tuple[str, str, str, str]] = []
    answered: asyncio.Future[str] = asyncio.get_running_loop().create_future()

    def observe(recipient: str, message: Received) -> None:
        seen.append((message.sender, recipient, message.kind, message.payload))

    async def ask_worker(text: str, bridge: BridgeClient) -> None:
        await bridge.delegate("worker", text)
        reply = await bridge.wait()
        answered.set_result("" if reply is None else reply.payload)

    async def reverse(text: str, bridge: BridgeClient) -> None:
        await bridge.reply(Kind.RESULT, text[::-1])

    with caplog.at_level(logging.INFO, logger=TASK_LOGGER):
        async with open_mesh(pinned(), on_message=observe) as mesh:
            source = await mesh.spawn(
                SpawnContract("source", ["requester"]), on_text(idle)
            )
            await mesh.spawn(
                SpawnContract("requester", ["worker"]), on_text(ask_worker)
            )
            await mesh.spawn(SpawnContract("worker", ["requester"]), on_text(reverse))
            await mesh.start_task(
                source,
                "requester",
                "drawer",
                conversation=presets.request_reply(),
                delegates={"requester": presets.request_reply()},
            )
            reply = await answered

        summary = [record for record in caplog.records if record.msg == "task summary"][
            -1
        ]

    assert (reply, seen, summary.wakes) == (
        "reward",
        [
            ("source", "requester", Kind.REQUEST, "drawer"),
            ("requester", "worker", Kind.REQUEST, "drawer"),
            ("worker", "requester", Kind.RESULT, "reward"),
        ],
        2,
    )


async def test_a_failing_observer_is_logged_and_delivery_continues(
    caplog: pytest.LogCaptureFixture,
    recording: Capture,
) -> None:
    received: list[str] = []
    observed: list[trace.SpanContext] = []

    def observe(_recipient: str, message: Received) -> None:
        observed.append(trace.get_current_span().get_span_context())
        raise RuntimeError(f"observer failed on {message.payload}")

    async def take(text: str) -> None:
        received.append(text)

    with caplog.at_level(logging.WARNING, logger=TASK_LOGGER):
        async with open_mesh(pinned(), on_message=observe) as mesh:
            source = await mesh.spawn(SpawnContract("source", ["sink"]), on_text(take))
            await mesh.spawn(SpawnContract("sink"), on_text(take))
            receipt = await mesh.start_task(
                source, "sink", "still here", conversation=presets.notification()
            )
            (delivery,) = await recording.ended("process agent.sink", receipt.trace_id)

    assert received == ["still here"]
    assert observed == [delivery.context]
    assert delivery.status.status_code != trace.StatusCode.ERROR
    recording.assert_absent(received[0])
    logged_warnings = [
        r.getMessage()
        for r in caplog.records
        if r.name == TASK_LOGGER and r.levelno >= logging.WARNING
    ]
    assert logged_warnings == ["message observer failed"]


async def test_a_handler_with_bound_keyword_options_still_gets_only_the_text() -> None:
    texts: asyncio.Queue[str] = asyncio.Queue()

    async def take(text: str, *, prefix: str) -> None:
        texts.put_nowait(prefix + text)

    async with open_mesh(pinned()) as mesh:
        source = await mesh.spawn(SpawnContract("source", ["sink"]), on_text(idle))
        await mesh.spawn(SpawnContract("sink"), on_text(partial(take, prefix="got ")))
        await mesh.start_task(
            source, "sink", "this", conversation=presets.notification()
        )
        assert await texts.get() == "got this"


async def fail(_text: str) -> None:
    raise ValueError("handler bug")


async def idle(_text: str) -> None:
    return None


async def test_an_unobserved_handler_failure_is_logged_with_its_traceback() -> None:
    with warnings() as logged:
        async with open_mesh(pinned()) as mesh:
            source = await mesh.spawn(SpawnContract("source", ["sink"]), on_text(idle))
            await mesh.spawn(SpawnContract("sink"), on_text(fail))
            await mesh.start_task(
                source, "sink", "boom", conversation=presets.notification()
            )
            records = [summary(await logged.get()) for _ in range(2)]

    assert records == [
        HANDLER_FAILED,
        ("agentmesh.spawner.agent", "turn_failed (ValueError)", False),
    ]


async def test_an_observed_handler_failure_reaches_the_callback_and_is_not_repeated() -> (
    None
):
    notices: asyncio.Queue[AgentNotice] = asyncio.Queue()

    with warnings() as logged:
        async with open_mesh(pinned()) as mesh:
            source = await mesh.spawn(SpawnContract("source", ["sink"]), on_text(idle))
            await mesh.spawn(
                SpawnContract("sink"), on_text(fail), on_notice=notices.put_nowait
            )
            await mesh.start_task(
                source, "sink", "boom", conversation=presets.notification()
            )
            notice = (await notices.get()).notice

    assert (
        notice.kind,
        notice.reason,
        drain(logged),
    ) == (NoticeKind.TURN_FAILED, "ValueError", [HANDLER_FAILED])


async def close_mid_reply(relay: BrokerRelay, reply: TextHandler) -> None:
    """Close the mesh while the broker has yet to confirm the sink's reply."""
    async with open_mesh(pinned()) as mesh:
        source = await mesh.spawn(SpawnContract("source", ["sink"]), on_text(idle))
        await mesh.spawn(SpawnContract("sink", ["source"]), on_text(reply))
        relay.hold_request = HELD_REPLY.encode()
        relay.release.clear()
        await mesh.start_task(
            source, "sink", "hello", conversation=presets.request_reply()
        )
        await relay.held.wait()


async def test_a_mesh_closed_mid_reply_logs_no_handler_failure(
    broker_relay: BrokerRelay,
) -> None:
    cut_short: list[SendUnconfirmed] = []

    async def reply(_text: str, bridge: BridgeClient) -> None:
        try:
            await bridge.reply(Kind.RESULT, HELD_REPLY)
        except SendUnconfirmed as error:
            cut_short.append(error)
            raise

    with warnings() as logged:
        await close_mid_reply(broker_relay, reply)

    assert (
        [type(error.reason) for error in cut_short],
        drain(logged),
    ) == ([BridgeClosed], [])


async def test_a_mesh_closed_during_a_wait_logs_no_handler_failure() -> None:
    waiting = asyncio.Event()
    cut_short: list[BridgeClosed] = []

    async def wait(_text: str, bridge: BridgeClient) -> None:
        waiting.set()
        try:
            await bridge.wait()
        except BridgeClosed as error:
            cut_short.append(error)
            raise

    with warnings() as logged:
        async with open_mesh(pinned()) as mesh:
            source = await mesh.spawn(SpawnContract("source", ["sink"]), on_text(idle))
            await mesh.spawn(SpawnContract("sink"), on_text(wait))
            await mesh.start_task(
                source, "sink", "hello", conversation=presets.notification()
            )
            await waiting.wait()

    assert (
        len(cut_short),
        drain(logged),
    ) == (1, [])


async def test_a_handler_bug_after_the_bridge_closes_is_logged_with_its_traceback(
    broker_relay: BrokerRelay,
) -> None:
    closed: list[bool] = []

    async def reply(_text: str, bridge: BridgeClient) -> None:
        try:
            await bridge.reply(Kind.RESULT, HELD_REPLY)
        except SendUnconfirmed:
            closed.append(bridge.closed)
            await fail(HELD_REPLY)

    with warnings() as logged:
        await close_mid_reply(broker_relay, reply)

    assert (closed, drain(logged)) == ([True], [HANDLER_FAILED])


async def test_a_closed_connection_is_logged_while_the_agents_own_bridge_is_open(
    tmp_path: Path,
) -> None:
    async def dial(_text: str, _bridge: BridgeClient) -> None:
        async with connect(tmp_path / "missing.sock"):
            pass

    with warnings() as logged:
        async with open_mesh(pinned()) as mesh:
            source = await mesh.spawn(SpawnContract("source", ["sink"]), on_text(idle))
            await mesh.spawn(SpawnContract("sink"), on_text(dial))
            await mesh.start_task(
                source, "sink", "hello", conversation=presets.notification()
            )
            records = [summary(await logged.get()) for _ in range(2)]

    assert records == [
        HANDLER_FAILED,
        ("agentmesh.spawner.agent", "turn_failed (BridgeClosed)", False),
    ]


async def test_an_unobserved_cli_failure_is_logged_without_a_traceback(
    tmp_path: Path,
) -> None:
    failing = Path(shutil.which("false") or "/usr/bin/false")
    config = replace(Harnesses(tmp_path).config("sink"), executable=failing)

    with warnings() as logged:
        async with open_mesh(pinned()) as mesh:
            source = await mesh.spawn(SpawnContract("source", ["sink"]), on_text(idle))
            await mesh.spawn_harness(
                SpawnContract("sink"), harness="codex", config=config
            )
            await mesh.start_task(
                source, "sink", "boom", conversation=presets.notification()
            )
            record = summary(await logged.get())

    assert (record, logged.qsize()) == (
        ("agentmesh.spawner.agent", "turn_failed (RuntimeError)", False),
        0,
    )
