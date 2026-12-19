"""Pending supervised waits release priority when they cannot submit."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path

import pytest

from agentmesh.contract.envelope import decode_envelope
from agentmesh.contract.protocol import MAX_FRAME_BYTES, Delegation, encode_frame
from agentmesh.contract.spawn import SpawnContract
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.sidecar.generation import StartedRuntime
from agentmesh.spawner import presets
from tests.toolkit.clock import loop_clock
from tests.toolkit.messages import a_delivery, a_send, a_wait, an_envelope
from tests.toolkit.processes import guard_process_test
from tests.toolkit.sidecars import (
    Sidecars,
    large_delivery,
    pending_failure,
    socket_path,
    wire_peer,
)
from tests.toolkit.supervision import HeldTurns, launch, work

MARKER = "events.marker"
AGENT = SpawnContract("worker", can_talk_to=(MARKER,))


class TestSupervisedWait:
    @guard_process_test
    async def test_custom_socket_budget_keeps_a_larger_reply_backlog_connected(
        self, sidecars: Sidecars, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(
            SidecarSettings.env_var("socket_queue_bytes"), str(2 * MAX_FRAME_BYTES)
        )
        runner = HeldTurns()
        observer = await sidecars.observer(
            publish=(AGENT.subject,), subscribe=(MARKER,)
        )
        large = large_delivery(AGENT.subject)
        # Each extra wait generates at least this many bytes of queued reply.
        count = MAX_FRAME_BYTES // len(encode_frame(pending_failure(2))) + 1
        with socket_path() as path:
            async with (
                sidecars.supervise(AGENT, path, launch(runner.runtime)),
                wire_peer(path) as stalled,
                observer as broker,
            ):
                marker = await broker.subscribe(MARKER)
                await broker.flush()
                await stalled.start_wait()
                await sidecars.tasks.start_task(
                    "observer",
                    AGENT.name,
                    "permit",
                    delegates={AGENT.name: presets.notification()},
                )
                parent = (await stalled.reply()).message
                await stalled.start_wait()
                with stalled.pause_reads() as readable:
                    await sidecars.publish(large)
                    await readable.wait()
                    await stalled.send(
                        a_wait(),
                        *(a_wait(id=request_id) for request_id in range(2, count + 2)),
                        a_send(
                            id=count + 2,
                            action=Delegation(delegate_to=MARKER),
                            conversation_id=parent.conversation_id,
                            in_reply_to=parent.id,
                        ),
                    )
                    sent = decode_envelope((await marker.next(None)).payload)
                    assert sent == an_envelope(
                        id=sent.id,
                        trace_id=parent.trace_id,
                        sender=AGENT.name,
                        target=MARKER,
                        hops=1,
                        task_id=parent.task_id,
                        kind="notice",
                        done=True,
                        in_reply_to=parent.id,
                    )

    @pytest.mark.parametrize("next_consumer", ["bridge", "runtime"])
    @guard_process_test
    async def test_wait_behind_blocked_drain_yields_priority(
        self, sidecars: Sidecars, next_consumer: str
    ) -> None:
        runner = HeldTurns()
        observer = await sidecars.observer(
            publish=(AGENT.subject,), subscribe=(MARKER,)
        )
        large = large_delivery(AGENT.subject)
        next_message = work(AGENT.subject, "next")
        with socket_path() as path:
            async with (
                sidecars.supervise(AGENT, path, launch(runner.runtime)),
                wire_peer(path) as stalled,
                wire_peer(path) as fresh,
                observer as broker,
            ):
                marker = await broker.subscribe(MARKER)
                await broker.flush()
                await stalled.start_wait()
                await sidecars.tasks.start_task(
                    "observer",
                    AGENT.name,
                    "permit",
                    delegates={AGENT.name: presets.notification()},
                )
                parent = (await stalled.reply()).message
                await stalled.start_wait()
                with stalled.pause_reads() as readable:
                    await sidecars.publish(large)
                    await readable.wait()
                    await stalled.send(
                        a_wait(),
                        a_send(
                            id=2,
                            action=Delegation(delegate_to=MARKER),
                            conversation_id=parent.conversation_id,
                            in_reply_to=parent.id,
                        ),
                    )
                    sent = decode_envelope((await marker.next(None)).payload)
                    assert sent == an_envelope(
                        id=sent.id,
                        trace_id=parent.trace_id,
                        sender=AGENT.name,
                        target=MARKER,
                        hops=1,
                        task_id=parent.task_id,
                        kind="notice",
                        done=True,
                        in_reply_to=parent.id,
                    )

                    if next_consumer == "bridge":
                        await fresh.start_wait()
                    await sidecars.publish(next_message)
                    if next_consumer == "bridge":
                        assert await fresh.reply() == a_delivery(
                            message=next_message.expected()
                        )
                    else:
                        assert await runner.finish(1) == ["next"]

                assert await stalled.reply() == a_delivery(message=large.expected())
                response = await stalled.reply()
                assert (
                    response.id,
                    response.receipt.message_id,
                    response.receipt.task_id,
                ) == (2, sent.id, parent.task_id)
                later = work(AGENT.subject, "after drain")
                await sidecars.publish(later)
                assert await stalled.reply() == a_delivery(message=later.expected())

    @pytest.mark.parametrize("discard", ["expire", "disconnect"])
    @guard_process_test
    async def test_unsubmitted_head_survives_a_wait_retired_during_startup(
        self, sidecars: Sidecars, discard: str
    ) -> None:
        runner = HeldTurns()
        entering = asyncio.Event()
        ready = asyncio.Event()
        observer = await sidecars.observer(publish=(AGENT.subject,))
        message = work(AGENT.subject, "kept")

        @asynccontextmanager
        async def factory(path: Path) -> AsyncGenerator[StartedRuntime]:
            entering.set()
            await ready.wait()
            async with launch(runner.runtime)(path) as runtime:
                yield runtime

        with socket_path() as path:
            async with (
                AsyncExitStack() as service,
                observer,
                asyncio.TaskGroup() as group,
            ):
                starting = group.create_task(
                    service.enter_async_context(
                        sidecars.supervise(AGENT, path, factory)
                    )
                )
                await entering.wait()
                with loop_clock() as clock:
                    async with wire_peer(path) as old, wire_peer(path) as poller:
                        await old.start_wait(timeout=1 if discard == "expire" else None)
                        await sidecars.publish(message)
                        await poller.send(a_wait(timeout=0))
                        assert await poller.reply() == a_delivery(message=None)
                        if discard == "expire":
                            clock.advance(2)
                            assert await old.reply() == a_delivery(message=None)
                        else:
                            old.writer.write_eof()
                            assert await old.reader.read() == b""
                ready.set()
                await starting
                assert await runner.finish(1) == ["kept"]
