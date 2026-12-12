"""Waits are connection-local and commit at Unix delivery."""

from __future__ import annotations

from contextlib import suppress

import pytest

from agentmesh.contract.protocol import (
    FRAME_END,
    MAX_FRAME_BYTES,
    Delivery,
    FailureCode,
    encode_frame,
)
from agentmesh.contract.spawn import SpawnContract
from tests.toolkit.clock import loop_clock
from tests.toolkit.messages import a_delivery, a_failure, a_wait
from tests.toolkit.sidecars import Sidecars, large_delivery, pending_failure, wire_peer
from tests.toolkit.supervision import Work

AGENT = SpawnContract("worker")
INVALID_FRAME = a_failure(
    id=None, code=FailureCode.INVALID_REQUEST, detail="invalid request frame"
)


class TestWait:
    async def test_expiry_releases_the_wait_without_consuming_the_next_message(
        self, sidecars: Sidecars
    ) -> None:
        observer = await sidecars.observer(publish=(AGENT.subject,))
        message = Work(AGENT.subject, "hello")
        async with (
            sidecars.serve(AGENT) as path,
            wire_peer(path) as unix,
            observer,
        ):
            with loop_clock() as clock:
                await unix.start_wait(timeout=1)
                clock.advance(2)
                assert await unix.reply() == a_delivery(id=1, message=None)

            await sidecars.publish(message)
            await unix.send(a_wait(id=1, timeout=0))
            reply = await unix.reply()
            while reply == a_delivery(id=1, message=None):
                await unix.send(a_wait(id=1, timeout=0))
                reply = await unix.reply()
            assert reply == a_delivery(id=1, message=message.expected())

    @pytest.mark.parametrize(
        "frame, half_close",
        [
            (b"not JSON\n", False),
            (b" " * MAX_FRAME_BYTES + FRAME_END, False),
            (b'{"type":"wait"', True),
        ],
        ids=["invalid JSON", "oversized frame", "truncated frame"],
    )
    async def test_unreadable_frame_is_uncorrelated_and_retires_the_socket(
        self, sidecars: Sidecars, frame: bytes, half_close: bool
    ) -> None:
        async with sidecars.serve(AGENT) as path, wire_peer(path) as unix:
            await unix.raw(frame)
            if half_close:
                unix.writer.write_eof()
            assert await unix.reply() == INVALID_FRAME
            assert await unix.reader.read() == b""

    async def test_duplicate_active_id_retires_only_its_socket(
        self, sidecars: Sidecars
    ) -> None:
        async with sidecars.serve(AGENT) as path, wire_peer(path) as unix:
            await unix.send(a_wait(), a_wait(timeout=0))
            assert await unix.reply() == INVALID_FRAME
            assert await unix.reader.read() == b""

            async with wire_peer(path) as replacement:
                await replacement.send(a_wait(timeout=0))
                assert await replacement.reply() == a_delivery(message=None)

    async def test_eof_leaves_unsubmitted_delivery_for_a_new_socket(
        self, sidecars: Sidecars
    ) -> None:
        observer = await sidecars.observer(publish=(AGENT.subject,))
        large = large_delivery(AGENT.subject)
        next_message = Work(AGENT.subject, "hello")
        async with sidecars.serve(AGENT) as path, observer as broker:
            async with wire_peer(path) as stalled:
                with stalled.pause_reads() as readable:
                    await stalled.send(a_wait())
                    await sidecars.publish(large)
                    await broker.flush()
                    await readable.wait()
                    await stalled.send(a_wait())
                    await sidecars.publish(next_message)
                    await broker.flush()
                    stalled.writer.write_eof()
                # The first large delivery was submitted, but the stalled
                # transport couldn't drain it or take the next envelope.
                assert len(await stalled.reader.read()) < len(
                    encode_frame(
                        Delivery(
                            id=1,
                            message=large.expected().model_copy(
                                update={"conversation_id": large.id}
                            ),
                        )
                    )
                )

            async with wire_peer(path) as fresh:
                await fresh.send(a_wait())
                assert await fresh.reply() == a_delivery(
                    message=next_message.expected()
                )
                await fresh.send(a_wait(timeout=0))
                assert await fresh.reply() == a_delivery(message=None)

    async def test_saturated_replies_retire_only_the_nonreading_socket(
        self, sidecars: Sidecars
    ) -> None:
        observer = await sidecars.observer(publish=(AGENT.subject,))
        large = large_delivery(AGENT.subject)
        async with sidecars.serve(AGENT) as path, observer as broker:
            async with wire_peer(path) as stalled:
                with stalled.pause_reads() as readable:
                    await stalled.send(a_wait())
                    await sidecars.publish(large)
                    await broker.flush()
                    await readable.wait()
                    refusal = pending_failure(MAX_FRAME_BYTES)
                    count = MAX_FRAME_BYTES // len(encode_frame(refusal)) + 2_000
                    with suppress(OSError):
                        await stalled.send(
                            *(a_wait(id=index) for index in range(2, count))
                        )
                with suppress(BrokenPipeError, ConnectionResetError):
                    assert len(await stalled.reader.read()) < len(
                        encode_frame(
                            Delivery(
                                id=1,
                                message=large.expected().model_copy(
                                    update={"conversation_id": large.id}
                                ),
                            )
                        )
                    )

            async with wire_peer(path) as healthy:
                await healthy.send(a_wait(timeout=0))
                assert await healthy.reply() == a_delivery(message=None)
