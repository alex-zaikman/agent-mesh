"""A terminal VM record alone cannot settle an exchange."""

import pytest

from agentmesh.contract.relay import (
    CHUNK_SIZE,
    VM_HEADER,
    VM_VERSION,
    RelayExit,
    packet,
    terminal,
)
from agentmesh.runtimes.sandbox import SandboxError
from tests.toolkit.vm.streams import exchange


async def test_final_reply_drains_before_clean_eof():
    async with exchange() as (task, source, sink, requests, replies):
        sink.write(packet(b"re") + packet(b"quest\n"))
        assert await requests.readline() == b"request\n"
        replies.write(b"ok\n")
        assert await source.readline() == b"ok\n"
        sink.write(terminal(0))
        sink.write_eof()
        await task


@pytest.mark.parametrize(
    "end",
    [
        packet(b"partial") + terminal(0),
        packet(b"pending\n") + terminal(0),
        terminal(0) * 2,
        terminal(0) + b"x",
        terminal(RelayExit.CHILD),
        terminal(0)[:-1],
        b"",
        VM_HEADER.pack(VM_VERSION, 0, CHUNK_SIZE + 1),
        VM_HEADER.pack(VM_VERSION, 1, 99),
        VM_HEADER.pack(0, 0, 1),
    ],
)
async def test_failed_stream_after_complete_reply(end):
    async with exchange() as (task, source, sink, requests, replies):
        sink.write(packet(b"request\n"))
        assert await requests.readline() == b"request\n"
        replies.write(b"ok\n")
        assert await source.readline() == b"ok\n"
        sink.write(end)
        sink.write_eof()
        with pytest.raises((SandboxError, ExceptionGroup)):
            await task


async def test_partial_reply_is_not_drained():
    async with exchange() as (task, source, sink, requests, replies):
        sink.write(packet(b"request\n"))
        await requests.readline()
        replies.write(b"ok\nx")
        assert await source.readexactly(4) == b"ok\nx"
        sink.write(terminal(0))
        sink.write_eof()
        with pytest.raises(SandboxError, match="incomplete"):
            await task


async def test_no_data_forwarded_without_admission():
    async with exchange(admit=False) as (task, _, sink, requests, _):
        sink.write(packet(b"early\n"))
        with pytest.raises(SandboxError, match="admission"):
            await task
        assert not requests.at_eof()
