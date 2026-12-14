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
from agentmesh.runtimes.sandbox import RelayFailure, SandboxError
from agentmesh.runtimes.vsock import GuestStream
from tests.toolkit.guest import admitted_work
from tests.toolkit.vm.streams import exchange, pair, prepare


async def test_wrong_probe_prevents_admission():
    async with pair() as (host, peer):
        stream = GuestStream(*host)
        with pytest.raises(SandboxError, match="guest probe failed"):
            await prepare(stream, *peer, reply=b"wrong")
        assert not stream.can_start()


async def test_admission_cannot_be_replaced_or_replayed():
    async with pair() as (host, peer), pair() as (sidecar, _):
        stream = GuestStream(*host)
        await prepare(stream, *peer)
        work = await admitted_work("first")
        stream.start(work)
        with pytest.raises(SandboxError, match="unavailable"):
            stream.start(await admitted_work("second"))
        _, sink = peer
        sink.write(packet(work.admitted) + terminal(0))
        sink.write_eof()
        await stream.exchange(*sidecar)
        with pytest.raises(SandboxError, match="reused"):
            await stream.exchange(*sidecar)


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
    ("end", "error", "message"),
    [
        (packet(b"partial") + terminal(0), SandboxError, "incomplete guest exchange"),
        (packet(b"pending\n") + terminal(0), SandboxError, "incomplete guest exchange"),
        (terminal(0) * 2, SandboxError, "trailing guest data"),
        (terminal(0) + b"x", SandboxError, "trailing guest data"),
        (terminal(RelayExit.CHILD), RelayFailure, RelayExit.CHILD.name),
        (terminal(0)[:-1], SandboxError, "invalid guest stream"),
        (b"", SandboxError, "invalid guest stream"),
        (
            VM_HEADER.pack(VM_VERSION, 0, CHUNK_SIZE + 1),
            SandboxError,
            "invalid guest stream",
        ),
        (VM_HEADER.pack(VM_VERSION, 0, 0), SandboxError, "invalid guest stream"),
        (VM_HEADER.pack(VM_VERSION, 1, 99), SandboxError, "invalid guest stream"),
        (VM_HEADER.pack(VM_VERSION, 2, 1), SandboxError, "invalid guest stream"),
        (VM_HEADER.pack(0, 0, 1), SandboxError, "invalid guest stream"),
    ],
)
async def test_failed_stream_after_complete_reply(end, error, message):
    async with exchange() as (task, source, sink, requests, replies):
        sink.write(packet(b"request\n"))
        assert await requests.readline() == b"request\n"
        replies.write(b"ok\n")
        assert await source.readline() == b"ok\n"
        sink.write(end)
        sink.write_eof()
        with pytest.RaisesGroup(
            pytest.RaisesExc(error, match=message), allow_unwrapped=True
        ):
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
        assert await requests.read() == b""
