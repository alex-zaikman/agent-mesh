"""Local duplex peers for the same relay framing used over vsock."""

import asyncio
import socket
from contextlib import asynccontextmanager

from agentmesh.contract.relay import Setup, Start, packet
from agentmesh.runtimes.vsock import GuestStream
from agentmesh.sidecar.sandbox import endpoint
from tests.toolkit.guest import admitted_work
from tests.toolkit.processes import HUNG_TEST_GUARD


@asynccontextmanager
async def pair():
    a, b = socket.socketpair()
    async with endpoint(a) as local, endpoint(b) as remote:
        yield local, remote


@asynccontextmanager
async def exchange(*, admit=True):
    async with (
        asyncio.timeout(HUNG_TEST_GUARD),
        pair() as (host, (source, sink)),
        pair() as (sidecar, client),
    ):
        stream = GuestStream(*host)
        work = await admitted_work("wake")
        async with asyncio.TaskGroup() as group:
            prepared = group.create_task(stream.prepare(("/bin/worker",)))
            setup = Setup.model_validate_json(await source.readline())
            for byte in packet(setup.probe):
                sink.write(bytes([byte]))
                await asyncio.sleep(0)
            await prepared
        stream.start(work)
        task = asyncio.create_task(stream.exchange(*sidecar))
        try:
            assert Start.model_validate_json(await source.readline()) == work
            if admit:
                sink.write(packet(work.admitted))
            yield task, source, sink, *client
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
