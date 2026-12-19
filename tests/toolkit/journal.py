"""Drive changes at the actual task journal commit boundary."""

import asyncio
import threading
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager

from sqlalchemy import event

from agentmesh.contract.envelope import MAX_ENVELOPE_BYTES
from agentmesh.contract.protocol import Send
from agentmesh.sidecar.publication import PublicationScope
from agentmesh.sidecar.state import LinkGeneration, Reserved
from agentmesh.sidecar.tasks import Outcome, Tasks
from tests.toolkit.conversations import WORKER
from tests.toolkit.processes import HUNG_TEST_GUARD


@asynccontextmanager
async def hold_commit(tasks: Tasks) -> AsyncGenerator[asyncio.Event]:
    engine = tasks._journal._engine
    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    release = threading.Event()

    @event.listens_for(engine, "commit")
    def pause(_connection: object) -> None:
        loop.call_soon_threadsafe(entered.set)
        if not release.wait(HUNG_TEST_GUARD):
            raise TimeoutError("journal commit was not released")

    try:
        yield entered
    finally:
        release.set()
        # Remove only after the writer has returned from the listener.
        async with tasks._lock:
            event.remove(engine, "commit", pause)


async def reserve_during_commit(
    owner: Tasks, request: Send, change: Callable[[], None]
) -> Reserved | Outcome:
    async def publish() -> Reserved | Outcome:
        with PublicationScope(LinkGeneration(), (), MAX_ENVELOPE_BYTES) as scope:
            return await owner.reserve(request, WORKER, lambda: True, publication=scope)

    async with (
        asyncio.timeout(HUNG_TEST_GUARD),
        asyncio.TaskGroup() as group,
        hold_commit(owner) as writing,
    ):
        pending = group.create_task(publish())
        await writing.wait()
        change()
    return pending.result()
