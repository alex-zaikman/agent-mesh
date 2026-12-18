"""An optional outbound operator connection, independent of agent delivery."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from functools import lru_cache
from weakref import WeakSet, ref

from opentelemetry import metrics

from agentmesh.broker.directory import Directory
from agentmesh.bus import advisories
from agentmesh.bus.client import Connection, Subscription, connect
from agentmesh.bus.errors import BusError
from agentmesh.contract.subjects import CONSUMER_ADVISORIES, MESH_STREAM
from agentmesh.telemetry import instruments, names

logger = logging.getLogger(__name__)

POLL_SECONDS = 5
type WaitForPoll = Callable[[float], Awaitable[None]]


class Snapshot:
    def __init__(self) -> None:
        self.values: dict[str, list[metrics.Observation]] = {}

    async def refresh(self, bus: Connection, directory: Directory) -> None:
        messages, size = await advisories.stream_state(bus, POLL_SECONDS)
        stream = {names.STREAM: MESH_STREAM}
        values = {
            names.MESSAGES: [metrics.Observation(messages, stream)],
            names.BYTES: [metrics.Observation(size, stream)],
            names.PENDING: [],
            names.ACK_PENDING: [],
        }
        for subject, consumer in directory.consumer_pairs():
            pending, ack, _ = await advisories.consumer_state(
                bus, subject, consumer, POLL_SECONDS
            )
            attrs = {**stream, names.CONSUMER: consumer}
            values[names.PENDING].append(metrics.Observation(pending, attrs))
            values[names.ACK_PENDING].append(metrics.Observation(ack, attrs))
        self.values = values


# A meter keeps only the first callback for each gauge. Never retain its provider.
@lru_cache(maxsize=1)
def snapshots(owner: ref[metrics.Meter]) -> WeakSet[Snapshot]:
    live: WeakSet[Snapshot] = WeakSet()
    meter = owner()
    if meter is None:
        raise ReferenceError("telemetry meter released before gauge registration")
    for name in (names.PENDING, names.ACK_PENDING, names.MESSAGES, names.BYTES):
        meter.create_observable_gauge(
            name,
            callbacks=[
                lambda _, key=name: [
                    sample
                    for snapshot in live
                    for sample in snapshot.values.get(key, ())
                ]
            ],
        )
    return live


async def count(sub: Subscription) -> None:
    while True:
        if event := advisories.decode(await sub.next(None)):
            instruments.counter(names.ADVISORIES).add(
                1, {names.EVENT: event.event, names.STREAM: event.stream}
            )


async def observe(
    url: str,
    directory: Directory,
    ready: asyncio.Event,
    live: WeakSet[Snapshot],
    wait_for_poll: WaitForPoll,
) -> None:
    credential = directory.operator_credential()
    snapshot = Snapshot()
    live.add(snapshot)
    try:
        async with (
            connect(
                url,
                user=credential.user,
                password=credential.password,
                inbox_prefix=credential.inbox_prefix,
                bounded_close=True,
            ) as bus,
            asyncio.TaskGroup() as group,
        ):
            for subject in CONSUMER_ADVISORIES:
                group.create_task(count(await bus.subscribe(subject)))
            await bus.flush()
            ready.set()
            while True:
                try:
                    await snapshot.refresh(bus, directory)
                except BusError:
                    if snapshot.values:
                        logger.warning("JetStream metrics unavailable")
                    snapshot.values = {}
                await wait_for_poll(POLL_SECONDS)
    except* BusError:
        logger.warning("JetStream metrics observer stopped")
    finally:
        live.discard(snapshot)
        ready.set()


@asynccontextmanager
async def monitor(
    enabled: bool,
    url: str,
    directory: Directory,
    *,
    wait_for_poll: WaitForPoll = asyncio.sleep,
) -> AsyncGenerator[None]:
    meter = instruments.installed_meter() if enabled else None
    if meter is None:
        yield
        return
    ready = asyncio.Event()
    task = asyncio.create_task(
        observe(url, directory, ready, snapshots(ref(meter)), wait_for_poll)
    )
    try:
        await ready.wait()
        yield
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
