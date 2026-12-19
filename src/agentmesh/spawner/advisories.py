"""An optional outbound operator connection, independent of agent delivery."""

from __future__ import annotations

import asyncio
import logging
from collections import Counter
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterator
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


type Readings = dict[str, dict[str | None, int]]


class Snapshot:
    def __init__(self) -> None:
        self.values: Readings = {}

    async def refresh(self, bus: Connection, directory: Directory) -> None:
        messages, size = await advisories.stream_state(bus, POLL_SECONDS)
        values: Readings = {
            names.MESSAGES: {None: messages},
            names.BYTES: {None: size},
            names.PENDING: {},
            names.ACK_PENDING: {},
        }
        for subject, consumer in directory.consumer_pairs():
            pending, ack, _ = await advisories.consumer_state(
                bus, subject, consumer, POLL_SECONDS
            )
            values[names.PENDING][consumer] = pending
            values[names.ACK_PENDING][consumer] = ack
        self.values = values


def _totals(live: WeakSet[Snapshot], key: str) -> Iterator[metrics.Observation]:
    # Last-value gauges need one observation per label set across all meshes.
    totals: Counter[str | None] = Counter()
    for snapshot in live:
        totals.update(snapshot.values.get(key, {}))
    for consumer, value in totals.items():
        labels = {names.STREAM: MESH_STREAM}
        if consumer is not None:
            labels[names.CONSUMER] = consumer
        yield metrics.Observation(value, labels)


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
            callbacks=[lambda _, key=name: _totals(live, key)],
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
