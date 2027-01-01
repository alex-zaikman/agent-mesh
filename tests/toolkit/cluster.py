"""Owned loopback JetStream nodes, crash/restart and replication witnesses."""

from __future__ import annotations

import asyncio
import signal
import socket
import tempfile
from collections.abc import AsyncIterator, Iterator
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from time import monotonic_ns

from nats.errors import Error
from nats.js import JetStreamContext
from nats.js.api import ClusterInfo, StreamInfo

from tachles.broker.installer import VERSION
from tachles.broker.server import HOST, RunningServer, configured_server, server_info
from tachles.bus.client import _jetstream, connect
from tachles.bus.errors import BusError
from tests.toolkit.ports import available_port
from tests.toolkit.processes import HUNG_TEST_GUARD, is_running, kill
from tests.toolkit.servers import pinned

REPLICAS = 3
REQUEST = 1.0
POLL = 0.05
UNAVAILABLE = (Error, BusError, TimeoutError, OSError)


@dataclass(frozen=True)
class Workload:
    warmup: int = 100
    samples: int = 1000
    size: int = 1024
    trials: int = 20
    races: int = 100
    history: int = 8


LOAD = Workload()


@dataclass
class Node:
    name: str
    port: int
    route: int
    store: Path
    settings: tuple[str, ...] = ()
    server: RunningServer = field(init=False)
    lifetime: AsyncExitStack = field(default_factory=AsyncExitStack)

    @property
    def url(self) -> str:
        return f"nats://{HOST}:{self.port}"

    async def start(self) -> None:
        config = pinned(port=self.port, jetstream=True, store_dir=self.store)
        self.server = await self.lifetime.enter_async_context(
            configured_server(config, self.settings)
        )
        assert (await server_info(self.port)).version == VERSION

    async def crash(self) -> dict:
        assert self.server.returncode is None
        start = monotonic_ns()
        kill(self.server.pid)
        async with asyncio.timeout(HUNG_TEST_GUARD):
            code = await self.server.wait_exited()
        end = monotonic_ns()
        assert code == -signal.SIGKILL
        await self.lifetime.aclose()
        return {
            "node": self.name,
            "pid": self.server.pid,
            "signal": "SIGKILL",
            "code": code,
            "fault_ns": start,
            "exit_ns": end,
        }


@dataclass
class Cluster:
    nodes: list[Node]

    def node(self, name: str) -> Node:
        return next(node for node in self.nodes if node.name == name)

    def others(self, name: str) -> list[Node]:
        return [node for node in self.nodes if node.name != name]

    @property
    def live(self) -> set[str]:
        return {n.name for n in self.nodes if n.server.returncode is None}

    def cleaned(self) -> bool:
        for node in self.nodes:
            assert_released(node)
        return not self.live and all(not n.store.exists() for n in self.nodes)

    def topology(self) -> list[dict]:
        return [
            {
                "name": n.name,
                "client": n.port,
                "route": n.route,
                "settings": n.settings,
                "store": str(n.store),
            }
            for n in self.nodes
        ]


@contextmanager
def layout(replicas: int = REPLICAS) -> Iterator[Cluster]:
    with tempfile.TemporaryDirectory(prefix="tachles-js-") as folder:
        yield _layout(Path(folder), replicas)


def _layout(root: Path, replicas: int) -> Cluster:
    ports: set[int] = set()
    while len(ports) < 2 * replicas:
        ports.add(available_port())
    nodes = [
        Node(f"n{i}", ports.pop(), ports.pop(), root / str(i)) for i in range(replicas)
    ]
    for node in nodes:
        node.settings = (f"server_name: {node.name}",)
        if replicas > 1:
            routes = ", ".join(
                f'"nats-route://{HOST}:{n.route}"' for n in nodes if n is not node
            )
            node.settings += (
                "cluster {",
                "name: local",
                f'listen: "{HOST}:{node.route}"',
                "no_advertise: true",
                f"routes: [{routes}]",
                "}",
            )
    return Cluster(nodes)


@asynccontextmanager
async def running(group: Cluster) -> AsyncIterator[Cluster]:
    async with AsyncExitStack() as stack:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            for node in group.nodes:
                stack.push_async_callback(node.lifetime.aclose)
                await node.start()
            async with connect(group.nodes[0].url, reconnect=False) as conn:
                await metadata_ready(_jetstream(conn, REQUEST))
        yield group


@asynccontextmanager
async def cluster(replicas: int = REPLICAS) -> AsyncIterator[Cluster]:
    with layout(replicas) as group:
        async with running(group):
            yield group


async def metadata_ready(js: JetStreamContext) -> None:
    # Stream and metadata leadership recover independently. INFO needs the latter.
    async with asyncio.timeout(HUNG_TEST_GUARD):
        while True:
            try:
                await js.account_info()
                return
            except UNAVAILABLE:
                await asyncio.sleep(POLL)


def current(info: ClusterInfo | None, live: set[str]) -> bool:
    if not info or info.leader not in live:
        return False
    ready = {
        peer.name
        for peer in info.replicas or []
        if peer.current and not peer.offline and not peer.lag
    }
    return ready | {info.leader} == live


async def replicated(js: JetStreamContext, stream: str, group: Cluster) -> StreamInfo:
    async with asyncio.timeout(HUNG_TEST_GUARD):
        while True:
            try:
                info = await js.stream_info(stream)
                if len(group.nodes) == 1 or current(info.cluster, group.live):
                    return info
            except UNAVAILABLE:
                pass
            await asyncio.sleep(POLL)


async def hold_cluster(ready: asyncio.Future[Cluster]) -> None:
    async with cluster() as group:
        ready.set_result(group)
        await asyncio.Event().wait()


def assert_released(node: Node) -> None:
    assert not is_running(node.server.pid)
    for port in (node.port, node.route):
        with socket.socket() as listener:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind((HOST, port))
