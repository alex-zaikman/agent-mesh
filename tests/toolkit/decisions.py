"""Observe per-key decisions and retain evidence independently of the writer."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from time import monotonic_ns
from uuid import uuid4

from nats.js import JetStreamContext
from nats.js.api import KeyValueConfig, StorageType
from nats.js.client import KV_PRE_TEMPLATE, KV_STREAM_TEMPLATE
from nats.js.errors import KeyWrongLastSequenceError
from nats.js.kv import KeyValue

from tachles.broker.server import HOST
from tachles.bus.client import Connection, ConnectionState, _jetstream, connect
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.cluster import (
    LOAD,
    POLL,
    REPLICAS,
    REQUEST,
    UNAVAILABLE,
    Cluster,
    Node,
    metadata_ready,
    replicated,
)
from tests.toolkit.processes import HUNG_TEST_GUARD

BUCKET = "qualification"
STREAM = KV_STREAM_TEMPLATE.format(bucket=BUCKET)
PREFIX = KV_PRE_TEMPLATE.format(bucket=BUCKET)
Entry = tuple[int, str]


async def bucket(group: Cluster) -> None:
    async with connect(group.nodes[0].url, reconnect=False) as conn:
        js = _jetstream(conn, HUNG_TEST_GUARD)
        await js.create_key_value(
            KeyValueConfig(
                bucket=BUCKET,
                storage=StorageType.FILE,
                replicas=REPLICAS,
                direct=True,
                history=LOAD.history,
            )
        )
        cfg = (await replicated(js, STREAM, group)).config
        assert cfg.storage == StorageType.FILE and cfg.num_replicas == REPLICAS
        assert (
            cfg.allow_direct
            and cfg.max_msgs_per_subject == LOAD.history
            and not cfg.max_age
        )


@dataclass
class Client:
    node: Node
    js: JetStreamContext
    kv: KeyValue

    async def latest(self, key: str) -> Entry:
        msg = await self.js.get_msg(STREAM, subject=PREFIX + key, direct=False)
        return msg.seq, msg.data.decode()

    async def history(self, key: str) -> list[Entry]:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            return [(e.revision, e.value.decode()) for e in await self.kv.history(key)]

    async def observe(self, key: str, direct: bool) -> dict:
        sample = {
            "node": self.node.name,
            "route": "direct" if direct else "leader",
            "start_ns": monotonic_ns(),
        }
        try:
            if direct:
                e = await self.kv.get(key)
                sample["entry"] = (e.revision, e.value.decode())
            else:
                sample["entry"] = await self.latest(key)
        except UNAVAILABLE as exc:
            sample["error"] = type(exc).__name__
        return sample


async def bind(node: Node, conn: Connection) -> Client:
    js = _jetstream(conn, REQUEST)
    return Client(node, js, await js.key_value(BUCKET))


@asynccontextmanager
async def client(node: Node) -> AsyncIterator[Client]:
    async with connect(node.url, reconnect=False) as conn:
        yield await bind(node, conn)


async def leader(group: Cluster, witness: Client) -> str:
    info = await replicated(witness.js, STREAM, group)
    return info.cluster.leader


async def verify_chain(
    group: Cluster, witness: Client, key: str, expected: list[Entry]
) -> list[Entry]:
    """Only compare quiescent, fully replicated data. Never retry a write."""
    assert group.live == {n.name for n in group.nodes}
    async with asyncio.timeout(HUNG_TEST_GUARD):
        while True:
            first = await leader(group, witness)
            await metadata_ready(witness.js)  # history creates an ordered consumer
            before = await witness.latest(key)
            entries = await witness.history(key)
            after = await witness.latest(key)
            if (
                first == await leader(group, witness)
                and before == after == expected[-1]
                and entries == expected[-LOAD.history :]
            ):
                return entries
            await asyncio.sleep(POLL)


def operation(base: int) -> str:
    return f"{uuid4().hex}@{base}"


async def append(writer: Client, key: str, base: int = 0) -> Entry:
    value = operation(base)
    return await writer.kv.update(key, value.encode(), last=base), value


async def attempt(writer: Client, key: str, base: int, value: str) -> dict:
    result = {
        "node": writer.node.name,
        "base": base,
        "value": value,
        "start_ns": monotonic_ns(),
    }
    try:
        revision = await writer.kv.update(key, value.encode(), last=base)
        result.update(outcome="confirmed", revision=revision)
    except KeyWrongLastSequenceError:
        result.update(outcome="rejected")
    except UNAVAILABLE as exc:
        result.update(outcome="unknown", error=type(exc).__name__)
    result["end_ns"] = monotonic_ns()
    return result


@dataclass
class Reader:
    client: Client
    relay: BrokerRelay
    port: int
    conn: Connection
    notices: asyncio.Queue[ConnectionState]

    async def reconnect(self) -> None:
        await self.relay.drop_next()
        assert await self.notices.get() == ConnectionState.RECONNECTING
        await self.relay.accepted.get()
        while not self.conn._client.is_connected:
            await asyncio.sleep(POLL)
        await self.conn.flush()
        assert self.conn._client.connected_url.port == self.port


@asynccontextmanager
async def reader(node: Node) -> AsyncIterator[Reader]:
    relay = BrokerRelay()
    notices = asyncio.Queue()
    async with (
        relay.forward(node.port) as port,
        connect(f"nats://{HOST}:{port}", on_disconnect=notices.put) as conn,
    ):
        await relay.accepted.get()
        yield Reader(await bind(node, conn), relay, port, conn, notices)


async def observe(clients: list[Client], key: str) -> list[dict]:
    return await asyncio.gather(
        *(c.observe(key, d) for c in clients for d in (True, False))
    )


async def race(
    group: Cluster,
    writers: list[Client],
    readers: list[Reader],
    row: dict,
    reconnect: bool,
) -> None:
    witness = writers[0]
    key = uuid4().hex
    seed = await append(witness, key)
    base = seed[0]
    for writer in writers:
        assert await writer.latest(key) == seed
    await append(witness, uuid4().hex)
    row.update(key=key, seed=seed, leader=await leader(group, witness), writes=[])
    clients = [r.client for r in readers]
    barrier = asyncio.Barrier(len(writers))

    async def compete(writer: Client) -> None:
        value = operation(base)
        await barrier.wait()
        result = await attempt(writer, key, base, value)
        row["writes"].append(result)
        if result["outcome"] == "confirmed":
            row["immediate"] = await observe(clients, key)

    async with asyncio.TaskGroup() as tasks:
        for writer in writers:
            tasks.create_task(compete(writer))
    assert sorted(w["outcome"] for w in row["writes"]) == ["confirmed", "rejected"], row
    winner = next(w for w in row["writes"] if w["outcome"] == "confirmed")
    head = (winner["revision"], winner["value"])
    row["winner"] = winner["node"]
    if reconnect:
        async with asyncio.TaskGroup() as tasks:
            for r in readers:
                tasks.create_task(r.reconnect())
        assert {c.node.name for c in clients} == group.live
        row["reconnected"] = await observe(clients, key)
    row["delayed"] = await attempt(witness, key, base, operation(base))
    assert row["delayed"]["outcome"] == "rejected"
    row["history"] = await verify_chain(group, witness, key, [seed, head])
    assert row["leader"] == await leader(group, witness)
    for sample in row["immediate"] + row.get("reconnected", []):
        assert sample.get("entry") in (
            [head] if sample["route"] == "leader" else [seed, head]
        ), sample
    async with asyncio.timeout(HUNG_TEST_GUARD):
        while any(r.get("entry") != head for r in await observe(clients, key)):
            await asyncio.sleep(POLL)


async def races(group: Cluster, rows: list[dict], count: int) -> None:
    async with AsyncExitStack() as stack:
        readers = [await stack.enter_async_context(reader(n)) for n in group.nodes]
        writers = [await stack.enter_async_context(client(n)) for n in group.nodes[:2]]
        for i in range(count):
            rows.append({})
            async with asyncio.timeout(HUNG_TEST_GUARD):
                await race(group, writers, readers, rows[-1], i == 0)


async def hidden(group: Cluster, later: int, row: dict) -> None:
    key = uuid4().hex
    relay = BrokerRelay()
    node, observer, recovering = group.nodes
    async with client(observer) as witness:
        seed = await append(witness, key)
        value = operation(seed[0])
        async with (
            relay.forward(node.port) as port,
            connect(f"nats://{HOST}:{port}", reconnect=False) as conn,
        ):
            writer = await bind(node, conn)
            await conn.flush()
            dropped = relay.lose_next_response()
            result = await attempt(writer, key, seed[0], value)
            row.update(writer=result, dropped=dropped.is_set(), later=later)
            assert row["dropped"] and result["outcome"] == "unknown", row
        committed = await witness.latest(key)
        assert committed[1] == value
        chain = [seed, committed]
        for _ in range(later):
            chain.append(await append(witness, key, chain[-1][0]))
        row["witness"] = chain
        row["retained"] = await verify_chain(group, witness, key, chain)
        async with client(recovering) as fresh:
            matches = [rev for rev, data in await fresh.history(key) if data == value]
            row["recovered"] = matches
            row["outcome"] = "confirmed" if matches else "unknown"
            assert matches == ([committed[0]] if later < LOAD.history else [])


async def election(group: Cluster, row: dict) -> None:
    key = uuid4().hex
    async with client(group.nodes[0]) as admin:
        old = await leader(group, admin)
    async with client(group.others(old)[0]) as witness:
        seed = await append(witness, key)
        committed = await append(witness, key, seed[0])
        node = group.node(old)
        row.update(leader=old, crash=await node.crash(), committed=committed)
        row["new_leader"] = await leader(group, witness)
        assert row["new_leader"] != old and await witness.latest(key) == committed
        row["stale"] = await attempt(witness, key, seed[0], operation(seed[0]))
        assert row["stale"]["outcome"] == "rejected"
        fresh = await append(witness, key, committed[0])
        await node.start()
        row["history"] = await verify_chain(
            group, witness, key, [seed, committed, fresh]
        )


async def minority(group: Cluster, row: dict) -> None:
    key = uuid4().hex
    async with client(group.nodes[0]) as admin:
        old = await leader(group, admin)
    async with client(group.node(old)) as witness:
        seed = await append(witness, key)
        base = seed[0]
        first, last = group.others(old)
        row.update(leader=old, crashes=[await first.crash(), await last.crash()])
        row["reads"] = await observe([witness], key)
        original = await attempt(witness, key, base, operation(base))
        row["isolated"] = original
        assert original["outcome"] == "unknown", row
        await first.start()
        row["restored"] = await leader(group, witness)
        contender = await attempt(witness, key, base, operation(base))
        row["contender"] = contender
        row["head"] = await witness.latest(key)
        await last.start()
        await leader(group, witness)
        assert contender["outcome"] != "unknown", row
        head = await witness.latest(key)
        if contender["outcome"] == "confirmed":
            assert head == (contender["revision"], contender["value"])
            row["resolved"] = "contender"
        else:
            assert head[1] == original["value"]
            row["resolved"] = "original"
        row["history"] = await verify_chain(group, witness, key, [seed, head])
        row["progress"] = await append(witness, key, head[0])
