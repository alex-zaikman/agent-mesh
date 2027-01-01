"""Correlated JetStream publish, pull and acknowledged delivery samples."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from math import ceil
from statistics import median
from time import monotonic_ns
from uuid import uuid4

from nats.js.api import AckPolicy, StorageType

from tachles.bus.client import Connection, _jetstream, connect
from tachles.bus.consumers import Consumer
from tachles.bus.streams import publish
from tests.toolkit.cluster import (
    LOAD,
    POLL,
    REQUEST,
    UNAVAILABLE,
    Cluster,
    Node,
    current,
    replicated,
)
from tests.toolkit.processes import HUNG_TEST_GUARD

STREAM = "messages"
DURABLE = "reader"
SUBJECT = "measure"
STANDALONE = "restart"
ELECTION = "election"
MINORITY = "minority"


def distribution(values: list[float], *, steady: bool = False) -> dict:
    if not values:
        return {"count": 0}
    ordered = sorted(values)
    result = {"count": len(values), "median": median(values)}
    for p in (95, 99) if steady else (95,):
        result[f"p{p}"] = ordered[ceil(len(values) * p / 100) - 1]
    return result


def ms(start: int, end: int) -> float:
    return (end - start) / 1_000_000


async def provision(group: Cluster) -> None:
    count = len(group.nodes)
    async with connect(group.nodes[0].url, reconnect=False) as connection:
        js = _jetstream(connection, HUNG_TEST_GUARD)
        await js.add_stream(
            name=STREAM,
            subjects=[SUBJECT],
            storage=StorageType.FILE,
            num_replicas=count,
        )
        await replicated(js, STREAM, group)
        await js.add_consumer(
            STREAM,
            durable_name=DURABLE,
            ack_policy=AckPolicy.EXPLICIT,
            num_replicas=count,
            filter_subject=SUBJECT,
        )


async def placement(group: Cluster) -> dict:
    expected = {n.name for n in group.nodes}
    assert group.live == expected
    node = group.nodes[0]
    count = len(group.nodes)
    async with connect(node.url, reconnect=False) as connection:
        js = _jetstream(connection, REQUEST)
        stream = await replicated(js, STREAM, group)
        assert (
            stream.config.num_replicas == count
            and stream.config.storage == StorageType.FILE
        )
        async with asyncio.timeout(HUNG_TEST_GUARD):
            while True:
                try:
                    consumer = await js.consumer_info(STREAM, DURABLE)
                    if count == 1 or current(consumer.cluster, expected):
                        break
                except UNAVAILABLE:
                    pass
                await asyncio.sleep(POLL)
        assert (
            consumer.config.num_replicas == count
            and consumer.config.ack_policy == AckPolicy.EXPLICIT
        )
        assert group.live == expected
        return {
            "stream": stream.cluster.leader if count > 1 else node.name,
            "consumer": consumer.cluster.leader if count > 1 else node.name,
            "replicas": count,
        }


@dataclass
class Pair:
    writer: Connection
    reader: Consumer

    async def exchange(self, row: dict) -> None:
        token = uuid4().hex
        payload = token.encode().ljust(LOAD.size)
        row.update(id=token, late=[], start_ns=monotonic_ns())
        stored = await publish(self.writer, SUBJECT, payload, timeout=REQUEST)
        row.update(sequence=stored.sequence, published_ns=monotonic_ns())
        while True:
            delivery = await self.reader.next(REQUEST)
            received = monotonic_ns()
            if delivery.sequence == stored.sequence:
                assert delivery.payload == payload
                row.update(
                    receipt_ns=received,
                    receipt_ms=ms(row["start_ns"], received),
                    attempt=delivery.attempt,
                )
                await delivery.ack(timeout=REQUEST)
                row.update(ack_ns=monotonic_ns())
                row["ack_ms"] = ms(row["start_ns"], row["ack_ns"])
                return
            assert delivery.sequence < stored.sequence
            row["late"].append(
                {
                    "id": delivery.payload.rstrip().decode(),
                    "sequence": delivery.sequence,
                    "attempt": delivery.attempt,
                    "receipt_ns": received,
                }
            )
            await delivery.ack(timeout=REQUEST)


@asynccontextmanager
async def pair(writer: Node, reader: Node, row: dict) -> AsyncIterator[Pair]:
    row.update(publisher=writer.name, reader=reader.name)
    start = monotonic_ns()
    async with (
        connect(writer.url, reconnect=False) as pub,
        connect(reader.url, reconnect=False) as sub,
    ):
        row["setup_ms"] = ms(start, monotonic_ns())
        yield Pair(pub, Consumer(sub, STREAM, DURABLE))


async def probe(clients: Pair, rows: list[dict]) -> bool:
    row: dict = {}
    rows.append(row)
    try:
        await clients.exchange(row)
    except UNAVAILABLE as error:
        row.update(error=type(error).__name__, failed_ns=monotonic_ns())
        return False
    return True


def record_receipts(rows: list[dict], seen: set[str]) -> None:
    # A restarted durable can replay an acknowledged ID as attempt one.
    for row in rows:
        for delivery in row["late"] + ([row] if "receipt_ns" in row else []):
            delivery["duplicate"] = delivery["id"] in seen
            seen.add(delivery["id"])


def counts(rows: list[dict]) -> dict:
    late = [item for row in rows for item in row["late"]]
    return {
        "attempts": len(rows),
        "errors": sum("error" in r for r in rows),
        "misses": sum("receipt_ns" not in r for r in rows),
        "late": len(late),
        "duplicates": sum(r.get("duplicate", False) for r in rows + late),
        "redeliveries": sum(r.get("attempt", 1) > 1 for r in rows + late),
    }


async def steady(group: Cluster, result: dict, seen: set[str]) -> None:
    result["before"] = before = await placement(group)
    leader = group.node(before["stream"])
    reader = next(iter(group.others(leader.name)), leader)
    async with pair(leader, reader, result) as clients:
        result["warmup"] = []
        result["samples"] = []
        async with asyncio.timeout(HUNG_TEST_GUARD):
            for phase, count in (("warmup", LOAD.warmup), ("samples", LOAD.samples)):
                for _ in range(count):
                    await probe(clients, result[phase])
    result["after"] = await placement(group)
    result["changed"] = before != result["after"]
    rows = result["samples"]
    record_receipts(result["warmup"] + rows, seen)
    result["counts"] = counts(rows)
    result["summary"] = {}
    if result["changed"]:
        return
    result["summary"] = {
        key: distribution([r[key] for r in rows if "error" not in r], steady=True)
        for key in ("receipt_ms", "ack_ms")
    }


async def restored(clients: Pair, trial: dict) -> None:
    async with asyncio.timeout(HUNG_TEST_GUARD):
        while not await probe(clients, trial["probes"]):
            await asyncio.sleep(POLL)
        await followup(clients, trial)


async def followup(clients: Pair, trial: dict) -> None:
    rows = trial["probes"]
    available = rows[-1]
    trial["fault_to_receipt_ms"] = ms(
        trial["crashes"][0]["fault_ns"], available["receipt_ns"]
    )
    if await probe(clients, rows):
        trial["next_ms"] = ms(available["ack_ns"], rows[-1]["receipt_ns"])
        trial["recovered_ms"] = rows[-1]["receipt_ms"]
    else:
        trial["incomplete"] = "follow-up failed"


async def restart_probes(leader: Node, trial: dict) -> None:
    trial["connections"] = []
    async with asyncio.timeout(HUNG_TEST_GUARD):
        while True:
            setup = {}
            trial["connections"].append(setup)
            start = monotonic_ns()
            try:
                async with pair(leader, leader, setup) as clients:
                    if await probe(clients, trial["probes"]):
                        trial.update(setup)
                        await followup(clients, trial)
                        return
            except UNAVAILABLE as exc:
                if "setup_ms" in setup:
                    raise
                setup.update(
                    error=type(exc).__name__, setup_ms=ms(start, monotonic_ns())
                )
            await asyncio.sleep(POLL)


async def recover(group: Cluster, fault: str, trial: dict, seen: set[str]) -> None:
    trial.update(fault=fault, probes=[], crashes=[])
    trial["before"] = before = await placement(group)
    leader = group.node(before["stream"])
    if fault == STANDALONE:
        trial["crashes"].append(await leader.crash())
        trial["restore_ns"] = monotonic_ns()
        await leader.start()
        await restart_probes(leader, trial)
    else:
        followers = group.others(leader.name)
        target = followers[0] if fault == ELECTION else leader
        async with pair(target, target, trial) as clients:
            for node in [leader] if fault == ELECTION else followers:
                trial["crashes"].append(await node.crash())
            if fault == MINORITY:
                success = await probe(clients, trial["probes"])
                assert not success and "published_ns" not in trial["probes"][0], trial
                trial["restore_ns"] = monotonic_ns()
                await followers[0].start()
            await restored(clients, trial)
            trial["rejoin_ns"] = monotonic_ns()
            if fault == ELECTION:
                await leader.start()
            else:
                await followers[1].start()
    trial["after"] = await placement(group)
    record_receipts(trial["probes"], seen)
    trial["counts"] = counts(trial["probes"])
