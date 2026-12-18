"""Read payload-free consumer events and operator INFO snapshots."""

from __future__ import annotations

import json
from dataclasses import dataclass

from agentmesh.bus.client import Connection, Message, _call, _jetstream
from agentmesh.contract.subjects import MESH_STREAM, SEPARATOR, ConsumerEvent


@dataclass(frozen=True)
class Advisory:
    event: ConsumerEvent
    stream: str
    consumer: str
    sequence: int
    deliveries: int


def decode(message: Message) -> Advisory | None:
    try:
        event, stream, consumer = message.subject.rsplit(SEPARATOR, 3)[1:]
        body = json.loads(message.payload)
        if (
            stream != MESH_STREAM
            or stream != body["stream"]
            or consumer != body["consumer"]
        ):
            return None
        return Advisory(
            ConsumerEvent(event),
            stream,
            consumer,
            int(body["stream_seq"]),
            int(body["deliveries"]),
        )
    except ValueError, TypeError, KeyError, OverflowError:
        return None


async def stream_state(bus: Connection, timeout: float) -> tuple[int, int]:
    info = await _call(_jetstream(bus, timeout).stream_info(MESH_STREAM))
    return info.state.messages, info.state.bytes


async def consumer_state(
    bus: Connection, stream: str, consumer: str, timeout: float
) -> tuple[int, int, int]:
    info = await _call(
        _jetstream(bus, timeout).consumer_info(stream, consumer, timeout=timeout)
    )
    return info.num_pending or 0, info.num_ack_pending or 0, info.num_redelivered or 0
