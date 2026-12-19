"""Shared messaging attributes, header binding and task context."""

from __future__ import annotations

from collections.abc import Generator, Mapping
from contextlib import contextmanager
from hashlib import sha256

from agentmesh.contract.envelope import Message
from agentmesh.contract.subjects import agent_recipient
from agentmesh.contract.trace import TRACEPARENT, TRACESTATE
from agentmesh.logs.context import bind_message, current_launch_id
from agentmesh.sidecar.state import Task
from agentmesh.telemetry import context as ot
from agentmesh.telemetry import names


def route_attributes(sender: str, target: str, operation: str) -> dict[str, str]:
    return {
        names.SYSTEM: names.NATS,
        names.OPERATION: operation,
        names.DESTINATION: target,
        names.SENDER: sender,
        names.RECIPIENT: agent_recipient(target) or target,
    }


def attributes(message: Message, operation: str) -> dict[str, str | int]:
    fields: dict[str, str | int] = {
        **route_attributes(message.sender, message.target, operation),
        names.KIND: message.kind,
        names.MESSAGE: str(message.id),
        names.TASK: str(message.task_id),
        names.HOPS: message.hops,
    }
    if launch := current_launch_id():
        fields[names.LAUNCH_ID] = launch
    if message.conversation_id:
        fields[names.CONVERSATION] = str(message.conversation_id)
    return fields


def fingerprint(headers: Mapping[str, str]) -> str | None:
    pair = {k: v for k, v in headers.items() if k.lower() in (TRACEPARENT, TRACESTATE)}
    if TRACEPARENT not in pair or any(k != k.lower() for k in pair):
        return None
    return sha256(repr(sorted(pair.items())).encode()).hexdigest()


@contextmanager
def task_scope(task: Task) -> Generator[None]:
    """Resume a saved task without inheriting a caller's message ID."""
    with bind_message(None), ot.resume(task.opening.restore(task.trace_id)):
        yield
