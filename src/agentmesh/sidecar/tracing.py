"""Bind trusted publication and admission state to short messaging spans."""

from collections.abc import Mapping
from contextlib import ExitStack
from hashlib import sha256
from time import time_ns

from opentelemetry import trace

from agentmesh.bus.streams import header_size, publication_headers
from agentmesh.contract.envelope import Envelope, Message
from agentmesh.contract.protocol import Send
from agentmesh.contract.subjects import AGENT_PREFIX, SEPARATOR, covered
from agentmesh.contract.trace import TRACEPARENT, TRACESTATE
from agentmesh.logs.context import bind_trace, current_launch_id
from agentmesh.sidecar.state import (
    DeliveryParent,
    Incoming,
    Opening,
    Reserved,
    Task,
    operation_key,
)
from agentmesh.telemetry import context as ot
from agentmesh.telemetry import names


def recipient(subject: str) -> str | None:
    prefix, _, name = subject.partition(SEPARATOR)
    if prefix == AGENT_PREFIX and name and SEPARATOR not in name:
        return name
    return None


def attributes(message: Message, operation: str) -> dict[str, str | int]:
    fields: dict[str, str | int] = {
        names.SYSTEM: "nats",
        names.OPERATION: operation,
        names.DESTINATION: message.target,
        names.SENDER: message.sender,
        names.RECIPIENT: recipient(message.target) or message.target,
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


def delivery_parent(item: Incoming) -> trace.SpanContext:
    identity = item.envelope.trace_id
    if item._header_digest and fingerprint(item.headers) == item._header_digest:
        ctx = ot.extract(item.headers)
        if ctx.is_valid and ctx.trace_id == identity.int:
            return ctx
    assert item._opening is not None
    return item._opening.restore(identity)


class PublicationScope(ExitStack):
    def __init__(self, generation: object, roots: tuple[str, ...], limit: int):
        super().__init__()
        self.start = time_ns()
        self.generation = generation
        self.roots = roots
        self.limit = limit
        self.headers: dict[str, str] = {}

    def begin(self, task: Task, request: Send | Opening, result: Reserved) -> None:
        message = result.envelope
        parent = task.opening
        if isinstance(request, Send):
            admission = task.parent(request, message.sender)
            saved = admission._delivery_parent if admission else None
            if saved and saved.generation is self.generation:
                parent = saved.parent
        self.enter_context(bind_trace(task.trace_id, message_id=message.id))
        span = self.enter_context(
            ot.operation(
                f"{names.SEND} {message.target}",
                parent=parent.restore(task.trace_id),
                kind=trace.SpanKind.PRODUCER,
                start=self.start,
            )
        )
        span.set_attributes(attributes(message, names.SEND))
        headers = ot.inject()
        if headers:
            mandatory = (
                publication_headers(
                    str(message.id),
                    str(message.in_reply_to) if message.in_reply_to else None,
                )
                if covered(message.target, self.roots)
                else {}
            )
            if len(result.payload) + header_size(mandatory | headers) <= self.limit:
                self.headers = headers
                task.sends[
                    operation_key(message.sender, message.operation_id)
                ].header_digest = fingerprint(headers)


def sent(message: Envelope) -> None:
    ot.counter(names.SENT).add(
        1,
        {
            names.SENDER: message.sender,
            names.RECIPIENT: recipient(message.target) or "subject",
            names.KIND: message.kind,
        },
    )


class DeliveryScope(ExitStack):
    def __init__(self, generation: object):
        super().__init__()
        self.generation = generation
        self.start = time_ns()
        self.item: Incoming | None = None
        self.success = False
        self.value: DeliveryParent | None = None

    def begin(self, item: Incoming) -> None:
        self.item = item
        message = item.envelope
        self.enter_context(bind_trace(message.trace_id, message_id=message.id))
        self.span = self.enter_context(
            ot.operation(
                f"{names.PROCESS} {message.target}",
                parent=delivery_parent(item),
                kind=trace.SpanKind.CONSUMER,
                start=self.start,
            )
        )
        self.span.set_attributes(attributes(message, names.PROCESS))
        self.span.set_attribute(names.ATTEMPT, item.attempt)
        self.callback(self.finish)

    def attach(self) -> None:
        assert self.item and self.item._admission
        admission = self.item._admission
        self.span.set_attribute(names.CONVERSATION, str(admission.branch))
        ot.counter(names.DELIVERIES).add(1)
        if admission.attempt > 1:
            ot.counter(names.REDELIVERIES).add(1)
        if ot.inject():
            ctx = self.span.get_span_context()
            self.value = DeliveryParent(
                self.generation, ot.Parent(ctx.span_id, int(ctx.trace_flags))
            )
            admission._delivery_parent = self.value

    def finish(self) -> None:
        assert self.item
        ot.duration(names.DURATION).record((time_ns() - self.start) / 1e9)
        if not self.success:
            ot.error("handoff_failed")
            admission = self.item._admission
            if admission and admission._delivery_parent is self.value:
                admission._delivery_parent = None
