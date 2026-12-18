"""Bind trusted publication and admission state to short messaging spans."""

from __future__ import annotations

from collections.abc import Generator, Mapping
from contextlib import AbstractContextManager, ExitStack, contextmanager
from hashlib import sha256
from time import time_ns

from opentelemetry import trace

from agentmesh.bus.streams import header_size, publication_headers
from agentmesh.contract.envelope import Envelope, Message
from agentmesh.contract.protocol import Reason, Send
from agentmesh.contract.subjects import agent_recipient, covered
from agentmesh.contract.trace import TRACEPARENT, TRACESTATE
from agentmesh.logs.context import bind_message, current_launch_id
from agentmesh.sidecar.state import (
    DeliveryParent,
    Incoming,
    LinkGeneration,
    Opening,
    Reserved,
    Task,
    operation_key,
)
from agentmesh.telemetry import context as ot
from agentmesh.telemetry import names


def _route_attributes(sender: str, target: str, operation: str) -> dict[str, str]:
    return {
        names.SYSTEM: names.NATS,
        names.OPERATION: operation,
        names.DESTINATION: target,
        names.SENDER: sender,
        names.RECIPIENT: agent_recipient(target) or target,
    }


def _route_labels(sender: str, target: str) -> dict[str, str]:
    # Arbitrary subjects must not become metric dimensions.
    return {
        names.SENDER: sender,
        names.RECIPIENT: agent_recipient(target) or names.SUBJECT,
    }


def attributes(message: Message, operation: str) -> dict[str, str | int]:
    fields: dict[str, str | int] = {
        **_route_attributes(message.sender, message.target, operation),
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


def _producer(
    target: str, parent: trace.SpanContext, *, start: int | None = None
) -> AbstractContextManager[trace.Span]:
    return ot.operation(
        names.messaging_span(names.SEND, target),
        parent=parent,
        kind=trace.SpanKind.PRODUCER,
        start=start,
    )


@contextmanager
def task_scope(task: Task) -> Generator[None]:
    """Resume a saved task without inheriting a caller's message ID."""
    with bind_message(None), ot.resume(task.opening.restore(task.trace_id)):
        yield


class PublicationScope(ExitStack):
    def __init__(
        self, generation: LinkGeneration, roots: tuple[str, ...], limit: int
    ) -> None:
        super().__init__()
        self.start = time_ns()
        self.generation = generation
        self.roots = roots
        self.limit = limit
        self.headers: dict[str, str] = {}

    def _parent(self, task: Task, request: Send | Opening, sender: str) -> ot.Parent:
        if isinstance(request, Send):
            admission = task.parent(request, sender)
            saved = admission._delivery_parent if admission else None
            if saved and saved.generation is self.generation:
                return saved.parent
        return task.opening

    def begin(self, task: Task, request: Send | Opening, result: Reserved) -> None:
        message = result.envelope
        parent = self._parent(task, request, message.sender)
        self.enter_context(bind_message(message.id))
        span = self.enter_context(
            _producer(message.target, parent.restore(task.trace_id), start=self.start)
        )
        span.set_attributes(attributes(message, names.SEND))
        self.headers = self._headers(result)
        if self.headers:
            step = task.sends[operation_key(message.sender, message.operation_id)]
            step.header_digest = fingerprint(self.headers)

    def _headers(self, result: Reserved) -> dict[str, str]:
        headers = ot.inject()
        if not headers:
            return {}
        message = result.envelope
        if covered(message.target, self.roots):
            mandatory = publication_headers(
                str(message.id),
                str(message.in_reply_to) if message.in_reply_to else None,
            )
        else:
            mandatory = {}
        if len(result.payload) + header_size(mandatory | headers) > self.limit:
            return {}
        return headers


def sent(message: Envelope) -> None:
    ot.counter(names.SENT).add(
        1, {**_route_labels(message.sender, message.target), names.KIND: message.kind}
    )


@contextmanager
def refusal(
    sender: str,
    target: str,
    code: Reason,
    *,
    parent: trace.SpanContext | None,
    publication: PublicationScope | None,
) -> Generator[None]:
    """Reuse an active producer. Only authorized callers may see its trace."""
    with ExitStack() as scope:
        if publication is None:
            span = scope.enter_context(
                _producer(target, parent or trace.INVALID_SPAN_CONTEXT)
            )
            span.set_attributes(_route_attributes(sender, target, names.SEND))
        ot.error(code)
        ot.counter(names.REFUSALS).add(
            1, {**_route_labels(sender, target), names.ERROR: code}
        )
        # Authority can lapse while the reservation is being saved.
        if publication is not None and parent is None:
            scope.enter_context(
                ot.operation(names.REFUSAL, parent=trace.INVALID_SPAN_CONTEXT)
            )
            ot.error(code)
        with bind_message(None):
            yield


class DeliveryScope(ExitStack):
    def __init__(self, generation: LinkGeneration) -> None:
        super().__init__()
        self.generation = generation
        self.start = time_ns()
        self.item: Incoming | None = None
        self.success = False
        self.value: DeliveryParent | None = None

    def begin(self, item: Incoming) -> None:
        self.item = item
        message = item.envelope
        self.enter_context(bind_message(message.id))
        self.span = self.enter_context(
            ot.operation(
                names.messaging_span(names.PROCESS, message.target),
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
        if ot.has_sdk_span():
            self.value = DeliveryParent(self.generation, ot.saved())
            admission._delivery_parent = self.value

    def finish(self) -> None:
        assert self.item
        ot.duration(names.DURATION).record((time_ns() - self.start) / 1e9)
        if not self.success:
            ot.error("handoff_failed")
            admission = self.item._admission
            if admission and admission._delivery_parent is self.value:
                admission._delivery_parent = None
