"""Bind an admitted delivery to its consumer span until handoff."""

from __future__ import annotations

from contextlib import ExitStack
from time import time_ns

from opentelemetry import trace

from agentmesh.contract.errors import ProtocolError
from agentmesh.logs.context import bind_message
from agentmesh.sidecar.state import (
    DeliveryParent,
    Incoming,
    LinkGeneration,
)
from agentmesh.sidecar.tracing import attributes, fingerprint
from agentmesh.telemetry import context as ot
from agentmesh.telemetry import instruments, names


def delivery_parent(item: Incoming) -> trace.SpanContext:
    identity = item.envelope.trace_id
    if item._header_digest and fingerprint(item.headers) == item._header_digest:
        ctx = ot.extract(item.headers)
        if ctx.is_valid and ctx.trace_id == identity.int:
            return ctx
    if item._opening is None:
        raise ProtocolError("delivery has no verified trace parent")
    return item._opening.restore(identity)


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
        self.callback(self.finish, item)

    def attach(self) -> None:
        if self.item is None or self.item._admission is None:
            raise ProtocolError("delivery has no admission")
        admission = self.item._admission
        self.span.set_attribute(names.CONVERSATION, str(admission.branch))
        instruments.counter(names.DELIVERIES).add(1)
        if admission.attempt > 1:
            instruments.counter(names.REDELIVERIES).add(1)
        if ot.has_sdk_span():
            self.value = DeliveryParent(self.generation, ot.saved())
            admission._delivery_parent = self.value

    def finish(self, item: Incoming) -> None:
        instruments.duration(names.DURATION).record((time_ns() - self.start) / 1e9)
        if not self.success:
            ot.error("handoff_failed")
            admission = item._admission
            if admission and admission._delivery_parent is self.value:
                admission._delivery_parent = None
