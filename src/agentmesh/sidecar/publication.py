"""Trace outgoing publications and send refusals."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import AbstractContextManager, ExitStack, contextmanager
from time import time_ns

from opentelemetry import trace

from agentmesh.bus.streams import header_size, publication_headers
from agentmesh.contract.envelope import Envelope
from agentmesh.contract.protocol import Reason, Send
from agentmesh.contract.subjects import agent_recipient, covered
from agentmesh.logs.context import bind_message
from agentmesh.sidecar.state import (
    LinkGeneration,
    Opening,
    Reserved,
    Task,
    operation_key,
)
from agentmesh.sidecar.tracing import attributes, fingerprint, route_attributes
from agentmesh.telemetry import context as ot
from agentmesh.telemetry import instruments, names


def _route_labels(sender: str, target: str) -> dict[str, str]:
    # Arbitrary subjects must not become metric dimensions.
    return {
        names.SENDER: sender,
        names.RECIPIENT: agent_recipient(target) or names.SUBJECT,
    }


def _producer(
    target: str, parent: trace.SpanContext, *, start: int | None = None
) -> AbstractContextManager[trace.Span]:
    return ot.operation(
        names.messaging_span(names.SEND, target),
        parent=parent,
        kind=trace.SpanKind.PRODUCER,
        start=start,
    )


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
    instruments.counter(names.SENT).add(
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
            span.set_attributes(route_attributes(sender, target, names.SEND))
        ot.error(code)
        instruments.counter(names.REFUSALS).add(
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
