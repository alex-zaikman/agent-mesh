"""Scoped work inherits the delivery and restores the caller on exit."""

from __future__ import annotations

import pytest
from opentelemetry.trace import INVALID_SPAN_CONTEXT

from agentmesh.logs.context import current_trace_id, message_context
from agentmesh.telemetry import context as ot
from agentmesh.telemetry import names
from tests.toolkit.messages import received

pytest_plugins = ["tests.toolkit.telemetry"]


@pytest.mark.parametrize("sdk", [False, True])
def test_delivery_scope_and_isolated_refusal(
    request: pytest.FixtureRequest, sdk: bool
) -> None:
    if sdk:
        request.getfixturevalue("recording")
    message = received()
    with ot.trace_scope() as caller:
        with message_context(message):
            with ot.trace_scope() as nested:
                assert nested == current_trace_id() == message.trace_id
            with ot.operation(names.REFUSAL, parent=INVALID_SPAN_CONTEXT):
                assert ot.current().trace_id != message.trace_id.int
                assert current_trace_id().int == ot.current().trace_id
            assert current_trace_id() == message.trace_id
        assert current_trace_id() == caller
    assert current_trace_id() is None
