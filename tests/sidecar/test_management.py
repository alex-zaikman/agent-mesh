"""Wire requests must be checked independently of the advertised catalog."""

from __future__ import annotations

from collections.abc import Callable
from itertools import combinations
from uuid import uuid4

import pytest

from agentmesh.contract.protocol import Manage, Received, decode_request, encode_frame
from agentmesh.contract.team import (
    Action,
    ListAgents,
    ManagementResult,
    ManagementStatus,
    ReplaceAgent,
    SpawnAgent,
    StopAgent,
)
from agentmesh.sidecar.management import Authority, manage
from tests.toolkit.messages import received


@pytest.mark.parametrize(
    "actions",
    [
        frozenset(group)
        for n in range(len(Action) + 1)
        for group in combinations(Action, n)
    ],
)
async def test_raw_action_policy(actions: frozenset[Action]) -> None:
    wake = received()
    ref = ListAgents(
        in_reply_to=wake.id,
        conversation_id=wake.conversation_id,
        delivery_attempt=wake.delivery_attempt,
    )
    target = StopAgent(**ref.model_dump(), launch_id=uuid4(), operation_id=uuid4())
    requests = {
        Action.LIST: ref,
        Action.STOP: target,
        Action.SPAWN: SpawnAgent(
            **ref.model_dump(),
            operation_id=uuid4(),
            harness="review",
            name="worker",
            role="test",
            purpose="test",
        ),
        Action.REPLACE: ReplaceAgent(**target.model_dump(), role="new"),
    }
    admitted = []

    async def handle(
        request: Manage, delivery: Received, current: Callable[[], bool]
    ) -> ManagementResult:
        admitted.append(request.action)
        return ManagementResult(
            result=ManagementStatus.OK, operation_id=request.operation_id
        )

    authority = Authority(actions, handle, ready=True)
    results = {}
    for action, args in requests.items():
        request = Manage(id=1, correlation_id=uuid4(), action=action, arguments=args)
        decoded = decode_request(encode_frame(request))
        assert decoded == request
        results[action] = (
            await manage(decoded, authority, wake, lambda: True)
        ).receipt.result
    assert frozenset(admitted) == actions
    assert results == dict.fromkeys(Action, ManagementStatus.DENIED) | dict.fromkeys(
        actions, ManagementStatus.OK
    )
