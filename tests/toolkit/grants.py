"""Build credential grants and mutation intents for behavior tests."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

from tachles.contract.sandbox import SandboxIdentity
from tachles.credentials.grants import Grant, TaskBinding
from tachles.credentials.journal import Action, Mutation

DEADLINE = datetime(2030, 1, 1, tzinfo=UTC)
PROFILE = "repo-pr"
PROVIDER = "configured-app"


def competing_grants(*, sandbox_id: str = "sandbox-id") -> tuple[Grant, Grant]:
    sandbox = SandboxIdentity(workspace="workspace", name="dedicated", id=sandbox_id)
    binding = TaskBinding(task_id="task", agent_id="agent", sandbox=sandbox)
    return (
        Grant(binding=binding, profile=PROFILE, provider=PROVIDER, deadline=DEADLINE),
        Grant(binding=binding, profile=PROFILE, provider=PROVIDER, deadline=DEADLINE),
    )


def intent(action: Action, grant: Grant) -> Mutation:
    return Mutation(
        request_id=uuid4(),
        action=action,
        grant=grant,
        resource_version=1,
        recorded_at=DEADLINE,
    )
