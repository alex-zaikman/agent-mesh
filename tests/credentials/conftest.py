"""Supply trusted task bindings and an isolated credentials harness."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import timedelta
from pathlib import Path

import pytest

from agentmesh.credentials.grants import (
    Grant,
    GrantPolicy,
    SandboxIdentity,
    TaskBinding,
)
from tests.credentials.kit import DEADLINE, PROFILE, PROVIDER, CredentialHarness
from tests.toolkit.clock import Clock
from tests.toolkit.openshellpeer import serve_openshell


@pytest.fixture
def clock() -> Clock:
    return Clock(DEADLINE - timedelta(seconds=1))


@pytest.fixture
def binding() -> TaskBinding:
    return TaskBinding(
        task_id="write-tests",
        agent_id="coder",
        sandbox=SandboxIdentity(
            workspace="project", name="sandbox-once", id="sandbox-id"
        ),
    )


@pytest.fixture
def policy(clock: Clock, binding: TaskBinding) -> GrantPolicy:
    return GrantPolicy(
        binding.sandbox.workspace,
        {PROFILE: PROVIDER, "other": "other-provider"},
        clock=clock,
    )


@pytest.fixture
def grant(policy: GrantPolicy, binding: TaskBinding) -> Grant:
    return policy.authorize(
        binding,
        requested_profile=PROFILE,
        approved_profile=PROFILE,
        deadline=DEADLINE,
        supervised=True,
    )


@pytest.fixture
async def harness(
    tmp_path: Path, clock: Clock, grant: Grant
) -> AsyncIterator[CredentialHarness]:
    async with serve_openshell() as (peer, channel):
        yield CredentialHarness(peer, channel, tmp_path / "journal.db", clock, grant)
