"""Supply trusted task bindings and an isolated credentials harness."""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterator
from contextlib import ExitStack
from datetime import timedelta
from os import getenv
from pathlib import Path

import pytest
from sqlalchemy import URL

from agentmesh.credentials.grants import (
    Grant,
    GrantPolicy,
    SandboxIdentity,
    TaskBinding,
)
from tests.credentials.kit import DEADLINE, PROFILE, PROVIDER, CredentialHarness
from tests.toolkit.clock import Clock
from tests.toolkit.databases import local_database, postgres_schema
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
def journal_url(tmp_path: Path) -> Iterator[URL]:
    if postgres_url := getenv("AGENT_MESH_TEST_POSTGRES_URL"):
        with postgres_schema(postgres_url) as isolated_url:
            yield isolated_url
    else:
        yield local_database(tmp_path / "journal.db")


@pytest.fixture
async def harness(
    journal_url: URL, clock: Clock, grant: Grant
) -> AsyncIterator[CredentialHarness]:
    async with serve_openshell() as (peer, channel):
        with ExitStack() as journals:
            yield CredentialHarness(peer, channel, journal_url, journals, clock, grant)
