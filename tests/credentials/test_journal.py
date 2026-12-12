"""Generated grant operations preserve exclusive ownership across restarts."""

from __future__ import annotations

from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal
from uuid import uuid4

import pytest
from hypothesis import given
from hypothesis import strategies as st

from agentmesh.credentials.grants import (
    Grant,
    GrantDenied,
    SandboxIdentity,
    TaskBinding,
)
from agentmesh.credentials.journal import Action, Mutation, MutationJournal
from tests.credentials.kit import DEADLINE, PROFILE, PROVIDER

type State = Literal["unclaimed", "active", "revoking"]


class TestMutationJournal:
    @given(
        st.lists(st.tuples(st.sampled_from(list(Action)), st.booleans()), max_size=16)
    )
    def test_ownership_and_revocation_survive_reopen(
        self, operations: list[tuple[Action, bool]]
    ) -> None:
        sandbox = SandboxIdentity(
            workspace="workspace", name="dedicated", id="sandbox-id"
        )
        binding = TaskBinding(task_id="task", agent_id="agent", sandbox=sandbox)
        grants = (
            Grant(
                binding=binding, profile=PROFILE, provider=PROVIDER, deadline=DEADLINE
            ),
            Grant(
                binding=binding, profile=PROFILE, provider=PROVIDER, deadline=DEADLINE
            ),
        )
        owner = None
        state: State = "unclaimed"
        records = []
        with TemporaryDirectory() as directory:
            path = Path(directory) / "grants.db"
            for action, other in operations:
                grant = grants[other]
                record = Mutation(
                    request_id=uuid4(),
                    action=action,
                    grant=grant,
                    resource_version=1,
                    recorded_at=DEADLINE,
                )
                journal = MutationJournal(path)
                match action, state, grant.id == owner:
                    case Action.ATTACH, "unclaimed", _:
                        state, owner = "active", grant.id
                    case Action.ATTACH, "active", True:
                        pass
                    case Action.DETACH, ("active" | "revoking"), True:
                        state = "revoking"
                    case _:
                        with pytest.raises(GrantDenied):
                            journal.record(record)
                        assert journal.requests() == tuple(
                            row.request_id for row in records
                        )
                        continue
                journal.record(record)
                records.append(record)
                assert MutationJournal(path).load(record.request_id) == (record, None)
                assert journal.requests() == tuple(row.request_id for row in records)
