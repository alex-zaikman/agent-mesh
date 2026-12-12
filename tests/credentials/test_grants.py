"""Credential grants are scoped to a trusted assignment and a live deadline."""

from __future__ import annotations

from datetime import timedelta

import pytest

from agentmesh.credentials.grants import GrantDenied, GrantPolicy, TaskBinding
from tests.credentials.kit import DEADLINE, PROFILE, PROVIDER
from tests.toolkit.clock import Clock


class TestGrantPolicy:
    def test_resolves_the_approved_profile(
        self, policy: GrantPolicy, binding: TaskBinding
    ) -> None:
        grant = policy.authorize(
            binding,
            requested_profile=PROFILE,
            approved_profile=PROFILE,
            deadline=DEADLINE,
            supervised=True,
        )
        assert (grant.binding, grant.profile, grant.provider, grant.deadline) == (
            binding,
            PROFILE,
            PROVIDER,
            DEADLINE,
        )

    @pytest.mark.parametrize(
        ("requested", "approved", "supervised"),
        [
            ("other", PROFILE, True),
            ("unknown", "unknown", True),
            (PROFILE, PROFILE, False),
        ],
    )
    def test_refuses_unapproved_or_unattended_access(
        self,
        policy: GrantPolicy,
        binding: TaskBinding,
        requested: str,
        approved: str,
        supervised: bool,
    ) -> None:
        with pytest.raises(GrantDenied):
            policy.authorize(
                binding,
                requested_profile=requested,
                approved_profile=approved,
                deadline=DEADLINE,
                supervised=supervised,
            )

    @pytest.mark.parametrize("seconds_after", [0, 1])
    def test_refuses_a_grant_at_or_past_its_deadline(
        self,
        policy: GrantPolicy,
        binding: TaskBinding,
        clock: Clock,
        seconds_after: int,
    ) -> None:
        clock.now = DEADLINE + timedelta(seconds=seconds_after)
        with pytest.raises(GrantDenied):
            policy.authorize(
                binding,
                requested_profile=PROFILE,
                approved_profile=PROFILE,
                deadline=DEADLINE,
                supervised=True,
            )

    def test_refuses_the_same_profile_in_another_workspace(
        self, policy: GrantPolicy, binding: TaskBinding
    ) -> None:
        outside = binding.model_copy(
            update={
                "sandbox": binding.sandbox.model_copy(
                    update={"workspace": "other-workspace"}
                )
            }
        )
        with pytest.raises(
            GrantDenied, match="outside the credential policy workspace"
        ):
            policy.authorize(
                outside,
                requested_profile=PROFILE,
                approved_profile=PROFILE,
                deadline=DEADLINE,
                supervised=True,
            )
