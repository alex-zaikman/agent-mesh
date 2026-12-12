"""Authorize named provider profiles for supervised tasks on the trusted host."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import UTC, datetime, tzinfo
from uuid import UUID, uuid4

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field


class CredentialError(RuntimeError):
    """Report a credential grant or reconciliation failure."""


class GrantDenied(CredentialError):
    """Refuse an unapproved, expired, or incorrectly bound grant."""


class SandboxIdentity(BaseModel):
    """Identify a sandbox allocated by the trusted runtime."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    workspace: str = Field(min_length=1)
    name: str = Field(min_length=1)
    id: str = Field(min_length=1)


class TaskBinding(BaseModel):
    """Bind a task and agent to the sandbox assigned by the runtime."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    task_id: str = Field(min_length=1)
    agent_id: str = Field(min_length=1)
    sandbox: SandboxIdentity


class Grant(BaseModel):
    """Carry trusted grant metadata without holding credential material."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: UUID = Field(default_factory=uuid4)
    binding: TaskBinding
    profile: str = Field(min_length=1)
    provider: str = Field(min_length=1)
    deadline: AwareDatetime

    def require_live(self, now: datetime) -> None:
        """Refuse attachment or admission once the grant reaches its deadline."""
        if now >= self.deadline:
            raise GrantDenied("the credential grant has expired")

    def require_binding(self, binding: TaskBinding) -> None:
        """Require the task, agent and sandbox assigned by the trusted runtime."""
        if self.binding != binding:
            raise GrantDenied("the credential grant does not match the task binding")


class GrantPolicy:
    """Resolve approved profiles to provider instances in one gateway workspace."""

    def __init__(
        self,
        workspace: str,
        profiles: Mapping[str, str],
        *,
        clock: Callable[[tzinfo], datetime] = datetime.now,
    ) -> None:
        if not workspace:
            raise ValueError("the credential policy requires a workspace")
        self._workspace = workspace
        self._profiles = dict(profiles)
        self._clock = clock

    def authorize(
        self,
        binding: TaskBinding,
        *,
        requested_profile: str,
        approved_profile: str,
        deadline: datetime,
        supervised: bool,
    ) -> Grant:
        """Issue a grant from a trusted assignment and a requested profile."""
        match (
            supervised,
            binding.sandbox.workspace == self._workspace,
            self._profiles.get(requested_profile),
        ):
            case False, _, _:
                raise GrantDenied("credential grants require a trusted supervisor")
            case _, False, _:
                raise GrantDenied(
                    "the sandbox is outside the credential policy workspace"
                )
            case True, True, str(provider) if (
                provider and requested_profile == approved_profile
            ):
                grant = Grant(
                    binding=binding,
                    profile=approved_profile,
                    provider=provider,
                    deadline=deadline,
                )
                grant.require_live(self._clock(UTC))
                return grant
            case _:
                raise GrantDenied("the requested credential profile is not approved")
