"""Authorize named provider profiles for supervised tasks on the trusted host."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import UTC, datetime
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


def utc_now() -> datetime:
    """Read the current UTC time."""
    return datetime.now(UTC)


class GrantPolicy:
    """Resolve approved profiles to provider instances in one gateway workspace."""

    def __init__(
        self,
        workspace: str,
        profiles: Mapping[str, str],
        *,
        clock: Callable[[], datetime] = utc_now,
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
        if not supervised:
            raise GrantDenied("credential grants require a trusted supervisor")
        if binding.sandbox.workspace != self._workspace:
            raise GrantDenied("the sandbox is outside the credential policy workspace")
        if requested_profile != approved_profile or not (
            provider := self._profiles.get(approved_profile)
        ):
            raise GrantDenied("the requested credential profile is not approved")

        grant = Grant(
            binding=binding,
            profile=approved_profile,
            provider=provider,
            deadline=deadline,
        )
        grant.require_live(self._clock())
        return grant
