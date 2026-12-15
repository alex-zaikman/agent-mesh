"""Authorize named provider profiles for supervised tasks on the trusted host."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, tzinfo
from uuid import UUID, uuid4

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from agentmesh.contract.sandbox import SandboxIdentity


class CredentialError(RuntimeError):
    """Report a credential grant or reconciliation failure."""


class GrantDenied(CredentialError):
    """Refuse an unapproved, expired, or incorrectly bound grant."""


@dataclass(frozen=True)
class AuthBinding:
    profile: str
    provider: str
    provider_id: str


@dataclass(frozen=True)
class ProviderVersion:
    id: str
    version: int

    def bind(self, profile: str, provider: str) -> AuthBinding:
        if not self.id or self.version <= 0:
            raise GrantDenied("provider identity unavailable")
        return AuthBinding(profile, provider, self.id)


@dataclass(frozen=True)
class Enrollment:
    binding: AuthBinding
    volume: UUID

    def require(self, binding: AuthBinding) -> UUID:
        if self.binding != binding:
            raise GrantDenied("auth volume binding changed")
        return self.volume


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

    def provider_for(self, profile: str) -> str:
        """Resolve an operator-approved profile without issuing a grant."""
        provider = self._profiles.get(profile)
        if not isinstance(provider, str) or not provider:
            raise GrantDenied("the requested credential profile is not approved")
        return provider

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
        if requested_profile != approved_profile:
            raise GrantDenied("the requested credential profile is not approved")
        grant = Grant(
            binding=binding,
            profile=approved_profile,
            provider=self.provider_for(approved_profile),
            deadline=deadline,
        )
        grant.require_live(self._clock(UTC))
        return grant
