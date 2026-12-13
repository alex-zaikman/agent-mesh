"""Define the optional single-use execution boundary and recovery facts."""

from __future__ import annotations

from abc import ABC, abstractmethod
from asyncio import StreamReader, StreamWriter
from base64 import b32encode
from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager
from enum import StrEnum
from typing import Protocol
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from agentmesh.contract.relay import RelayExit, Start
from agentmesh.contract.sandbox import SandboxIdentity


class UnresolvedAllocation(RuntimeError):
    """Block replacement while the owner cannot prove cleanup."""


class SandboxError(RuntimeError):
    """The sandbox could not accept or finish this attempt."""


class RelayFailure(SandboxError):
    def __init__(self, status: int) -> None:
        self.status = status
        super().__init__(
            RelayExit(status).name if status in RelayExit else "unknown relay exit"
        )


class Scope(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    gateway: str
    workspace: str
    agent: str


class AllocationMode(StrEnum):
    PROFILED = "profiled"
    PROVIDER_FREE = "provider-free"


class AllocationResult(StrEnum):
    DELETED = "deleted"
    NOT_CREATED = "not-created"


class Allocation(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    scope: Scope
    attempt: UUID
    mode: AllocationMode
    sandbox_id: str | None = None
    instance: str | None = None
    epoch: str | None = None
    attach_request: UUID | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    attach_epoch: str | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    detach_request: UUID | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    stop_request: UUID | None = None
    stopped: bool = False
    released: bool = False
    delete_request: UUID | None = None
    result: AllocationResult | None = None
    unresolved: str | None = None

    @property
    def name(self) -> str:
        # The gateway accepts up to 19 DNS-label characters.
        return "am-" + b32encode(self.attempt.bytes[:10]).decode().lower()

    @property
    def identity(self) -> SandboxIdentity:
        if not self.sandbox_id:
            raise UnresolvedAllocation(self.name)
        return SandboxIdentity(
            workspace=self.scope.workspace, name=self.name, id=self.sandbox_id
        )


class Allocations(Protocol):
    async def reserve(self, allocation: Allocation) -> None: ...
    async def replace(self, previous: Allocation, updated: Allocation) -> None: ...
    async def pending(self) -> list[Allocation]: ...


class Sandbox(Protocol):
    @property
    def allocation(self) -> Allocation: ...
    async def allocate(self) -> SandboxIdentity: ...
    async def link_attach(self, request: UUID) -> None: ...
    def expect(self, provider: str | None, epoch: str) -> None: ...
    async def verify(self, *, detaching: str | None = None) -> None: ...
    async def revoked(self, request: UUID, epoch: str) -> None: ...
    async def prepare_bridge(self, deadline: float) -> None: ...
    def can_start(self) -> bool: ...
    def start(self, work: Start) -> None: ...
    async def exchange(self, reader: StreamReader, writer: StreamWriter) -> None: ...
    def interrupt(self) -> None: ...
    async def stop(self) -> None: ...
    async def release(self) -> None: ...
    async def destroy(self) -> None: ...
    async def unresolved(self, reason: str) -> None: ...


class SandboxRuntime(Protocol):
    def new(
        self, attempt: UUID, mode: AllocationMode = AllocationMode.PROVIDER_FREE
    ) -> Sandbox: ...
    def pending(self) -> AsyncIterator[Sandbox]: ...


class SandboxFactory(ABC):
    """Select dedicated dispatch before the service opens any listener."""

    @abstractmethod
    def open(self, agent: str) -> AbstractAsyncContextManager[SandboxRuntime]: ...
