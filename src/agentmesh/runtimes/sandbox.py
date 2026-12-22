"""Define the optional single-use execution boundary and recovery facts."""

from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from asyncio import StreamReader, StreamWriter
from base64 import b32encode
from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager
from enum import StrEnum
from typing import TYPE_CHECKING, Protocol
from uuid import UUID

from pydantic import BaseModel, ConfigDict

from agentmesh.contract.relay import RelayExit, Start
from agentmesh.contract.sandbox import SandboxIdentity
from agentmesh.proc.tasks import join_shutdown

if TYPE_CHECKING:
    from google.protobuf.struct_pb2 import Struct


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
    volume: UUID | None = None
    sandbox_id: str | None = None
    instance: str | None = None
    epoch: str | None = None
    attach_request: UUID | None = None
    attach_epoch: str | None = None
    detach_request: UUID | None = None
    stop_request: UUID | None = None
    stopped: bool = False
    released: bool = False
    delete_request: UUID | None = None
    result: AllocationResult | None = None
    unresolved: str | None = None

    @property
    def allows_auth_volume(self) -> bool:
        return self.mode == AllocationMode.PROFILED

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


class StoredSandbox:
    """Finish each durable transition and its local update before cancellation."""

    def __init__(
        self, store: Allocations, allocation: Allocation, recovering: bool
    ) -> None:
        self._store = store
        self.allocation = allocation
        self.reserved = recovering

    async def _reserve(self) -> None:
        async def commit() -> None:
            await self._store.reserve(self.allocation)
            self.reserved = True

        await join_shutdown(asyncio.create_task(commit()))

    async def _save(self, **fields: object) -> None:
        async def commit() -> None:
            updated = self.allocation.model_copy(update=fields)
            await self._store.replace(self.allocation, updated)
            self.allocation = updated

        await join_shutdown(asyncio.create_task(commit()))

    async def bind_turn(self) -> str:
        return ""

    async def release_turn(self) -> None:
        return


class Sandbox(Protocol):
    @property
    def allocation(self) -> Allocation: ...
    async def allocate(self, volume: UUID | None = None) -> SandboxIdentity: ...
    async def identity_conflict(self) -> None: ...
    async def observe_mount(self, config: Struct, admitting: bool) -> None: ...
    async def link_attach(self, request: UUID) -> None: ...
    def expect(self, provider: str | None, epoch: str) -> None: ...
    async def verify(self, *, detaching: str | None = None) -> None: ...
    async def revoked(self, request: UUID, epoch: str) -> None: ...
    async def prepare_bridge(self, deadline: float) -> None: ...
    def can_start(self) -> bool: ...
    def start(self, work: Start) -> None: ...
    async def bind_turn(self) -> str: ...
    async def release_turn(self) -> None: ...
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
