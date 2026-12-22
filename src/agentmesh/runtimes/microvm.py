"""Single-use, provider-free Linux guests with durable launch and exit evidence."""

from __future__ import annotations

import asyncio
import logging
import socket
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

from agentmesh.contract.relay import Start
from agentmesh.contract.sandbox import POLL_SECONDS, SandboxIdentity
from agentmesh.proc.tasks import run_blocking
from agentmesh.runtimes.sandbox import (
    Allocation,
    AllocationMode,
    AllocationResult,
    Allocations,
    SandboxError,
    Scope,
    StoredSandbox,
    UnresolvedAllocation,
)
from agentmesh.runtimes.vfkit import Assets, Job, listen
from agentmesh.runtimes.vm_owner import LAUNCH, Outcome
from agentmesh.runtimes.vsock import GuestStream

logger = logging.getLogger(__name__)
PROFILES_DISABLED = "VM profiles disabled"


@dataclass
class MicroVMRuntime:
    scope: Scope
    store: Allocations
    state: Path
    assets: Assets
    argv: tuple[str, ...]
    keys: Mapping[str, str] | None = None

    def new(
        self, attempt: UUID, mode: AllocationMode = AllocationMode.PROVIDER_FREE
    ) -> VM:
        if mode != AllocationMode.PROVIDER_FREE:
            raise SandboxError(PROFILES_DISABLED)
        return VM(self, Allocation(scope=self.scope, attempt=attempt, mode=mode))

    async def pending(self) -> AsyncIterator[VM]:
        for row in await self.store.pending():
            if (
                row.scope != self.scope
                or row.volume is not None
                or row.mode != AllocationMode.PROVIDER_FREE
                or row.sandbox_id not in (None, row.attempt.hex)
            ):
                raise UnresolvedAllocation(row.name)
            yield VM(self, row, recovering=True)


class VM(StoredSandbox):
    def __init__(
        self, runtime: MicroVMRuntime, row: Allocation, recovering: bool = False
    ) -> None:
        super().__init__(runtime.store, row, recovering)
        self.runtime = runtime
        self.job = Job(runtime.state, row.attempt.hex)
        self.interrupted = recovering
        self.control: socket.socket | None = None
        self.listener: socket.socket | None = None
        self.stream: GuestStream | None = None
        self.monitor: asyncio.Task[None] | None = None

    async def allocate(self, volume: UUID | None = None) -> SandboxIdentity:
        if volume is not None:
            raise SandboxError(PROFILES_DISABLED)
        if self.reserved or self.interrupted:
            raise SandboxError("allocation unavailable")
        await self._reserve()
        await run_blocking(self.runtime.assets.stage, self.job.disk)
        self.job.sockets.mkdir(mode=0o700, exist_ok=True)
        self.listener = listen(self.job.guest)
        with listen(self.job.control) as control:
            await run_blocking(self.job.bootstrap, self.runtime.assets)
            self.control, _ = await asyncio.get_running_loop().sock_accept(control)
        await self._save(sandbox_id=self.job.attempt)
        if self.interrupted:
            raise SandboxError("interrupted before launch")
        await asyncio.get_running_loop().sock_sendall(self.control, LAUNCH)
        self.monitor = asyncio.create_task(self._watch(self.control))
        return self.allocation.identity

    async def _watch(self, control: socket.socket) -> None:
        try:
            await asyncio.get_running_loop().sock_recv(control, 1)
        except OSError:
            pass
        if not self.job.receipt.is_file():
            self.interrupt()

    async def _connect(self, listener: socket.socket) -> None:
        with listener:
            endpoint, _ = await asyncio.get_running_loop().sock_accept(listener)
        self.stream = GuestStream(*await asyncio.open_unix_connection(sock=endpoint))

    async def prepare_bridge(self, deadline: float) -> None:
        if (
            self.listener is None
            or self.monitor is None
            or self.interrupted
            or self.stream
        ):
            raise SandboxError("no guest listener")
        async with asyncio.timeout_at(deadline):
            # A failed boot can leave accept pending even after a verified exit.
            async with asyncio.TaskGroup() as group:
                connection = group.create_task(self._connect(self.listener))
                await asyncio.wait(
                    (connection, self.monitor), return_when=asyncio.FIRST_COMPLETED
                )
                if not connection.done():
                    connection.cancel()
            if self.interrupted:
                raise SandboxError("VM interrupted before guest connection")
            if self.stream is None:
                outcome = await run_blocking(self.job.outcome)
                logger.error(
                    "VM startup failed attempt=%s outcome=%s", self.job.attempt, outcome
                )
                raise SandboxError("VM stopped before guest connection")
            await self.stream.prepare(self.runtime.argv)

    def can_start(self) -> bool:
        return (
            not self.interrupted
            and self.monitor is not None
            and not self.monitor.done()
            and self.stream is not None
            and self.stream.can_start()
        )

    def start(self, work: Start) -> None:
        if not self.can_start() or self.stream is None:
            raise SandboxError("guest unavailable")
        self.stream.start(work)

    async def exchange(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        if self.interrupted or self.stream is None:
            raise SandboxError("guest unavailable")
        await self.stream.exchange(reader, writer)

    def interrupt(self) -> None:
        self.interrupted = True
        if self.stream:
            self.stream.writer.close()
        if self.listener:
            self.listener.close()
        if self.monitor and self.monitor is not asyncio.current_task():
            self.monitor.cancel()
        if self.control:
            self.control.close()

    async def stop(self) -> None:
        self.interrupt()
        if self.monitor:
            await asyncio.gather(self.monitor, return_exceptions=True)
        if not self.reserved or self.allocation.result or self.allocation.stopped:
            return
        sandbox_id = self.allocation.sandbox_id
        if sandbox_id:
            while not self.job.receipt.is_file():
                await asyncio.sleep(POLL_SECONDS)
            if self.job.outcome() == Outcome.ABSENT:
                sandbox_id = None
        await run_blocking(self.job.unload)
        await self._save(stopped=True, sandbox_id=sandbox_id)

    async def release(self) -> None:
        if not self.allocation.stopped:
            raise UnresolvedAllocation(self.job.attempt)
        if not self.allocation.released:
            await self._save(released=True)

    async def destroy(self) -> None:
        if self.allocation.result:
            return
        if not self.allocation.stopped or not self.allocation.released:
            raise UnresolvedAllocation(self.job.attempt)
        await run_blocking(self.job.remove)
        await self._save(
            result=AllocationResult.DELETED
            if self.allocation.sandbox_id
            else AllocationResult.NOT_CREATED
        )

    async def unresolved(self, reason: str) -> None:
        if self.reserved and not self.allocation.result:
            logger.error("unresolved VM attempt=%s reason=%s", self.job.attempt, reason)
            await self._save(unresolved=reason)

    def expect(self, provider: str | None, epoch: str) -> None:
        raise SandboxError(PROFILES_DISABLED)

    async def identity_conflict(self) -> None:
        raise SandboxError(PROFILES_DISABLED)

    async def observe_mount(self, config: object, admitting: bool) -> None:
        raise SandboxError(PROFILES_DISABLED)

    async def link_attach(self, request: UUID) -> None:
        raise SandboxError(PROFILES_DISABLED)

    async def revoked(self, request: UUID, epoch: str) -> None:
        raise SandboxError(PROFILES_DISABLED)

    async def verify(self, *, detaching: str | None = None) -> None:
        raise SandboxError(PROFILES_DISABLED)
