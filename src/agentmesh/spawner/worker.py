"""Worker-local wake socket. Only typed replies and consent can cross the hub."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from contextlib import suppress
from dataclasses import replace
from uuid import UUID

from agentmesh.contract.approval import MAX_PENDING, Proposal, Verdict
from agentmesh.contract.errors import ProtocolError
from agentmesh.contract.protocol import (
    FRAME_END,
    MAX_FRAME_BYTES,
    Ask,
    Decided,
    Failure,
    FailureCode,
    Manage,
    Received,
    Send,
    SendReceipt,
    Sent,
    decode_request,
    encode_frame,
)
from agentmesh.contract.remote import (
    MAX_CALLS,
    Assignment,
    Binding,
    Effect,
    Evidence,
    Grant,
    Reply,
    ReplyReceipt,
    Request,
    Result,
    Wake,
)
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.subjects import agent_subject
from agentmesh.contract.team import ManagementResult
from agentmesh.contract.trace import DeliveryContext
from agentmesh.logs.context import message_context
from agentmesh.sidecar.generation import LocalFactory
from agentmesh.sidecar.management import Authority, ask
from agentmesh.spawner.consent import WorkerConsent, ledger
from agentmesh.spawner.harness import HarnessSpec, local_builder
from agentmesh.spawner.paths import socket_path
from agentmesh.spawner.remote import binding, reply_action
from agentmesh.spawner.transport import RemoteLink, RemoteUnavailable, Session, now


class Socket:
    def __init__(
        self, session: Session, request: Wake, deadline: float, consent: WorkerConsent
    ) -> None:
        self.consent = consent
        self.authority = Authority(
            frozenset(),
            self.refuse,
            launch_id=session.generation,
            ready=True,
            approve=self.approve,
        )
        self.session = session
        self.request = request
        self.deadline = deadline
        self.clients: set[asyncio.Task[None]] = set()
        self.receipts: list[asyncio.Task[Result] | asyncio.Task[None]] = []
        self.pending = 0
        self.calls = 0
        self.closed = False

    async def refuse(
        self, request: Manage, wake: Received, current: Callable[[], bool]
    ) -> ManagementResult:
        raise RemoteUnavailable

    async def approve(
        self, proposal: Proposal, wake: Received, current: Callable[[], bool]
    ) -> Verdict:
        return await self.consent.request(proposal, current, native=False)

    async def gate(
        self, proposal: Proposal, delivery: DeliveryContext, current: Callable[[], bool]
    ) -> Verdict:
        if delivery != DeliveryContext.model_validate(
            self.request.wake, from_attributes=True
        ):
            return Verdict.UNAVAILABLE
        return await self.consent.request(
            proposal, lambda: self.live() and current(), native=True
        )

    async def report(
        self, task: UUID, message: str, operation: UUID | None, effect: Effect | None
    ) -> None:
        if task == self.request.wake.task_id and operation:
            await self.consent.report(operation, effect)

    def live(self) -> bool:
        return not self.closed and self.session.live() and now() < self.deadline

    def accept(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        if not self.live() or len(self.clients) >= MAX_PENDING:
            writer.close()
            return
        task = asyncio.create_task(self.serve(reader, writer))
        self.clients.add(task)
        task.add_done_callback(self.clients.discard)

    async def close(self) -> bool:
        completed = self.closed
        self.closed = True
        for task in self.clients:
            task.cancel()
        if not completed:
            for receipt in self.receipts:
                receipt.cancel()
        await asyncio.gather(*self.clients, *self.receipts, return_exceptions=True)
        return all(
            not receipt.cancelled() and receipt.exception() is None
            for receipt in self.receipts
        )

    async def serve(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        calls: dict[int, asyncio.Task[None]] = {}
        try:
            while self.live():
                request = decode_request(await reader.readuntil(FRAME_END))
                if (
                    not isinstance(request, (Ask, Send))
                    or request.id in calls
                    or self.pending >= MAX_PENDING
                    or self.calls >= MAX_CALLS
                ):
                    break
                self.calls += 1
                self.pending += 1
                task = calls[request.id] = asyncio.create_task(
                    self.exchange(
                        request, writer, lambda: self.live() and not reader.at_eof()
                    )
                )
                task.add_done_callback(
                    lambda t, key=request.id: self.finished(t, calls, key, writer)
                )
        except (
            asyncio.IncompleteReadError,
            asyncio.LimitOverrunError,
            ProtocolError,
            OSError,
        ):
            return
        finally:
            writer.close()
            for task in calls.values():
                task.cancel()
            await asyncio.gather(*calls.values(), return_exceptions=True)
            with suppress(OSError):
                await writer.wait_closed()

    def finished(
        self,
        task: asyncio.Task[None],
        calls: dict[int, asyncio.Task[None]],
        key: int,
        writer: asyncio.StreamWriter,
    ) -> None:
        self.pending -= 1
        calls.pop(key, None)
        if not task.cancelled() and task.exception():
            writer.close()

    async def exchange(
        self,
        request: Ask | Send,
        writer: asyncio.StreamWriter,
        current: Callable[[], bool],
    ) -> None:
        wake = self.request.wake
        if isinstance(request, Ask):
            response = await ask(request, self.authority, wake, current)
        elif reply_action(request, wake) is not None and current():
            result = await self.session.call(
                Reply(assignment=self.request.assignment, send=request),
                self.deadline - now(),
            )
            if (
                not result.sent
                or result.sent.id != request.id
                or result.sent.receipt.operation_id != request.operation_id
            ):
                raise RemoteUnavailable
            response = result.sent
        else:
            response = Failure(
                id=request.id,
                code=FailureCode.INVALID_REQUEST,
                detail="expected reply to active wake",
            )
        if current():
            writer.write(encode_frame(response))
            await writer.drain()
            if isinstance(response, Sent) and isinstance(response.receipt, SendReceipt):
                # The runtime may disconnect as soon as it reads Sent.
                receipt = ReplyReceipt(
                    assignment=self.request.assignment,
                    operation=request.operation_id,
                )
                call = self.session.call(receipt, self.session.link.lease)
                self.receipts.append(asyncio.create_task(call))
            elif isinstance(response, Decided) and response.receipt.result in (
                Verdict.APPROVED,
                Verdict.DENIED,
            ):
                report = self.consent.report(request.operation_id)
                self.receipts.append(asyncio.create_task(report))


class Worker:
    def __init__(
        self, link: RemoteLink, route: Binding, factory: LocalFactory | HarnessSpec
    ) -> None:
        self.session = Session(link, route, self.handle)
        self.factory = factory
        self.store = ledger(self.session)
        self.turn = asyncio.Lock()

    async def handle(self, request: Request) -> Result:
        if isinstance(request, Evidence) and self.store:
            rows = await self.store.read(request)
            return Result(ok=True, outcome=rows[0].outcome if rows else None)
        if not isinstance(request, Wake):
            return Result(ok=False)
        wake = request.wake
        route = self.session.binding
        if (
            wake.sender != route.requester
            or wake.target != agent_subject(route.name)
            or request.assignment != Assignment.for_wake(request.assignment.proxy, wake)
        ):
            return Result(ok=False)
        # A cancelled turn may still be unwinding its runtime and socket.
        async with self.turn:
            try:
                return await self.run(request)
            finally:
                if self.store:
                    await self.store.purge()

    async def run(self, request: Wake) -> Result:
        wake = request.wake
        start = now()
        grant = await self.session.call(
            Grant(assignment=request.assignment), self.session.link.lease
        )
        deadline = start + grant.seconds
        consent = WorkerConsent(
            self.session,
            self.store,
            request.assignment,
            deadline,
            start + grant.retention,
        )
        socket = Socket(self.session, request, deadline, consent)
        factory = self.factory
        if isinstance(factory, HarnessSpec):
            native = factory.config.native_approvals
            factory = local_builder(
                replace(
                    factory,
                    approvals=self.store is not None,
                    gate=socket.gate if native else None,
                    report=socket.report if native else None,
                    fresh=True,
                )
            )
        with socket_path() as path, message_context(wake):
            async with asyncio.timeout_at(deadline):
                if not socket.live():
                    raise RemoteUnavailable
                async with await asyncio.start_unix_server(
                    socket.accept, path=path, limit=MAX_FRAME_BYTES
                ):
                    try:
                        async with factory(path) as started:
                            if not socket.live():
                                raise RemoteUnavailable
                            await started.runtime.wake(wake.payload)
                            socket.closed = True
                    finally:
                        confirmed = await socket.close()
        return Result(ok=confirmed)


async def serve_worker(
    link: RemoteLink,
    allowed_owner: str,
    contract: SpawnContract,
    factory: LocalFactory | HarnessSpec,
) -> None:
    """Serve a single generation. A new invocation creates a fresh binding."""
    if isinstance(factory, HarnessSpec) and (
        factory.contract != contract or factory.actions or factory.view
    ):
        raise ValueError("expected local wake-only harness")
    worker = Worker(link, binding(allowed_owner, contract), factory)
    if worker.store:
        await worker.store.purge()
    async with worker.session.open(worker=True):
        await worker.session.closed.wait()
