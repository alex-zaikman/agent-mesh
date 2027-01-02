"""Bind a provisioned remote worker to one owner-side sidecar."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import UUID

from tachles.bridge.client import connect
from tachles.contract.conversation import MessageKind
from tachles.contract.protocol import Received, Send, SendReceipt, Sent
from tachles.contract.remote import (
    Assignment,
    Binding,
    ConsentRequest,
    Grant,
    Outcome,
    Reply,
    ReplyReceipt,
    Request,
    Result,
    Wake,
)
from tachles.contract.spawn import SpawnContract
from tachles.contract.subjects import name_token
from tachles.logs.context import bind_trace
from tachles.runtimes.lifecycle import Lifecycle
from tachles.sidecar.generation import StartedRuntime
from tachles.sidecar.guard import Guard
from tachles.sidecar.management import Authority
from tachles.sidecar.rights import Consumed
from tachles.sidecar.tasks import Tasks
from tachles.spawner.approvals import Approvals
from tachles.spawner.consent import OwnerConsent
from tachles.spawner.transport import RemoteLink, RemoteUnavailable, Session, now


def binding(owner: str, contract: SpawnContract) -> Binding:
    contract.require_core()
    if (
        contract.state
        or not owner.strip()
        or contract.listen_to
        or contract.queue_group
        or len(contract.can_talk_to) != 1
    ):
        raise ValueError("remote worker requires one named requester")
    requester = name_token(contract.can_talk_to[0])
    if requester == contract.name:
        raise ValueError("remote worker cannot be its own requester")
    return Binding(owner=owner, name=contract.name, requester=requester)


def reply_action(send: Send, wake: Received) -> MessageKind | None:
    if (
        isinstance(send.action, str)
        and send.conversation_id == wake.conversation_id
        and send.in_reply_to == wake.id
    ):
        return send.action
    return None


class Proxy:
    def __init__(
        self,
        link: RemoteLink,
        route: Binding,
        tasks: Tasks | Guard,
        auth: Authority,
        approvals: Approvals | None,
    ) -> None:
        self.route = route
        self.tasks = tasks
        self.auth = auth
        self.approvals = approvals
        self.session = Session(link, route, self.handle)
        self.consent = (
            OwnerConsent(self.session, tasks, auth, approvals) if approvals else None
        )
        self.auth.connected = self.session.live
        self.turn: asyncio.Task[Result] | None = None
        self.path: Path
        self.replies: dict[UUID, asyncio.Future[bool]] = {}
        self.admitted: set[UUID] = set()
        self.unconfirmed: UUID | None = None
        self.completed: UUID | None = None
        self.finished = asyncio.Event()
        self.granted = False
        self.grant_timer: asyncio.TimerHandle | None = None

    def remaining(self, wake: Received, *, consent: bool = False) -> float:
        if (
            not self.session.live()
            or self.auth.wake is not wake
            or not self.auth.deadline
            or not self.tasks.live_remote(self.route.name, wake, consent=consent)
        ):
            return 0
        return max(
            0, min(self.tasks.remaining(wake.task_id), self.auth.deadline - now())
        )

    async def handle(self, request: Request) -> Result:
        if isinstance(request, Outcome) and self.consent:
            return await self.consent.observe(request)
        wake = self.auth.wake
        launch = self.auth.launch_id
        turn = self.turn
        if (
            not wake
            or not launch
            or not turn
            or turn.done()
            or not isinstance(request, (Grant, Reply, ReplyReceipt, ConsentRequest))
            or request.assignment != Assignment.for_wake(launch, wake)
            or not (remaining := self.remaining(wake))
        ):
            return Result(ok=False)
        match request:
            case Grant():
                if isinstance(self.tasks, Guard):
                    right = Consumed(
                        member=self.route.name, assignment=request.assignment
                    )
                    won = await self.tasks.consume(
                        right, lambda: self._active(turn, wake) and not self.granted
                    )
                    remaining = self.remaining(wake)
                    if won:
                        if not remaining or not await self.tasks.issue(
                            right, lambda: self._active(turn, wake)
                        ):
                            return Result(ok=False)
                    elif not remaining or not await self.tasks.recover(
                        right, lambda: self._active(turn, wake)
                    ):
                        return Result(ok=False)
                    remaining = self.remaining(wake)
                    if not remaining:
                        return Result(ok=False)
                return self._grant(wake, remaining)
            case ReplyReceipt(operation=operation):
                return self._confirm(operation)
            case ConsentRequest() if self.granted and self.consent:
                return await self.consent.decide(
                    request, wake, lambda: self._active(turn, wake, consent=True)
                )
            case Reply(send=send) if self.granted:
                return await self._reply(send, wake)
            case _:
                return Result(ok=False)

    def _grant(self, wake: Received, remaining: float) -> Result:
        self.granted = True
        if self.grant_timer:
            self.grant_timer.cancel()
        return Result(
            ok=True, seconds=remaining, retention=self.tasks.remaining(wake.task_id)
        )

    def _confirm(self, operation: UUID) -> Result:
        if operation not in self.admitted:
            return Result(ok=False)
        confirmation = self.replies[operation]
        if not confirmation.done():
            confirmation.set_result(True)
        return Result(ok=True)

    def _active(
        self, turn: asyncio.Task[Result], wake: Received, *, consent: bool = False
    ) -> bool:
        return bool(
            self.turn is turn
            and not turn.done()
            and not turn.cancelling()
            and self.remaining(wake, consent=consent)
        )

    async def _reply(self, send: Send, wake: Received) -> Result:
        action = reply_action(send, wake)
        if action is None:
            return Result(ok=False)
        operation = send.operation_id
        with bind_trace(wake.trace_id, message_id=wake.id):
            async with connect(self.path) as client:
                if not self.remaining(wake):
                    return Result(ok=False)
                if operation not in self.replies:
                    self.replies[operation] = asyncio.get_running_loop().create_future()
                elif operation not in self.admitted:
                    return Result(ok=False)
                receipt = await client.reply(
                    action, send.payload, parent=wake, operation_id=operation
                )
                if isinstance(receipt, SendReceipt):
                    self.admitted.add(operation)
                elif operation not in self.admitted:
                    self.replies.pop(operation).set_result(True)
                if self.approvals:
                    self.approvals.expire_invalid()
                return Result(ok=True, sent=Sent(id=send.id, receipt=receipt))

    def cancel(self, key: UUID) -> None:
        if self.auth.wake and self.auth.wake.task_id == key and self.turn:
            self.turn.cancel()

    async def dispatch(self, payload: str) -> None:
        wake = self.auth.wake
        launch = self.auth.launch_id
        if (
            not wake
            or not launch
            or wake.payload != payload
            or not (remaining := self.remaining(wake))
        ):
            raise RemoteUnavailable
        request = Wake(assignment=Assignment.for_wake(launch, wake), wake=wake)
        self.granted = False
        self.finished.clear()
        self.completed = None
        self.turn = asyncio.create_task(self.session.call(request, remaining))
        try:
            self.grant_timer = asyncio.get_running_loop().call_later(
                self.session.link.lease, self.turn.cancel
            )
            await self.turn
            if not self.granted or any(
                not reply.done() for reply in self.replies.values()
            ):
                raise RemoteUnavailable
            self.completed = wake.id
        finally:
            if self.grant_timer:
                self.grant_timer.cancel()
            for receipt in self.replies.values():
                if not receipt.done():
                    self.unconfirmed = wake.task_id
                    receipt.set_result(False)
            self.replies.clear()
            self.admitted.clear()
            self.finished.set()
            self.turn = None
            if self.consent:
                self.consent.decisions.clear()

    @asynccontextmanager
    async def start(self, path: Path) -> AsyncGenerator[StartedRuntime]:
        self.path = path
        async with self.session.open(), Lifecycle(self.dispatch) as runtime:
            if self.consent:
                await self.consent.reconcile()
            yield StartedRuntime(runtime)
