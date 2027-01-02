"""Bind one owner decision to one waiting operation on a live launch."""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from secrets import token_urlsafe
from uuid import UUID

from tachles.contract.approval import APPROVAL_TIMEOUT, MAX_PENDING, Proposal, Verdict
from tachles.contract.protocol import Received
from tachles.contract.remote import Assignment, Effect
from tachles.contract.trace import DeliveryContext
from tachles.sidecar.guard import Guard
from tachles.sidecar.management import Authority
from tachles.sidecar.rights import Consumed
from tachles.steering.chat import Approval, Chat, Decision, Update

logger = logging.getLogger(__name__)
SENSITIVE = re.compile(
    r"(?i)password|secret|token|authorization|api[_ -]?key|private key|xox[baprs]-|sk-[\w-]{12,}"
)
MAX_PROPOSALS = 128


@dataclass
class Pending:
    proposal: Proposal
    future: asyncio.Future[Verdict]
    live: Callable[[], bool]
    card: str | None = None
    deadline: float = 0


class Approvals:
    def __init__(
        self,
        chat: Chat,
        owner: str,
        remaining: Callable[[UUID], float],
        *,
        guard: Guard | None = None,
    ) -> None:
        self.chat = chat
        self.owner = owner
        self.guard = guard
        self.remaining = remaining
        self.task: UUID | None = None
        self.thread = ""
        self.pending: dict[str, Pending] = {}
        self.operations: dict[tuple[UUID, UUID, int, UUID], Pending] = {}

    def open(self, task: UUID, thread: str) -> None:
        self.task, self.thread = task, thread

    def close(self) -> None:
        self.task = None
        for request in self.pending.values():
            if not request.future.done():
                request.future.set_result(Verdict.UNAVAILABLE)
        self.pending.clear()
        self.operations.clear()

    def expire_invalid(self) -> None:
        for pending in self.pending.values():
            if not pending.future.done() and not pending.live():
                pending.future.set_result(Verdict.UNAVAILABLE)

    def decide(self, event: Decision) -> bool:
        request = self.pending.get(event.token)
        if (
            not request
            or event.actor != self.owner
            or self.thread != event.thread
            or request.card != event.card
            or request.future.done()
            or not request.live()
        ):
            return False
        request.future.set_result(Verdict.APPROVED if event.approve else Verdict.DENIED)
        return True

    async def remote_request(
        self,
        name: str,
        auth: Authority,
        proposal: Proposal,
        wake: Received,
        current: Callable[[], bool],
        *,
        native: bool,
    ) -> tuple[Verdict, Pending] | None:
        launch = auth.launch_id
        if not launch:
            return None
        key = launch, wake.message_id, wake.delivery_attempt, proposal.operation_id
        # A remote decision belongs to a single durable claimant.
        if key in self.operations:
            return None
        verdict = await self.request(
            name, auth, proposal, wake, current, native=native, remote=True
        )
        pending = self.operations.get(key)
        if pending and verdict in (Verdict.APPROVED, Verdict.DENIED):
            return verdict, pending
        return None

    async def request(
        self,
        name: str,
        auth: Authority,
        proposal: Proposal,
        wake: Received | DeliveryContext,
        current: Callable[[], bool],
        *,
        native: bool = False,
        remote: bool = False,
    ) -> Verdict:
        launch = auth.launch_id
        task = wake.task_id
        duration = min(APPROVAL_TIMEOUT, self.remaining(task))
        if auth.deadline is None:
            return Verdict.UNAVAILABLE
        duration = min(duration, auth.deadline - asyncio.get_running_loop().time())
        deadline = asyncio.get_running_loop().time() + duration

        def live() -> bool:
            return (
                self.task == task
                and auth.deadline is not None
                and auth.launch_id == launch
                and auth.allows(task)
                and current()
                and self.remaining(task) > 0
                and asyncio.get_running_loop().time() < deadline
            )

        if not launch or not live():
            return Verdict.UNAVAILABLE
        key = launch, wake.message_id, wake.delivery_attempt, proposal.operation_id
        if prior := self.operations.get(key):
            if prior.proposal != proposal or prior.future.done() or not prior.live():
                return Verdict.UNAVAILABLE
            if self.guard:
                return Verdict.UNAVAILABLE
            result = await asyncio.shield(prior.future)
            return result if live() else Verdict.UNAVAILABLE
        if len(self.pending) >= MAX_PENDING or len(self.operations) >= MAX_PROPOSALS:
            return Verdict.UNAVAILABLE
        details = (proposal.action, proposal.target, proposal.reason)
        if any(
            not part.strip() or not part.isprintable() or SENSITIVE.search(part)
            for part in details
        ):
            return Verdict.UNAVAILABLE

        source = (
            "Codex file change" if native else "Agent-provided request for consent only"
        )
        expires = datetime.now(UTC) + timedelta(seconds=duration)
        text = (
            f"{source} from {name}\nAction: {proposal.action}\nTarget: {proposal.target}\n"
            f"Reason: {proposal.reason}\nExpires {expires:%H:%M:%S} UTC. Only buttons decide this request."
        )
        token = token_urlsafe()
        request = Pending(
            proposal,
            asyncio.get_running_loop().create_future(),
            live,
            deadline=deadline,
        )
        self.operations[key] = self.pending[token] = request
        try:
            async with asyncio.timeout_at(deadline):
                post = await self.chat.post(self.thread, Approval(text, live, token))
                request.card = post.id
                result = await asyncio.shield(request.future)
                if not live():
                    return Verdict.UNAVAILABLE
                if self.guard and not remote and result == Verdict.APPROVED:
                    assignment = Assignment(
                        proxy=launch,
                        task=task,
                        branch=wake.conversation_id,
                        message=wake.message_id,
                        attempt=wake.delivery_attempt,
                    )
                    right = Consumed.approval(name, assignment, proposal, self.owner)
                    if not await self.guard.consume(right, live):
                        return Verdict.UNAVAILABLE
                logger.info(
                    "owner decision launch=%s task=%s operation=%s result=%s",
                    launch,
                    task,
                    proposal.operation_id,
                    result,
                )
                return result
        except TimeoutError:
            return Verdict.EXPIRED
        except Exception:  # noqa: BLE001 - fail closed on transport errors
            logger.warning("approval delivery unconfirmed task=%s", task)
            return Verdict.UNAVAILABLE
        finally:
            self.pending.pop(token, None)
            if not request.future.done():
                request.future.set_result(Verdict.UNAVAILABLE)

    async def report(
        self,
        task: UUID,
        message: str,
        operation: UUID | None = None,
        effect: Effect | None = None,
    ) -> None:
        if self.task == task and message:
            try:
                async with asyncio.timeout(APPROVAL_TIMEOUT):
                    await self.chat.post(self.thread, Update(message))
            except Exception:  # noqa: BLE001 - fail closed on transport errors
                logger.warning("decision status delivery unconfirmed task=%s", task)
