"""Match a card to one live wake and reconcile evidence without replay."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass
from hashlib import sha256
from time import time
from uuid import UUID

from agentmesh.contract.approval import APPROVAL_TIMEOUT, Proposal, Verdict
from agentmesh.contract.protocol import Received
from agentmesh.contract.remote import (
    Assignment,
    ConsentRequest,
    Effect,
    Evidence,
    Outcome,
    Result,
)
from agentmesh.database.evidence import Address, Ledger, Record
from agentmesh.database.tasks import JournalUnavailable
from agentmesh.sidecar.management import Authority
from agentmesh.sidecar.tasks import Tasks
from agentmesh.spawner.approvals import Approvals
from agentmesh.spawner.transport import RemoteUnavailable, Session, now
from agentmesh.steering.chat import Update

logger = logging.getLogger(__name__)


class ReportingFailed(Exception):
    """The original thread did not confirm delivery."""


def ledger(session: Session) -> Ledger | None:
    link = session.link
    return (
        Ledger(link.state_dir, link.host, link.peer, session.binding)
        if link.state_dir
        else None
    )


def digest(request: ConsentRequest) -> str:
    return sha256(request.model_dump_json().encode()).hexdigest()


@dataclass(frozen=True)
class Decision:
    request: ConsentRequest
    verdict: Verdict
    deadline: float


class OwnerConsent:
    def __init__(
        self, session: Session, tasks: Tasks, auth: Authority, approvals: Approvals
    ) -> None:
        self.session = session
        self.tasks = tasks
        self.auth = auth
        self.approvals = approvals
        self.store = ledger(session)
        self.decisions: dict[UUID, Decision] = {}
        self.lock = asyncio.Lock()
        self.failures: list[ReportingFailed] = []

    @property
    def workspace(self) -> str:
        return getattr(self.approvals.chat, "workspace", "local")

    async def decide(
        self, request: ConsentRequest, wake: Received, current: Callable[[], bool]
    ) -> Result:
        proposal = request.proposal
        operation = proposal.operation_id
        session = self.session
        name = session.binding.name
        auth = self.auth
        channel = self.approvals
        refused = Result(ok=False)
        if (
            not self.store
            or not session.peer
            or not auth.launch_id
            or not auth.matches(proposal, wake)
            or not current()
            or channel.task != wake.task_id
        ):
            return refused
        if request.confirm is not None:
            prior = self.decisions.pop(operation, None)
            if (
                not prior
                or prior.request != request.model_copy(update={"confirm": None})
                or prior.verdict != request.confirm
                or not await self.tasks.confirm_remote(name, wake)
                or not current()
                or now() >= prior.deadline
            ):
                return refused
            return Result(
                ok=True, decision=prior.verdict, seconds=prior.deadline - now()
            )
        key = auth.launch_id, wake.id, wake.delivery_attempt, operation
        if key in channel.operations or not await self.tasks.confirm_remote(name, wake):
            return refused
        verdict = await channel.request(
            name, auth, proposal, wake, current, native=request.native
        )
        pending = channel.operations.get(key)
        if (
            not pending
            or not pending.card
            or verdict not in (Verdict.APPROVED, Verdict.DENIED)
        ):
            return refused
        identity = Evidence(
            session=session.generation,
            worker=session.peer,
            assignment=request.assignment,
            operation=operation,
        )
        address = Address(channel.owner, self.workspace, channel.thread, pending.card)
        retention = self.tasks.remaining(wake.task_id)
        await self.store.claim(
            identity,
            time() + retention,
            verdict,
            request.native,
            digest(request),
            address,
        )
        if not pending.live() or not current():
            return refused
        self.decisions[operation] = Decision(request, verdict, pending.deadline)
        return Result(
            ok=True, decision=verdict, retention=self.tasks.remaining(wake.task_id)
        )

    async def observe(self, outcome: Outcome) -> Result:
        if not self.store:
            return Result(ok=False)
        async with self.lock:
            rows = await self.store.read(outcome.evidence)
            if not rows:
                return Result(ok=False)
            row = rows[0]
            if outcome.effect and (
                not row.native
                or (outcome.effect == "created" and row.decision != Verdict.APPROVED)
            ):
                return Result(ok=False)
            await self.store.observe(outcome)
            for record in await self.store.read(outcome.evidence):
                if record.outcome.effect or not record.native:
                    await self.notify(record)
        return Result(ok=True)

    def original_thread(self, address: Address) -> bool:
        return bool(
            address.owner == self.approvals.owner
            and address.workspace == self.workspace
            and address.thread
        )

    async def notify(self, row: Record) -> None:
        address = row.address
        if not self.store or not self.original_thread(address):
            return
        outcome = row.outcome
        receipt = "confirmed" if outcome.received else "unknown"
        status = f"Decision {row.decision}. Worker receipt {receipt}."
        if row.native:
            status += f" File effect {outcome.effect or 'unknown'}."
        if row.reported == status:
            return
        try:
            async with asyncio.timeout(APPROVAL_TIMEOUT):
                await self.approvals.chat.post(
                    address.thread, Update(f"{outcome.evidence.operation} · {status}")
                )
        except Exception as error:  # noqa: BLE001 - the durable row remains unreported
            failure = ReportingFailed(str(outcome.evidence.operation))
            self.failures[:] = [failure]
            logger.warning(
                "remote status unconfirmed operation=%s error=%s",
                failure,
                type(error).__name__,
            )
            return
        await self.store.reported(outcome.evidence, status)

    async def reconcile(self, task: UUID | None = None) -> None:
        if not self.store:
            return
        async with self.lock:
            await self.store.purge()
            async for row in self.store.entries(task):
                if not self.original_thread(row.address):
                    continue
                identity = row.outcome.evidence
                if (
                    task is None
                    and self.session.live()
                    and (
                        not row.outcome.received
                        or row.native
                        and row.outcome.effect in (None, "unknown")
                    )
                ):
                    try:
                        result = await self.session.call(
                            identity, self.session.link.lease
                        )
                    except RemoteUnavailable:
                        pass
                    else:
                        if result.outcome and result.outcome.evidence == identity:
                            await self.store.observe(result.outcome)
                            for updated in await self.store.read(identity):
                                await self.notify(updated)
                            continue
                await self.notify(row)


class WorkerConsent:
    def __init__(
        self,
        session: Session,
        store: Ledger | None,
        assignment: Assignment,
        deadline: float,
        retain_until: float,
    ) -> None:
        self.session = session
        self.store = store
        self.assignment = assignment
        self.deadline = deadline
        self.retain_until = retain_until
        self.claims: dict[UUID, Evidence] = {}

    async def request(
        self, proposal: Proposal, current: Callable[[], bool], *, native: bool
    ) -> Verdict:
        session = self.session
        if not self.store or not session.peer or not current() or not session.live():
            return Verdict.UNAVAILABLE
        request = ConsentRequest(
            assignment=self.assignment, proposal=proposal, native=native
        )
        try:
            deadline = min(self.deadline, now() + APPROVAL_TIMEOUT)
            async with asyncio.timeout_at(deadline):
                result = await session.call(request, APPROVAL_TIMEOUT)
                verdict = result.decision
                if verdict not in (Verdict.APPROVED, Verdict.DENIED) or not current():
                    return Verdict.UNAVAILABLE
                evidence = Evidence(
                    session=session.peer,
                    worker=session.generation,
                    assignment=self.assignment,
                    operation=proposal.operation_id,
                )
                await self.store.claim(
                    evidence,
                    time() + min(result.retention, self.retain_until - now()),
                    verdict,
                    native,
                    digest(request),
                )
                if not current():
                    return Verdict.UNAVAILABLE
                issued = now()
                confirmed = await session.call(
                    request.model_copy(update={"confirm": verdict}), session.link.lease
                )
                if (
                    confirmed.decision == verdict
                    and current()
                    and session.live()
                    and now() < min(issued + confirmed.seconds, deadline)
                ):
                    self.claims[proposal.operation_id] = evidence
                    return verdict
        except RemoteUnavailable, JournalUnavailable, TimeoutError:
            logger.warning(
                "remote consent unavailable operation=%s", proposal.operation_id
            )
        return Verdict.UNAVAILABLE

    async def report(self, operation: UUID, effect: Effect | None = None) -> None:
        if not self.store or not (identity := self.claims.get(operation)):
            return
        outcome = Outcome(evidence=identity, received=True, effect=effect)
        try:
            await self.store.observe(outcome)
            await self.session.call(outcome, self.session.link.lease)
        except RemoteUnavailable, JournalUnavailable:
            logger.warning("remote receipt unconfirmed operation=%s", operation)
