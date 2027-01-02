"""Match a card to one live wake and reconcile evidence without replay."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass
from hashlib import sha256
from time import time
from uuid import UUID

from tachles.contract.approval import APPROVAL_TIMEOUT, Proposal, Verdict
from tachles.contract.protocol import Received
from tachles.contract.remote import (
    Assignment,
    ConsentRequest,
    Effect,
    Evidence,
    Outcome,
    Result,
)
from tachles.database.evidence import Address, Ledger, Record
from tachles.database.tasks import JournalUnavailable
from tachles.sidecar.guard import Guard
from tachles.sidecar.management import Authority
from tachles.sidecar.rights import Consumed
from tachles.sidecar.tasks import Tasks
from tachles.spawner.approvals import MAX_PROPOSALS, Approvals
from tachles.spawner.transport import RemoteUnavailable, Session, now
from tachles.steering.chat import Update

logger = logging.getLogger(__name__)


class ReportingFailed(Exception):
    """The original thread did not confirm delivery."""

    def __init__(self, operation: UUID | None) -> None:
        self.operation = operation
        super().__init__(str(operation) if operation else "relay evidence unavailable")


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
    address: Address


class OwnerConsent:
    def __init__(
        self,
        session: Session,
        tasks: Tasks | Guard,
        auth: Authority,
        approvals: Approvals,
    ) -> None:
        self.session = session
        self.tasks = tasks
        self.auth = auth
        self.approvals = approvals
        self.store = ledger(session)
        self.decisions: dict[UUID, Decision] = {}
        self.lock = asyncio.Lock()
        self.failures: dict[UUID | None, ReportingFailed] = {}

    @property
    def workspace(self) -> str:
        workspace = getattr(self.approvals.chat, "workspace", None)
        return workspace if isinstance(workspace, str) and workspace.strip() else ""

    async def decide(
        self, request: ConsentRequest, wake: Received, current: Callable[[], bool]
    ) -> Result:
        proposal = request.proposal
        operation = proposal.operation_id
        session = self.session
        name = session.binding.name
        auth = self.auth
        channel = self.approvals
        workspace, thread = self.workspace, channel.thread
        refused = Result(ok=False)
        if (
            not self.store
            or not workspace
            or not thread
            or not session.peer
            or not auth.launch_id
            or not auth.matches(proposal, wake)
            or not current()
            or channel.task != wake.task_id
        ):
            return refused
        if request.confirm is not None:
            prior = self.decisions.get(operation)
            if (
                not prior
                or prior.request != request.model_copy(update={"confirm": None})
                or prior.verdict != request.confirm
                or not await self.tasks.confirm_remote(name, wake)
                or not self.original_thread(prior.address)
                or channel.thread != prior.address.thread
                or not current()
                or now() >= prior.deadline
            ):
                return refused
            if isinstance(self.tasks, Guard) and prior.verdict == Verdict.APPROVED:
                right = Consumed.approval(
                    name, request.assignment, proposal, channel.owner
                )
                if not await self.tasks.consume(
                    right,
                    lambda: (
                        current()
                        and self.original_thread(prior.address)
                        and channel.thread == thread
                        and now() < prior.deadline
                    ),
                ) and not await self.tasks.recover(
                    right,
                    lambda: (
                        current()
                        and self.original_thread(prior.address)
                        and channel.thread == thread
                        and now() < prior.deadline
                    ),
                ):
                    return refused
            return Result(
                ok=True, decision=prior.verdict, seconds=prior.deadline - now()
            )
        if not await self.tasks.confirm_remote(name, wake):
            return refused
        decision = await channel.remote_request(
            name,
            auth,
            proposal,
            wake,
            lambda: (
                self.workspace == workspace and channel.thread == thread and current()
            ),
            native=request.native,
        )
        if not decision:
            return refused
        verdict, pending = decision
        if not pending.card:
            return refused
        identity = Evidence(
            session=session.generation,
            worker=session.peer,
            assignment=request.assignment,
            operation=operation,
        )
        address = Address(channel.owner, workspace, thread, pending.card)
        retention = self.tasks.remaining(wake.task_id)
        try:
            await self.store.claim(
                identity,
                time() + retention,
                verdict,
                request.native,
                digest(request),
                address,
            )
        except JournalUnavailable:
            self.failed(operation, "storage")
            if pending.live():
                await channel.report(
                    wake.task_id,
                    f"{operation} · Decision storage failed. Consent unavailable.",
                )
            return refused
        if not pending.live() or not current():
            return refused
        self.decisions[operation] = Decision(
            request, verdict, pending.deadline, address
        )
        return Result(
            ok=True, decision=verdict, retention=self.tasks.remaining(wake.task_id)
        )

    async def observe(self, outcome: Outcome) -> Result:
        if (
            not self.store
            or outcome.evidence.session != self.session.generation
            or outcome.evidence.worker != self.session.peer
        ):
            return Result(ok=False)
        async with self.lock:
            if not await self.store.observe(outcome):
                return Result(ok=False)
            for record in await self.store.read(outcome.evidence):
                if record.outcome.effect or not record.native:
                    await self.notify(record)
        return Result(ok=True)

    def original_thread(self, address: Address) -> bool:
        return bool(
            address.workspace
            and address.owner == self.approvals.owner
            and address.workspace == self.workspace
            and address.thread
        )

    def failed(self, operation: UUID | None, reason: str) -> None:
        if operation not in self.failures and len(self.failures) >= MAX_PROPOSALS:
            del self.failures[next(iter(self.failures))]
        self.failures[operation] = ReportingFailed(operation)
        logger.warning(
            "remote status unconfirmed operation=%s error=%s", operation, reason
        )

    async def notify(self, row: Record) -> None:
        address = row.address
        if not self.store or not self.original_thread(address) or row.expires <= time():
            return
        outcome = row.outcome
        receipt = "confirmed" if outcome.received else "unknown"
        status = f"Decision {row.decision}. Worker receipt {receipt}."
        if row.native:
            status += f" File effect {outcome.effect or 'unknown'}."
        if row.reported == status:
            return
        try:
            async with asyncio.timeout(min(APPROVAL_TIMEOUT, row.expires - time())):
                await self.approvals.chat.post(
                    address.thread, Update(f"{outcome.evidence.operation} · {status}")
                )
                await self.store.reported(outcome.evidence, status)
        except asyncio.CancelledError:
            self.failed(outcome.evidence.operation, "cancelled")
            raise
        except Exception as error:  # noqa: BLE001 - the durable row remains unreported
            self.failed(outcome.evidence.operation, type(error).__name__)
        else:
            self.failures.pop(outcome.evidence.operation, None)

    async def reconcile(self, task: UUID | None = None) -> None:
        if not self.store:
            return
        try:
            async with asyncio.timeout(APPROVAL_TIMEOUT), self.lock:
                await self.store.purge()
                self.failures.pop(None, None)
                async for row in self.store.entries(task):
                    await self.recover(row, lookup=task is None)
        except (JournalUnavailable, TimeoutError) as error:
            self.failed(None, type(error).__name__)

    async def recover(self, row: Record, *, lookup: bool) -> None:
        if not self.store:
            return
        if not self.original_thread(row.address) or row.expires <= time():
            return
        identity = row.outcome.evidence
        if (
            lookup
            and self.session.live()
            and (
                not row.outcome.received
                or row.native
                and row.outcome.effect in (None, Effect.UNKNOWN)
            )
        ):
            try:
                result = await self.session.call(
                    identity, min(self.session.link.lease, row.expires - time())
                )
            except RemoteUnavailable:
                pass
            else:
                if result.outcome and result.outcome.evidence == identity:
                    await self.store.observe(result.outcome)
                    for updated in await self.store.read(identity):
                        await self.notify(updated)
                    return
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
