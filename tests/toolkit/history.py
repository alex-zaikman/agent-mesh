"""Build task decisions and the broker credentials that retain them."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager
from pathlib import Path
from secrets import token_urlsafe
from uuid import UUID, uuid7

import pytest
from pydantic import TypeAdapter

from tachles.broker.directory import Credential
from tachles.broker.server import HOST, RunningServer
from tachles.bus.client import Connection, _jetstream, connect
from tachles.bus.history import TaskStream, provision
from tachles.contract.envelope import MAX_ENVELOPE_BYTES, Envelope
from tachles.contract.protocol import Manage, Reason, Received, Send
from tachles.contract.remote import Request, Result, Wake
from tachles.contract.spawn import SpawnContract
from tachles.contract.subjects import TaskSubjects, agent_recipient, agent_subject
from tachles.contract.team import Action, SpawnAgent
from tachles.contract.wire import UnknownFields
from tachles.sidecar.entries import Admit, Published, SendEntry, Start
from tachles.sidecar.guard import Guard
from tachles.sidecar.history import Event, Opened, advance
from tachles.sidecar.link import AgentLink
from tachles.sidecar.management import Authority
from tachles.sidecar.reservation import reserve_publication, send_intent, send_subject
from tachles.sidecar.retained import History, Write
from tachles.sidecar.state import Incoming, Opening, Task, operation_key
from tachles.sidecar.tasks import Handoff
from tachles.spawner.declare import Team
from tachles.spawner.mutations import Reservation
from tachles.spawner.remote import Proxy, binding
from tachles.spawner.transport import Session, now
from tachles.telemetry.context import Parent
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.clock import EpochClock
from tests.toolkit.conversations import SOURCE, WORKER, incoming, opening
from tests.toolkit.hub import hub
from tests.toolkit.meshes import retained_mesh
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.streams import OpenJetStream

EVENT = TypeAdapter(Event)
HISTORY_BYTES = 64 * 1024


class CheckedHistory:
    """Compare every accepted decision with a fresh replay of the serialized prefix."""

    def __init__(self, request: Opening) -> None:
        self.request = request
        self._prior: Task | None = None
        self._records: list[str] = []

    def append(self, event: Event) -> Task:
        task = advance(self.request.operation_id, self._prior, event)
        raw = event.model_dump_json()
        assert self.request.payload not in raw
        self._records.append(raw)
        restored = None
        for record in self._records:
            restored = advance(task.id, restored, EVENT.validate_json(record))
        assert restored == task
        self._prior = task
        return task

    def admit_opening(self, worker: SpawnContract) -> tuple[Task, Received]:
        first, message = first_claim(self.request)
        self.append(first)
        fact = published(message)
        task = self.append(fact)
        item = incoming(message)
        claim = Admit.decide(task, item, task.sends[fact.key], worker.name, uuid7())
        task = self.append(claim)
        return task, task.received(item, worker, claim.delivery)


def published(message: Envelope, *, refused: bool = False) -> Published:
    return Published(
        key=operation_key(message.sender, message.operation_id),
        message=message.id,
        refused=refused,
    )


def send_entry(
    task: Task, request: Opening | Send, sender: SpawnContract
) -> tuple[SendEntry, Envelope]:
    subject = send_subject(request, sender, task)
    assert not isinstance(subject, Reason)
    proposal = reserve_publication(
        task,
        request,
        sender,
        subject,
        send_intent(request),
        MAX_ENVELOPE_BYTES,
        uuid7(),
    )
    assert not isinstance(proposal, Reason)
    reserved, step = proposal
    return SendEntry(operation=request.operation_id, step=step), reserved.envelope


def first_claim(
    request: Opening, launch: UUID | None = None
) -> tuple[Opened, Envelope]:
    start = Start(
        opening=Parent.unrecorded(),
        rules=request.conversation,
        budget=request.budget,
        delegates=request.delegates,
    )
    task = start.create(request.operation_id, request.trace_id, 1.0)
    send, message = send_entry(task, request, SOURCE)
    binding = (request.target, launch) if launch else None
    return Opened(
        trace_id=task.trace_id,
        created=task.created,
        send=send.model_copy(update={"start": start, "binding": binding}),
    ), message


async def append_broken_opening(stream: TaskStream) -> UUID:
    """Store a first claim that incorrectly names an earlier task revision."""
    first, message = first_claim(opening())
    broken = Write(task_id=message.task_id, previous=1, write_id=uuid7(), event=first)
    await stream.append(message.task_id, 0, broken.model_dump_json().encode())
    return message.task_id


def credential(user: str) -> Credential:
    return Credential(user, token_urlsafe(32), f"_INBOX.{user}", 0)


@asynccontextmanager
async def signed_in(
    server: RunningServer, user: Credential
) -> AsyncIterator[Connection]:
    async with connect(
        server.url,
        user=user.user,
        password=user.password,
        inbox_prefix=user.inbox_prefix,
        reconnect=False,
    ) as connection:
        yield connection


@asynccontextmanager
async def guards(
    jetstream: OpenJetStream, count: int = 2, *, capacity: int = HISTORY_BYTES
) -> AsyncIterator[list[Guard]]:
    subjects = TaskSubjects(uuid7())
    async with AsyncExitStack() as stack:
        connections = [
            await stack.enter_async_context(jetstream()) for _ in range(count)
        ]
        streams = [TaskStream(conn, subjects, HUNG_TEST_GUARD) for conn in connections]
        await provision(streams[0], capacity)
        yield [Guard(History(stream), clock=EpochClock(1.0)) for stream in streams]


def agent_link(
    guard: Guard, contract: SpawnContract, *, bus: Connection | None = None
) -> AgentLink:
    link = AgentLink(
        contract,
        bus or guard.history.stream.connection,
        UnknownFields.REJECT,
        tasks=guard,
        capacity=1,
        can_dispatch=lambda: True,
        io_timeout=HUNG_TEST_GUARD,
    )
    link.notify()
    link.changed.clear()
    return link


async def transfer(
    sender: Guard,
    recipient: Guard,
    request: Opening | Send,
    source: SpawnContract,
    target: SpawnContract,
    starts: list[Received] | None = None,
    *,
    wake: bool = True,
) -> Received:
    sending = agent_link(sender, source)
    receiving = agent_link(recipient, target)
    bus = recipient.history.stream.connection
    messages = await bus.subscribe(target.subject)
    await bus.flush()
    receipt = await sending.send(request)
    delivery = receiving.decode(await messages.next(HUNG_TEST_GUARD))
    assert delivery and delivery.envelope.id == receipt.receipt.message_id
    return await _receive(receiving, delivery, starts, wake=wake)


async def _receive(
    receiving: AgentLink,
    delivery: Incoming,
    starts: list[Received] | None,
    *,
    wake: bool = True,
) -> Received:
    assert receiving.offer(delivery)
    claimed = await receiving.claim(
        lambda: True,
        wake=wake,
        handoff=Handoff(None, lambda item: starts.append(item) is None)
        if starts is not None
        else None,
    )
    assert claimed
    return claimed


@asynccontextmanager
async def before_receipt(
    server: RunningServer,
    sender: Guard,
    recipient: Guard,
    request: Opening | Send,
    source: SpawnContract,
    target: SpawnContract,
    starts: list[Received],
) -> AsyncIterator[Received]:
    """Hold only the sender's work connection, leaving both guards free to reply."""
    relay = BrokerRelay()
    async with (
        relay.forward(server.port) as port,
        connect(f"nats://{HOST}:{port}") as conn,
    ):
        sending = agent_link(sender, source, bus=conn)
        receiving = agent_link(recipient, target)
        bus = recipient.history.stream.connection
        messages = await bus.subscribe(target.subject)
        await bus.flush()
        await conn.flush()
        relay.hold_delivery = b"PONG"
        relay.release.clear()
        async with asyncio.TaskGroup() as group:
            sent = group.create_task(sending.send(request))
            try:
                await relay.held.wait()
                delivery = receiving.decode(await messages.next(HUNG_TEST_GUARD))
                assert delivery
                yield await _receive(receiving, delivery, starts)
                assert not sent.done()
            finally:
                relay.release.set()
        assert sent.result().receipt.message_id == delivery.envelope.id


class AppendGate:
    """Stop each conditional publish at the wire until the scenario releases it."""

    def __init__(self, subjects: TaskSubjects) -> None:
        self.prefix = f"HPUB {subjects.prefix}.".encode()
        self.attempts: asyncio.Queue[asyncio.Event] = asyncio.Queue()

    async def before(self, data: bytes) -> None:
        if self.prefix in data:
            release = asyncio.Event()
            self.attempts.put_nowait(release)
            await release.wait()


@asynccontextmanager
async def gated_guard(
    server: RunningServer, subjects: TaskSubjects, *, lose_ack: bool = False
) -> AsyncIterator[tuple[Guard, AppendGate]]:
    relay = BrokerRelay()
    gate = AppendGate(subjects)
    relay.before_request = gate.before
    if lose_ack:
        relay.drop_publish = gate.prefix
    async with (
        relay.forward(server.port) as port,
        connect(f"nats://{HOST}:{port}") as conn,
    ):
        yield (
            Guard(
                History(
                    TaskStream(conn, subjects, 0.3 if lose_ack else HUNG_TEST_GUARD)
                )
            ),
            gate,
        )


def worker_authority(launch: UUID, wake: Received | None = None) -> Authority:
    return Authority(
        frozenset(),
        lambda *_: pytest.fail("unexpected management"),
        ready=True,
        launch_id=launch,
        deadline=now() + HUNG_TEST_GUARD,
        wake=wake,
    )


@asynccontextmanager
async def remote_turn(
    root: Path, guard: Guard, launch: UUID, wake: Received
) -> AsyncIterator[Proxy]:
    """Hold the remote session open while the test requests its grant."""
    assigned = asyncio.Event()

    async def receive(request: Request) -> Result:
        assert isinstance(request, Wake) and request.wake == wake
        assigned.set()
        return await asyncio.get_running_loop().create_future()

    async def listen() -> None:
        async with peer.open(worker=True):
            await peer.closed.wait()

    auth = worker_authority(launch, wake)
    guard.authorities[WORKER.name] = auth
    await guard.history.refresh()
    async with hub(root) as (left, right), asyncio.TaskGroup() as group:
        route = binding("owner", WORKER)
        proxy = Proxy(left, route, guard, auth, None)
        peer = Session(right, route, receive)
        group.create_task(listen())
        async with proxy.session.open():
            group.create_task(proxy.dispatch(wake.payload))
            await assigned.wait()
            yield proxy


def creation(guard: Guard, actor: UUID, wake: Received, name: str) -> Reservation:
    args = SpawnAgent(
        conversation_id=wake.conversation_id,
        in_reply_to=wake.id,
        delivery_attempt=wake.delivery_attempt,
        operation_id=uuid7(),
        name=name,
        purpose="review",
        role="check",
        harness="python",
    )
    request = Manage(id=1, action=Action.SPAWN, arguments=args)
    member = agent_recipient(wake.target)
    assert member
    return Reservation(guard, actor, wake, request, lambda: True, member)


@asynccontextmanager
async def retained_team(team: Team, guard: Guard, store: Path) -> AsyncIterator[Team]:
    """Exercise real Team turns while the public startup still uses the journal."""
    team._validate()
    guard.clock = team._clock
    async with retained_mesh(guard, reply_required=True) as mesh:
        try:
            team._owner = await team._spawn_members(mesh, store)
            team._mesh = mesh
            yield team
        finally:
            team._mesh = None
            team._owner = None


@asynccontextmanager
async def team_mode(
    team: Team, store: Path, jetstream: OpenJetStream, *, retained: bool
) -> AsyncIterator[Team]:
    if retained:
        async with guards(jetstream, 1) as (guard,), retained_team(team, guard, store):
            yield team
    else:
        async with team:
            yield team


@contextmanager
def hold_receipt(relay: BrokerRelay, target: str) -> Iterator[None]:
    """Let the peer finish before the caller receives the delegation receipt."""
    publish = f"PUB {agent_subject(target)} ".encode()

    async def before(data: bytes) -> None:
        if publish in data:
            relay.before_request = None
            relay.hold_delivery = b"PONG"
            relay.release.clear()

    relay.before_request = before
    try:
        yield
    finally:
        relay.before_request = None
        relay.release.set()


async def wait_for_history(
    reader: Guard, ready: Callable[[tuple[Task, ...]], bool]
) -> None:
    while True:
        await reader.history.refresh()
        if ready(tuple(reader.history.tasks())):
            return


async def fill_history(stream: TaskStream) -> None:
    """Set the fixture limit at current usage so the next append must fail."""
    js = _jetstream(stream.connection, stream.timeout)
    info = await js.stream_info(stream.subjects.stream)
    await js.update_stream(info.config.evolve(max_bytes=info.state.bytes))


@asynccontextmanager
async def delayed_lookup(
    server: RunningServer, source: TaskStream, key: UUID
) -> AsyncIterator[History]:
    """Hold an in-flight read while a later confirmed write reaches the cache."""
    relay = BrokerRelay()
    async with (
        relay.forward(server.port) as port,
        connect(f"nats://{HOST}:{port}") as conn,
    ):
        history = History(TaskStream(conn, source.subjects, HUNG_TEST_GUARD))
        prior = await history.lookup(key)
        relay.hold_delivery = b"stream_info_response"
        relay.release.clear()
        async with asyncio.TaskGroup() as tasks:
            reading = tasks.create_task(history.lookup(key))
            try:
                await relay.held.wait()
                yield history
                async for message in source.read(
                    prior.sequence, await source.position(), key
                ):
                    history._apply(message)
            finally:
                relay.release.set()
        assert reading.result().task == history.cached(key)
