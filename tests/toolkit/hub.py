"""A private TLS hub with two directional principals."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from ipaddress import ip_address
from pathlib import Path
from secrets import token_hex
from time import time
from uuid import UUID, uuid4

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec

from agentmesh.broker.leaf import principal
from agentmesh.broker.server import HOST, configured_server, quoted
from agentmesh.contract.approval import Verdict
from agentmesh.contract.remote import (
    Assignment,
    Evidence,
    Grant,
    Reply,
    ReplyReceipt,
    Request,
    Result,
    Wake,
)
from agentmesh.contract.subjects import agent_subject
from agentmesh.database.evidence import Address, Ledger
from agentmesh.spawner import Participant, SpawnContract, StartedRuntime, serve_worker
from agentmesh.spawner.remote import binding
from agentmesh.spawner.transport import RemoteLink, Session
from agentmesh.spawner.worker import Worker
from tests.toolkit.binary import NATS_SERVER
from tests.toolkit.chat import Participant as Actor
from tests.toolkit.chat import Workforce
from tests.toolkit.messages import a_sent, received
from tests.toolkit.ports import available_port
from tests.toolkit.servers import pinned


def certificate(root: Path) -> tuple[Path, Path]:
    ca, key = root / "hub.pem", root / "hub.key"
    private = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, HOST)])
    now = datetime.now(UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(private.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(
            x509.SubjectAlternativeName([x509.IPAddress(ip_address(HOST))]),
            critical=False,
        )
        .sign(private, hashes.SHA256())
    )
    ca.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key.write_bytes(
        private.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    return ca, key


@asynccontextmanager
async def hub(
    root: Path, modes: tuple[bool, bool] = (False, False)
) -> AsyncGenerator[tuple[RemoteLink, RemoteLink]]:
    ca, key = certificate(root)
    tls = f"tls {{cert_file:{quoted(str(ca))}, key_file:{quoted(str(key))}}}"
    port = available_port()
    users = []
    hosts = ("alpha", "beta")
    for host, peer in (hosts, hosts[::-1]):
        secret = token_hex(24)
        (root / host).write_text(secret)
        users.append(principal(host, peer, secret))
    extra = (
        tls,
        f"authorization {{ users:[{','.join(users)}] }}",
        f'leafnodes {{no_advertise:true, listen:"{HOST}:{port}", {tls}}}',
    )
    async with configured_server(pinned(), extra=extra) as server:

        def link(host: str, peer: str, use_leaf: bool) -> RemoteLink:
            return RemoteLink(
                host=host,
                peer=peer,
                hub=f"{HOST}:{port if use_leaf else server.port}",
                ca=ca,
                password_file=root / host,
                leaf_binary=NATS_SERVER if use_leaf else None,
                state_dir=root / (host + "-state"),
            )

        yield link(*hosts, modes[0]), link(*hosts[::-1], modes[1])


PEER = Participant(name="peer", display_name="Peer", purpose="Review")
ROUTE = SpawnContract("peer", ["manager"])


@asynccontextmanager
async def remote_team(
    root: Path, *, turns: int = 32, modes: tuple[bool, bool] = (False, False)
) -> AsyncGenerator[Workforce]:
    team = Workforce(root, turns=turns)
    worker = team.staff["peer"]
    worker.release.clear()
    async with (
        asyncio.timeout(25),
        hub(root, modes) as (a, b),
        asyncio.TaskGroup() as services,
        team.configured(team.chat, "owner", local=False) as host,
    ):
        services.create_task(serve_worker(b, "owner", ROUTE, worker.start))
        await host.team.attach_remote(a, "owner", PEER, ROUTE)
        async with asyncio.TaskGroup() as jobs:
            jobs.create_task(host.run())
            try:
                yield team
            finally:
                team.chat.incoming.put_nowait(None)


async def interrupted(a: RemoteLink, b: RemoteLink) -> tuple[Ledger, Ledger, Evidence]:
    route = binding("owner", ROUTE)
    owner = Ledger(a.state_dir, a.host, a.peer, route)
    worker = Ledger(b.state_dir, b.host, b.peer, route)
    identity = Evidence(
        session=uuid4(),
        worker=uuid4(),
        operation=uuid4(),
        assignment=Assignment(
            proxy=uuid4(), task=uuid4(), branch=uuid4(), message=uuid4(), attempt=1
        ),
    )
    await owner.purge()
    await worker.purge()
    expires = time() + 300
    await owner.claim(
        identity,
        expires,
        Verdict.APPROVED,
        True,
        "digest",
        Address("owner", "local", "old", "card"),
    )
    await worker.claim(identity, expires, Verdict.APPROVED, True, "digest")
    return owner, worker, identity


async def previous_workspace(owner: Ledger, original: Evidence, count: int) -> None:
    expires = time() + 120
    for index in range(count):
        await owner.claim(
            original.model_copy(update={"session": UUID(int=index)}),
            expires,
            Verdict.APPROVED,
            True,
            "digest",
            Address("owner", "previous", "unrelated", "card"),
        )


def assignment(text: str) -> Wake:
    wake = received(
        sender=ROUTE.can_talk_to[0], target=agent_subject(ROUTE.name), payload=text
    )
    return Wake(assignment=Assignment.for_wake(uuid4(), wake), wake=wake)


class WorkerGate:
    """Hold the previous runtime open and inject an unconfirmed reply receipt."""

    def __init__(self) -> None:
        self.actor = Actor()
        self.actor.release.clear()
        self.closing = asyncio.Event()
        self.release = asyncio.Event()
        self.refused = asyncio.Event()
        self.seconds = 15
        self.before_grant: Callable[[], None] | None = None

    @asynccontextmanager
    async def start(self, path: Path) -> AsyncGenerator[StartedRuntime]:
        async with self.actor.start(path) as started:
            try:
                yield started
            finally:
                self.closing.set()
                await self.release.wait()

    async def owner(self, request: Request) -> Result:
        if isinstance(request, Grant):
            if self.before_grant:
                self.before_grant()
            return Result(ok=True, seconds=self.seconds)
        if isinstance(request, Reply):
            send = request.send
            return Result(
                ok=True,
                sent=a_sent(
                    id=send.id,
                    correlation_id=send.correlation_id,
                    operation_id=send.operation_id,
                ),
            )
        if isinstance(request, ReplyReceipt):
            self.refused.set()
            return Result(ok=False)
        raise AssertionError(request)


@asynccontextmanager
async def controlled_worker(
    root: Path,
) -> AsyncGenerator[tuple[Worker, Actor, WorkerGate]]:
    gate = WorkerGate()
    route = binding("owner", ROUTE)
    async with asyncio.timeout(18), hub(root) as (a, b), asyncio.TaskGroup() as group:
        worker = Worker(replace(b, state_dir=None), route, gate.start)
        owner = Session(a, route, gate.owner)

        async def serve() -> None:
            async with worker.session.open(worker=True):
                await worker.session.closed.wait()

        group.create_task(serve())
        async with owner.open():
            await worker.session.ready.wait()
            try:
                yield worker, gate.actor, gate
            finally:
                gate.release.set()
