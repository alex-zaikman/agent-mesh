"""A private TLS hub with two directional principals."""

from __future__ import annotations

import asyncio
import os
import re
import signal
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from ipaddress import ip_address
from pathlib import Path
from secrets import token_hex
from tempfile import NamedTemporaryFile
from time import time
from uuid import UUID, uuid4

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec

from tachles.broker.directory import RELOAD_CONFIRMED, RELOAD_REJECTED
from tachles.broker.leaf import principal
from tachles.broker.server import (
    HOST,
    RunningServer,
    configured_server,
    quoted,
    write_config,
)
from tachles.contract.approval import Verdict
from tachles.contract.remote import (
    Assignment,
    Evidence,
    Grant,
    Reply,
    ReplyReceipt,
    Request,
    Result,
    Wake,
)
from tachles.contract.subjects import agent_subject
from tachles.database.evidence import Address, Ledger
from tachles.spawner import Participant, SpawnContract, StartedRuntime, serve_worker
from tachles.spawner.remote import binding
from tachles.spawner.transport import RemoteLink, Session
from tachles.spawner.worker import Worker
from tests.toolkit.binary import NATS_SERVER
from tests.toolkit.chat import Participant as Actor
from tests.toolkit.chat import Workforce
from tests.toolkit.messages import a_sent, received
from tests.toolkit.ports import available_port
from tests.toolkit.servers import pinned

HOSTS = ("alpha", "beta")
BOTH = "both.conf"
SURVIVOR = "survivor.conf"
_ACTIVE = "active.conf"

# NATS treats an unrecognized hash as a literal password.
_BCRYPT = re.compile(
    r"\$2[aby]\$(?:0[4-9]|[12][0-9]|3[01])\$[./A-Za-z0-9]{21}[.Oeu][./A-Za-z0-9]{30}[.CGKOSWaeimquy26]"
)


def _users(*entries: str) -> str:
    return f"authorization {{ users:[{','.join(entries)}] }}"


def render(root: Path) -> None:
    """Stage private server includes without changing live access."""
    a, b = HOSTS
    first, second = ((root / f"{host}.bcrypt").read_text().strip() for host in HOSTS)
    if first == second or not all(
        _BCRYPT.fullmatch(value) for value in (first, second)
    ):
        raise ValueError("expected two distinct bcrypt verifiers")
    survivor = principal(b, a, second)
    for name, content in (
        (BOTH, _users(principal(a, b, first), survivor)),
        (SURVIVOR, _users(survivor)),
    ):
        with NamedTemporaryFile(mode="w", dir=root, delete_on_close=False) as staged:
            staged.write(content + "\n")
            staged.close()
            Path(staged.name).replace(root / name)


def _tls(ca: Path, key: Path) -> str:
    return f"tls {{cert_file:{quoted(str(ca))}, key_file:{quoted(str(key))}}}"


@asynccontextmanager
async def reloadable(root: Path) -> AsyncGenerator[RunningServer]:
    """Use the exact include the operator installs, on the pinned loopback server."""
    cert, key = certificate(root)
    render(root)
    tls = "debug: true\n" + _tls(cert, key)
    active = root / _ACTIVE
    (root / BOTH).replace(active)
    async with configured_server(pinned(), extra=(tls, active.read_text())) as server:
        # NATS resolves includes relative to the server config, even for absolute paths.
        relative = os.path.relpath(active, server.config_path.parent)
        write_config(
            server.config_path, server.port, None, (tls, f"include {quoted(relative)}")
        )
        yield server


async def reload_users(server: RunningServer, include: Path) -> bool:
    include.replace(include.with_name(_ACTIVE))
    mark = server.log.mark()
    os.kill(server.pid, signal.SIGHUP)
    line = await server.log.until(
        mark, (RELOAD_CONFIRMED, RELOAD_REJECTED), server.ready_timeout
    )
    assert line is not None
    return RELOAD_CONFIRMED in line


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
    tls = _tls(ca, key)
    port = available_port()
    users = []
    for host, peer in (HOSTS, HOSTS[::-1]):
        secret = token_hex(24)
        (root / host).write_text(secret)
        users.append(principal(host, peer, secret))
    extra = (
        tls,
        _users(*users),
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

        yield link(*HOSTS, modes[0]), link(*HOSTS[::-1], modes[1])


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
