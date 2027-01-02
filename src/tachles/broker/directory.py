"""Issue and revoke the NATS user for one spawn contract.

The directory writes the server's configuration and reloads it. One watch
follows that reload until the server answers, and it keeps running when the
caller stops waiting. A reload is confirmed only when that watch has seen the
server finish it. The directory cannot connect, so it does not say whether a
password works.
"""

from __future__ import annotations

import asyncio
import logging
import os
import secrets
import signal
from collections.abc import AsyncGenerator, Iterator
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, replace

from tachles.broker.errors import (
    NotIssued,
    ReloadRejected,
    ServerStopped,
    Unconfirmed,
)
from tachles.broker.server import RunningServer, quoted, write_config
from tachles.contract.spawn import SpawnContract
from tachles.contract.storage import Bucket
from tachles.contract.subjects import CONSUMER_ADVISORIES, MESH_STREAM, TaskSubjects
from tachles.proc.tasks import retrieve_failure

logger = logging.getLogger(__name__)

_OPERATOR = "_operator"
RELOAD_CONFIRMED = "Reloaded server configuration"
RELOAD_REJECTED = "Failed to reload server configuration"
_INBOX = "_INBOX."
_PULL = "$JS.API.CONSUMER.MSG.NEXT."
_ACK = "$JS.ACK."
_OPERATOR_PUBLISH = (
    "$JS.API.STREAM.CREATE.*",
    f"$JS.API.STREAM.INFO.{MESH_STREAM}",
    f"$JS.API.STREAM.UPDATE.{MESH_STREAM}",
    "$JS.API.CONSUMER.CREATE.*.>",
    "$JS.API.CONSUMER.INFO.*.*",
    "$JS.API.CONSUMER.DELETE.*.*",
)


@dataclass(frozen=True)
class Credential:
    """One NATS user the server can authenticate."""

    user: str
    password: str
    inbox_prefix: str
    generation: int
    contract: SpawnContract | None = None


@dataclass(frozen=True)
class _Issued:
    name: str
    password: str
    generation: int
    contract: SpawnContract
    pulls: tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class Adapter:
    bucket: Bucket
    credential: Credential


@dataclass(frozen=True)
class _State:
    operator_password: str | None
    users: tuple[_Issued, ...]
    retired: tuple[tuple[str, tuple[str, ...]], ...]
    adapters: tuple[Adapter, ...] = ()


@dataclass
class _Flight:
    """A written file and the watch that waits for the server to load it."""

    previous: _State
    written: _State
    watched: asyncio.Task[None]
    deadline: float = float("inf")


class Directory:
    """The users of one running server, and the reloads that publish them."""

    def __init__(self, server: RunningServer, initial: _State | None = None) -> None:
        self._server = server
        self._lock = asyncio.Lock()
        self._intended = initial or _State(None, (), ())
        self._known = self._intended
        self._flight: _Flight | None = None
        self._generation = 0

    def consumer_pairs(self) -> frozenset[tuple[str, str]]:
        """Project confirmed pull grants without exposing user credentials."""
        return frozenset(pair for user in self._known.users for pair in user.pulls)

    def operator_credential(self) -> Credential:
        """Return the provisioning user, once a reload has confirmed one."""
        password = self._known.operator_password
        if password is None:
            raise NotIssued("no operator")
        return Credential(
            user=_OPERATOR,
            password=password,
            inbox_prefix=_inbox(_OPERATOR),
            generation=0,
        )

    async def issue(
        self,
        contract: SpawnContract,
        password: str | None = None,
        *,
        wait: float | None = None,
    ) -> Credential:
        """Install `contract` as a user and return its credential.

        A password this name already used is refused without a reload. A
        confirmed reload returns the credential. `Unconfirmed` carries it when
        this call wrote the user and the server has not shown the result.
        `credential` returns it after either outcome.
        """
        async with self.stable(wait):
            self._refuse_reused_password(contract.name, password)
            self._refuse_duplicate(contract.name)
            issued = self._install(contract, password)
            return await self._confirm(issued, wait)

    def credential(self, name: str) -> Credential:
        """Return the user written for `name`, including one not yet confirmed."""
        issued = _find(self._intended, name)
        if issued is None:
            raise NotIssued(f"{name} is not current")
        return _credential(issued)

    def holders(self, stream: str, consumer: str) -> tuple[str, ...]:
        """Return the users whose written file includes this pull.

        A pull whose reload has not confirmed yet is included. The written
        file is the list, so a caller who stopped waiting is still withdrawn
        with the others.
        """
        key = (stream, consumer)
        return tuple(user.name for user in self._intended.users if key in user.pulls)

    def pending(self) -> bool:
        """Report whether a written file is still waiting to be adopted."""
        return self._flight is not None

    async def revoke(
        self,
        credential: Credential,
        *,
        wait: float | None = None,
    ) -> None:
        """Remove `credential`'s user once this reload itself confirms.

        A retry after the user is already retired, with that same password,
        has nothing left to publish.
        """
        async with self.stable(wait):
            if self._already_retired(credential):
                return
            self._retire(self._require_same_issuance(credential))
            await self._publish(wait)

    async def grant(
        self,
        credential: Credential,
        stream: str,
        consumer: str,
        *,
        wait: float | None = None,
    ) -> None:
        """Allow `credential` to pull `consumer` once this reload confirms.

        A pull that is already on the written file is left as it is.
        """
        async with self.stable(wait):
            issued = _current(self._intended, credential)
            if (stream, consumer) in issued.pulls:
                return
            self._allow_pull(issued, stream, consumer)
            await self._publish(wait)

    async def withdraw(
        self,
        users: tuple[str, ...],
        stream: str,
        consumer: str,
        *,
        wait: float | None = None,
    ) -> None:
        """Remove every listed user's pull of `consumer`."""
        async with self.stable(wait):
            self._drop_pull(users, stream, consumer)
            await self._publish(wait)

    @asynccontextmanager
    async def stable(self, wait: float | None = None) -> AsyncGenerator[None]:
        """Exclude other reloads during one edit or verification of the current credentials."""
        async with self._lock:
            # The rejected edit belongs to the caller that published it.
            with suppress(ReloadRejected):
                await self._settle(wait)
            yield

    def _refuse_reused_password(self, name: str, password: str | None) -> None:
        if _retired(self._intended, name, password):
            raise NotIssued(f"{name} cannot reuse a password")

    def _refuse_duplicate(self, name: str) -> None:
        if _find(self._intended, name) is not None:
            raise NotIssued(f"{name} is already issued")

    def _install(self, contract: SpawnContract, password: str | None) -> _Issued:
        chosen = password if password is not None else secrets.token_urlsafe(32)
        self._generation += 1
        operator = self._intended.operator_password or secrets.token_urlsafe(32)
        issued = _Issued(
            name=contract.name,
            password=chosen,
            generation=self._generation,
            contract=contract,
            pulls=(),
        )
        self._intended = replace(
            self._intended,
            operator_password=operator,
            users=(*self._intended.users, issued),
        )
        return issued

    async def _confirm(self, issued: _Issued, wait: float | None) -> Credential:
        credential = _credential(issued)
        try:
            await self._publish(wait)
        except Unconfirmed as error:
            raise Unconfirmed(str(error), credential) from error
        return credential

    def _already_retired(self, credential: Credential) -> bool:
        return _find(self._intended, credential.user) is None and _retired(
            self._intended, credential.user, credential.password
        )

    def _require_same_issuance(self, credential: Credential) -> _Issued:
        issued = _find(self._intended, credential.user)
        if issued is None or issued.password != credential.password:
            raise NotIssued(f"{credential.user} is not current")
        if issued.generation != credential.generation:
            raise NotIssued(f"{credential.user} was reissued")
        return issued

    def _retire(self, issued: _Issued) -> None:
        self._intended = replace(
            self._intended,
            users=tuple(user for user in self._intended.users if user is not issued),
            retired=_remember(self._intended.retired, issued.name, issued.password),
        )

    def _allow_pull(self, issued: _Issued, stream: str, consumer: str) -> None:
        updated = replace(issued, pulls=(*issued.pulls, (stream, consumer)))
        self._intended = _replace_user(self._intended, updated)

    def _drop_pull(self, users: tuple[str, ...], stream: str, consumer: str) -> None:
        key = (stream, consumer)
        self._intended = replace(
            self._intended,
            users=tuple(
                replace(user, pulls=tuple(pull for pull in user.pulls if pull != key))
                if user.name in users
                else user
                for user in self._intended.users
            ),
        )

    async def settle(self) -> None:
        """Collect one pending reload before modifying credentials again."""
        async with self._lock:
            await self._settle(None)

    async def _settle(self, wait: float | None) -> None:
        """Wait out a reload this caller did not start.

        The watch keeps running either way. Confirmation adopts the written
        file. A rejection returns to the last confirmed file.
        """
        await self._join(wait)

    async def _publish(self, wait: float | None) -> None:
        previous = self._known
        written = self._intended
        self._write(previous, written)
        start = self._signal(previous)
        watched = asyncio.create_task(self._watch(start))
        watched.add_done_callback(retrieve_failure)
        self._flight = _Flight(
            previous,
            written,
            watched,
            asyncio.get_running_loop().time() + self._server.ready_timeout,
        )
        await self._join(wait)

    def _write(self, previous: _State, written: _State) -> None:
        try:
            _render(self._server, written)
        except BaseException:
            self._intended = previous
            raise

    def _signal(self, previous: _State) -> int:
        start = self._server.log.mark()
        try:
            os.kill(self._server.pid, signal.SIGHUP)
        except ProcessLookupError as error:
            self._intended = previous
            raise ServerStopped("server is gone") from error
        return start

    async def _watch(self, start: int) -> None:
        """Follow one reload until the server answers or closes its output."""
        while True:
            try:
                line = await self._server.log.until(
                    start,
                    (RELOAD_CONFIRMED, RELOAD_REJECTED),
                    self._server.ready_timeout,
                )
            except TimeoutError:
                continue
            if line is None:
                logger.warning(
                    "Broker credential reload could not settle before server exit"
                )
                raise ServerStopped("server closed its output")
            if RELOAD_REJECTED in line:
                logger.warning("Broker credential reload rejected")
                raise ReloadRejected(line)
            logger.info("Broker credential reload confirmed")
            return

    async def _join(self, wait: float | None) -> None:
        flight = self._flight
        if flight is None:
            return
        bound = self._server.ready_timeout if wait is None else wait
        bound = min(bound, max(0, flight.deadline - asyncio.get_running_loop().time()))
        try:
            await asyncio.wait_for(asyncio.shield(flight.watched), bound)
        except ReloadRejected, ServerStopped:
            pass
        except TimeoutError as error:
            # The watch can finish in the same turn the deadline cancels
            # this wait. A timeout must not hide a reload the server finished.
            if not flight.watched.done():
                raise Unconfirmed("reload was not confirmed") from error
        self._land(flight)

    def _land(self, flight: _Flight) -> None:
        try:
            flight.watched.result()
        except ReloadRejected, ServerStopped:
            self._flight = None
            self._intended = flight.previous
            raise
        self._flight = None
        self._known = flight.written
        self._intended = flight.written


def _inbox(name: str) -> str:
    """Return the reply prefix reserved for `name`."""
    return f"{_INBOX}{name}"


def _credential(issued: _Issued) -> Credential:
    return Credential(
        user=issued.name,
        password=issued.password,
        inbox_prefix=_inbox(issued.name),
        generation=issued.generation,
        contract=issued.contract,
    )


def _find(state: _State, name: str) -> _Issued | None:
    return next((user for user in state.users if user.name == name), None)


def _current(state: _State, credential: Credential) -> _Issued:
    issued = _find(state, credential.user)
    if (
        issued is None
        or issued.password != credential.password
        or issued.generation != credential.generation
        or credential.contract != issued.contract
    ):
        raise NotIssued(f"{credential.user} is not current")
    return issued


def _retired(state: _State, name: str, password: str | None) -> bool:
    if password is None:
        return False
    return any(
        retired_name == name and password in passwords
        for retired_name, passwords in state.retired
    )


def _remember(
    retired: tuple[tuple[str, tuple[str, ...]], ...], name: str, password: str
) -> tuple[tuple[str, tuple[str, ...]], ...]:
    kept = tuple(item for item in retired if item[0] != name)
    previous = next((item[1] for item in retired if item[0] == name), ())
    return (*kept, (name, (*previous, password)))


def _replace_user(state: _State, issued: _Issued) -> _State:
    return replace(
        state,
        users=tuple(
            issued if user.name == issued.name else user for user in state.users
        ),
    )


def _render(server: RunningServer, state: _State) -> None:
    write_config(
        server.config_path,
        server.port,
        server.store_dir,
        tuple(_authorization(state)),
    )


def initial_users(buckets: tuple[Bucket, ...]) -> _State:
    users = []
    for bucket in buckets:
        name = "_" + bucket.physical
        users.append(
            Adapter(
                bucket, Credential(name, secrets.token_urlsafe(32), _inbox(name), 0)
            )
        )
    return _State(secrets.token_urlsafe(32), (), (), tuple(users))


def authorization(state: _State) -> tuple[str, ...]:
    return tuple(_authorization(state))


def task_authorization(
    subjects: TaskSubjects, operator: Credential, guards: tuple[Credential, ...]
) -> tuple[str, ...]:
    """Limit trusted guards to inspecting and appending on this generation."""
    access = (
        subjects.pattern,
        f"$JS.API.STREAM.INFO.{subjects.stream}",
        f"$JS.API.STREAM.MSG.GET.{subjects.stream}",
    )
    admin = (
        *access,
        subjects.marker,
        f"$JS.API.STREAM.CREATE.{subjects.stream}",
        f"$JS.API.STREAM.UPDATE.{subjects.stream}",
    )
    users = list(
        _user(
            operator.user,
            operator.password,
            admin,
            (),
            (f"{operator.inbox_prefix}.>",),
            (),
        )
    )
    for guard in guards:
        users.extend(
            _user(
                guard.user, guard.password, access, (), (f"{guard.inbox_prefix}.>",), ()
            )
        )
    return _authorization_block(users)


def _authorization_block(users: Iterator[str] | list[str]) -> tuple[str, ...]:
    return ("authorization {", "  users: [", *users, "  ]", "}")


def _authorization(state: _State) -> Iterator[str]:
    if state.operator_password is None and not state.users:
        return
    users: list[str] = []
    if state.operator_password is not None:
        users.extend(_operator(state.operator_password, state.adapters))
    for adapter in state.adapters:
        c = adapter.credential
        users.extend(
            _user(
                c.user,
                c.password,
                adapter.bucket.permissions(),
                (),
                (f"{c.inbox_prefix}.>",),
                (),
            )
        )
    for user in state.users:
        users.extend(_agent(user))
    yield from _authorization_block(users)


def _operator(password: str, adapters: tuple[Adapter, ...]) -> Iterator[str]:
    yield from _user(
        _OPERATOR,
        password,
        (
            *_OPERATOR_PUBLISH,
            *(f"$JS.API.STREAM.INFO.{a.bucket.stream}" for a in adapters),
        ),
        (),
        (f"{_inbox(_OPERATOR)}.>", *CONSUMER_ADVISORIES),
        (),
    )


def _agent(issued: _Issued) -> Iterator[str]:
    publish = (
        *issued.contract.publish_subjects,
        *(
            subject
            for stream, consumer in issued.pulls
            for subject in (
                f"{_PULL}{stream}.{consumer}",
                f"{_ACK}{stream}.{consumer}.>",
            )
        ),
    )
    subscribe_allow: list[str] = []
    subscribe_deny: list[str] = []
    for subscription in issued.contract.subscriptions:
        if subscription.queue_group is None:
            subscribe_allow.append(subscription.subject)
            subscribe_deny.append(f"{subscription.subject} >")
        else:
            subscribe_allow.append(f"{subscription.subject} {subscription.queue_group}")
    subscribe_allow.append(f"{_inbox(issued.name)}.>")
    yield from _user(
        issued.name,
        issued.password,
        publish,
        (">",) if not publish else (),
        tuple(subscribe_allow),
        tuple(subscribe_deny),
    )


def _user(
    name: str,
    password: str,
    publish_allow: tuple[str, ...],
    publish_deny: tuple[str, ...],
    subscribe_allow: tuple[str, ...],
    subscribe_deny: tuple[str, ...],
) -> Iterator[str]:
    yield "    {"
    yield f"      user: {quoted(name)}"
    yield f"      password: {quoted(password)}"
    yield "      permissions {"
    yield from _direction("publish", publish_allow, publish_deny)
    yield from _direction("subscribe", subscribe_allow, subscribe_deny)
    yield "      }"
    yield "    }"


def _direction(
    kind: str, allow: tuple[str, ...], deny: tuple[str, ...]
) -> Iterator[str]:
    yield f"        {kind} {{"
    if allow:
        yield f"          allow: [{', '.join(quoted(item) for item in allow)}]"
    if deny:
        yield f"          deny: [{', '.join(quoted(item) for item in deny)}]"
    yield "        }"
