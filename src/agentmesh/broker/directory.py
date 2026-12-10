"""Issue and revoke the NATS user for one spawn contract.

The directory writes the server's configuration and reloads it. A reload is
confirmed only when that signal's completion is observed and no earlier
signal is still unresolved. The directory cannot connect, so it does not say
whether a password works.
"""

from __future__ import annotations

import asyncio
import os
import secrets
import signal
from dataclasses import dataclass, replace

from agentmesh.broker.errors import (
    NotIssued,
    ReloadRejected,
    ServerStopped,
    Unconfirmed,
)
from agentmesh.broker.server import RunningServer, quoted, write_config
from agentmesh.contract.spawn import SpawnContract

_OPERATOR = "_operator"
_CONFIRMED = "Reloaded server configuration"
_REJECTED = "Failed to reload server configuration"
_INBOX = "_INBOX."
_PULL = "$JS.API.CONSUMER.MSG.NEXT."
_ACK = "$JS.ACK."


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
class _State:
    operator_password: str | None
    users: tuple[_Issued, ...]
    retired: tuple[tuple[str, tuple[str, ...]], ...]


class Directory:
    """The users of one running server, and the reloads that publish them."""

    def __init__(self, server: RunningServer) -> None:
        self._server = server
        self._lock = asyncio.Lock()
        self._intended = _State(None, (), ())
        self._known = _State(None, (), ())
        self._outstanding: int | None = None
        self._generation = 0

    def operator_credential(self) -> Credential:
        """Return the provisioning user, once an agent has been issued."""
        password = self._known.operator_password
        if password is None:
            raise NotIssued("no operator")
        return Credential(
            user=_OPERATOR,
            password=password,
            inbox_prefix=f"{_INBOX}{_OPERATOR}",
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

        A caller-supplied password that this name has already used is refused
        without a reload. A confirmed reload returns the credential. `Unconfirmed`
        carries the same credential when this call wrote the user and the server
        has not shown the result. `credential` returns it after either outcome.
        """
        async with self._lock:
            await self._settle(wait)
            if _retired(self._intended, contract.name, password):
                raise NotIssued(f"{contract.name} cannot reuse a password")
            if _find(self._intended, contract.name) is not None:
                raise NotIssued(f"{contract.name} is already issued")
            chosen = password if password is not None else secrets.token_urlsafe(32)
            self._generation += 1
            generation = self._generation
            operator = self._intended.operator_password or secrets.token_urlsafe(32)
            issued = _Issued(
                name=contract.name,
                password=chosen,
                generation=generation,
                contract=contract,
                pulls=(),
            )
            self._intended = replace(
                self._intended,
                operator_password=operator,
                users=(*self._intended.users, issued),
            )
            try:
                await self._publish(wait)
            except BaseException as error:
                credential = _credential(issued)
                if isinstance(error, Unconfirmed):
                    raise Unconfirmed(str(error), credential) from error
                raise
            return _credential(issued)

    def credential(self, name: str) -> Credential:
        """Return the user written for `name`, including one not yet confirmed."""
        issued = _find(self._intended, name)
        if issued is None:
            raise NotIssued(f"{name} is not current")
        return _credential(issued)

    async def revoke(
        self,
        credential: Credential,
        *,
        wait: float | None = None,
    ) -> None:
        """Remove `credential`'s user once this reload itself confirms."""
        async with self._lock:
            await self._settle(wait)
            issued = _find(self._intended, credential.user)
            if issued is None and _retired(
                self._intended, credential.user, credential.password
            ):
                return
            if issued is None or issued.password != credential.password:
                raise NotIssued(f"{credential.user} is not current")
            if issued.generation != credential.generation:
                raise NotIssued(f"{credential.user} was reissued")
            retired = _remember(self._intended.retired, issued.name, issued.password)
            self._intended = replace(
                self._intended,
                users=tuple(
                    user for user in self._intended.users if user.name != issued.name
                ),
                retired=retired,
            )
            await self._publish(wait)

    async def grant(
        self,
        credential: Credential,
        stream: str,
        consumer: str,
        *,
        wait: float | None = None,
    ) -> None:
        """Allow `credential` to pull `consumer` once this reload confirms."""
        async with self._lock:
            await self._settle(wait)
            issued = _current(self._intended, credential)
            key = (stream, consumer)
            if key in issued.pulls:
                return
            updated = replace(issued, pulls=(*issued.pulls, key))
            self._intended = _replace_user(self._intended, updated)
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
        async with self._lock:
            await self._settle(wait)
            key = (stream, consumer)
            updated = tuple(
                replace(user, pulls=tuple(pull for pull in user.pulls if pull != key))
                if user.name in users
                else user
                for user in self._intended.users
            )
            self._intended = replace(self._intended, users=updated)
            await self._publish(wait)

    async def _settle(self, wait: float | None) -> None:
        """Wait out a signal that already timed out, without adopting it."""
        if self._outstanding is None:
            return
        start = self._outstanding
        try:
            await self._await(start, wait)
        except Unconfirmed:
            self._outstanding = start
            raise
        except ReloadRejected:
            self._outstanding = None
            self._intended = self._known
            raise
        else:
            self._outstanding = None
            self._known = self._intended

    async def _publish(self, wait: float | None) -> None:
        previous = self._known
        written = self._intended
        try:
            _render(self._server, written)
        except BaseException:
            self._intended = previous
            raise
        start = self._server.log.mark()
        try:
            os.kill(self._server.pid, signal.SIGHUP)
        except ProcessLookupError as error:
            self._intended = previous
            raise ServerStopped("server is gone") from error
        try:
            await self._await(start, wait)
        except ReloadRejected:
            self._intended = previous
            raise
        except BaseException:
            self._outstanding = start
            self._intended = written
            self._known = previous
            raise
        self._known = written
        self._intended = written

    async def _await(self, start: int, wait: float | None) -> None:
        bound = self._server.ready_timeout if wait is None else wait
        try:
            line = await self._server.log.until(start, (_CONFIRMED, _REJECTED), bound)
        except TimeoutError as error:
            raise Unconfirmed("reload was not confirmed") from error
        if line is None:
            raise ServerStopped("server closed its output")
        if _REJECTED in line:
            raise ReloadRejected(line)


def _credential(issued: _Issued) -> Credential:
    return Credential(
        user=issued.name,
        password=issued.password,
        inbox_prefix=f"{_INBOX}{issued.name}",
        generation=issued.generation,
        contract=issued.contract,
    )


def _find(state: _State, name: str) -> _Issued | None:
    for user in state.users:
        if user.name == name:
            return user
    return None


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
    for retired_name, passwords in state.retired:
        if retired_name == name and password in passwords:
            return True
    return False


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
    lines: list[str] = []
    if state.operator_password is not None or state.users:
        lines.append("authorization {")
        lines.append("  users: [")
        if state.operator_password is not None:
            lines.extend(_operator(state.operator_password))
        for user in state.users:
            lines.extend(_agent(user))
        lines.append("  ]")
        lines.append("}")
    write_config(server.config_path, server.port, server.store_dir, tuple(lines))


def _operator(password: str) -> list[str]:
    publish = [
        "$JS.API.STREAM.CREATE.*",
        "$JS.API.CONSUMER.CREATE.*.>",
        "$JS.API.CONSUMER.INFO.*.*",
        "$JS.API.CONSUMER.DELETE.*.*",
    ]
    subscribe = [f"{_INBOX}{_OPERATOR}.>"]
    return _user(_OPERATOR, password, publish, [], subscribe, [])


def _agent(issued: _Issued) -> list[str]:
    publish = list(issued.contract.publish_subjects)
    for stream, consumer in issued.pulls:
        publish.append(f"{_PULL}{stream}.{consumer}")
        publish.append(f"{_ACK}{stream}.{consumer}.>")
    publish_deny = [">"] if not publish else []
    allow: list[str] = []
    deny: list[str] = []
    for subscription in issued.contract.subscriptions:
        if subscription.queue_group is None:
            allow.append(subscription.subject)
            deny.append(f"{subscription.subject} >")
        else:
            allow.append(f"{subscription.subject} {subscription.queue_group}")
    allow.append(f"{_INBOX}{issued.name}.>")
    return _user(
        issued.name,
        issued.password,
        publish,
        publish_deny,
        allow,
        deny,
    )


def _user(
    name: str,
    password: str,
    publish_allow: list[str],
    publish_deny: list[str],
    subscribe_allow: list[str],
    subscribe_deny: list[str],
) -> list[str]:
    lines = [
        "    {",
        f"      user: {quoted(name)}",
        f"      password: {quoted(password)}",
        "      permissions {",
    ]
    lines.extend(_direction("publish", publish_allow, publish_deny))
    lines.extend(_direction("subscribe", subscribe_allow, subscribe_deny))
    lines.append("      }")
    lines.append("    }")
    return lines


def _direction(kind: str, allow: list[str], deny: list[str]) -> list[str]:
    lines = [f"        {kind} {{"]
    if allow:
        lines.append(f"          allow: [{', '.join(quoted(item) for item in allow)}]")
    if deny:
        lines.append(f"          deny: [{', '.join(quoted(item) for item in deny)}]")
    lines.append("        }")
    return lines
