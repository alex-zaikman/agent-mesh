"""Authorize a durable pull, and replace the consumer every worker shares.

A grant belongs to one issuance and one consumer incarnation. The consumer
is unavailable for new grants from the moment replacement starts until a
check has read the replacement. Revocation is an authorization refusal from
the server, not a failed dial.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

from agentmesh.broker.directory import Credential, Directory
from agentmesh.broker.errors import NotIssued, Unconfirmed
from agentmesh.broker.server import RunningServer
from agentmesh.bus.client import Connection, connect
from agentmesh.bus.consumers import add_consumer, consumer_view, delete_consumer
from agentmesh.bus.errors import ConnectionFailed
from agentmesh.contract.spawn import Subscription

_AUTHORIZATION = "authorization violation"
_EXPLICIT = "explicit"
_INVALID = set(" \t\r\n\f.*>\\/")


class NotGranted(NotIssued):
    """A pull this issuance cannot be given."""


async def confirm_revoked(
    server: RunningServer,
    retired: Credential,
    survivor: Credential,
) -> None:
    """Report `retired` stopped only when the server refuses that password."""
    try:
        async with connect(
            server.url,
            user=retired.user,
            password=retired.password,
            reconnect=False,
        ):
            pass
    except ConnectionFailed as error:
        if _AUTHORIZATION not in str(error).lower():
            raise Unconfirmed(str(error)) from error
    else:
        raise Unconfirmed(f"{retired.user} is still authenticated")
    try:
        async with connect(
            server.url,
            user=survivor.user,
            password=survivor.password,
            inbox_prefix=survivor.inbox_prefix,
            reconnect=False,
        ) as connection:
            await connection.flush()
    except ConnectionFailed as error:
        raise Unconfirmed(str(error)) from error


class Pulls:
    """The grants on one server's durable consumers."""

    def __init__(self, directory: Directory) -> None:
        self._directory = directory
        self._incarnation: dict[tuple[str, str], int] = {}
        self._unavailable: set[tuple[str, str]] = set()
        self._withdrawn: set[tuple[str, str]] = set()
        self._holders: dict[tuple[str, str], set[str]] = {}
        self._lock = asyncio.Lock()

    def _hold(self, key: tuple[str, str], user: str) -> None:
        self._holders.setdefault(key, set()).add(user)

    async def authorize(
        self,
        operator: Connection,
        credential: Credential,
        subscription: Subscription,
        stream: str,
        consumer: str,
        *,
        timeout: float,
        wait: float | None = None,
        after_read: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        """Grant `credential` the pull when the live consumer is `subscription`.

        `after_read` runs after the consumer is read and before the grant is
        installed, which is when replacement can move the incarnation.
        """
        key = (stream, consumer)
        _owned(credential, subscription)
        _asset(stream)
        _asset(consumer)
        if subscription.queue_group not in (None, consumer):
            raise NotGranted("consumer is not the queue group")
        if key in self._unavailable:
            raise NotGranted("consumer is being replaced")
        seen = self._incarnation.get(key, 0)
        view = await consumer_view(operator, stream, consumer, timeout=timeout)
        if after_read is not None:
            await after_read()
        async with self._lock:
            if key in self._unavailable or self._incarnation.get(key, 0) != seen:
                raise NotGranted("consumer changed during the check")
            filters = set(view.filters)
            if (
                view.durable != consumer
                or view.ack_policy != _EXPLICIT
                or view.deliver_subject
                or filters != {subscription.subject}
            ):
                raise NotGranted("consumer is not this durable pull")
            try:
                await self._directory.grant(credential, stream, consumer, wait=wait)
            except NotIssued:
                raise
            except BaseException:
                self._hold(key, credential.user)
                raise
            self._hold(key, credential.user)

    async def begin(
        self,
        stream: str,
        consumer: str,
        *,
        wait: float | None = None,
    ) -> None:
        """Make `consumer` unavailable and withdraw every grant on it."""
        key = (stream, consumer)
        async with self._lock:
            self._unavailable.add(key)
            self._withdrawn.discard(key)
            self._incarnation[key] = self._incarnation.get(key, 0) + 1
            holders = tuple(self._holders.get(key, ()))
            await self._directory.withdraw(holders, stream, consumer, wait=wait)
            self._withdrawn.add(key)

    async def finish(
        self,
        operator: Connection,
        stream: str,
        consumer: str,
        filter_subject: str,
        *,
        timeout: float,
    ) -> None:
        """Replace the consumer, then allow checks to read it."""
        key = (stream, consumer)
        async with self._lock:
            if key not in self._withdrawn:
                raise NotGranted("withdrawal has not confirmed")
            await delete_consumer(operator, stream, consumer, timeout=timeout)
            await add_consumer(
                operator, stream, consumer, filter_subject, timeout=timeout
            )
            self._holders[key] = set()
            self._unavailable.discard(key)
            self._withdrawn.discard(key)


def _owned(credential: Credential, subscription: Subscription) -> None:
    contract = credential.contract
    if contract is None or credential.user != contract.name:
        raise NotGranted("credential has no contract")
    owned = any(
        item.subject == subscription.subject
        and item.queue_group == subscription.queue_group
        and item.durable == subscription.durable
        for item in contract.subscriptions
    )
    if not subscription.durable or not owned:
        raise NotGranted("subscription is not on this issuance")


def _asset(name: str) -> None:
    if not name or any(character in _INVALID for character in name):
        raise NotGranted(f"invalid name {name!r}")
