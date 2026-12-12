"""Confirm that a revoked password no longer authenticates.

A revoke counts only when the server refuses that password and a survivor
still connects. A dial that fails for any other reason is that failure, not
an unconfirmed reload.
"""

from __future__ import annotations

import logging

from agentmesh.broker.directory import Credential
from agentmesh.broker.server import RunningServer
from agentmesh.bus.client import connect
from agentmesh.bus.errors import ConnectionFailed

logger = logging.getLogger(__name__)

_AUTHORIZATION = "authorization violation"


class NotRevoked(Exception):
    """The retired password still authenticates."""


async def confirm_revoked(
    server: RunningServer,
    retired: Credential,
    survivor: Credential,
) -> None:
    """Return once `retired` is refused and `survivor` still connects."""
    await _refused(server, retired)
    await _still_serving(server, survivor)
    logger.info("Verified credential retirement")


async def _refused(server: RunningServer, retired: Credential) -> None:
    try:
        async with connect(
            server.url,
            user=retired.user,
            password=retired.password,
            reconnect=False,
            bounded_close=True,
        ):
            pass
    except ConnectionFailed as error:
        if _AUTHORIZATION not in str(error).lower():
            raise
        return
    raise NotRevoked(f"{retired.user} is still authenticated")


async def _still_serving(server: RunningServer, survivor: Credential) -> None:
    async with connect(
        server.url,
        user=survivor.user,
        password=survivor.password,
        inbox_prefix=survivor.inbox_prefix,
        reconnect=False,
        bounded_close=True,
    ) as connection:
        await connection.flush()
