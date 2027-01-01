"""Qualify two host logins on a separately operated TLS broker."""

from __future__ import annotations

import argparse
import asyncio
import logging
import ssl
import sys
import tomllib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, closing
from dataclasses import dataclass, field
from importlib.metadata import version
from pathlib import Path
from secrets import token_hex
from uuid import uuid4

from tachles.bus.client import Connection, ConnectionState, Subscription, connect
from tachles.bus.errors import ConnectionClosed
from tachles.contract.subjects import relay_subject
from tachles.spawner.revocation import confirm_refused
from tachles.spawner.transport import direct_endpoint
from tests.toolkit.hub import HOSTS, render

READY = "B subscribed. Start A."
CHOICE = "A received the echo. Enter exit or stay."
EXITED = "After A exits, press Enter."
RESTART = "B still connected. Restart A."
ROTATE = "Rotate A now."
ROTATED = "After rotation and old login refusal, press Enter."
REPLACED = "B still connected. Resume A with the new password file."
RESUME = "Old login refused. When B is ready, press Enter."
REVOKE = "Revoke A now."
REVOKED = "After revocation and login refusal, press Enter."
REMOVED = "Revoked login refused."
CONTINUITY = "Original B connection and fresh B login both responded."


@dataclass(frozen=True)
class Host:
    name: str
    hub: str
    ca: Path
    password_file: Path

    def endpoint(self) -> tuple[str, str, ssl.SSLContext]:
        return direct_endpoint(self.hub, self.ca, self.password_file)


@dataclass
class Probe:
    connection: Connection
    incoming: Subscription
    send: str
    receive: str
    retiring: bool = False
    lost: asyncio.Event = field(default_factory=asyncio.Event)

    async def forbidden(self) -> None:
        """Generate two violations for the operator to match in the broker log."""
        await self.connection.publish(self.receive, b"denied")
        await self.connection.subscribe(self.send)
        await self.connection.flush()

    async def exchange(self) -> None:
        await self.forbidden()
        nonce = uuid4().bytes
        await self.connection.publish(self.send, nonce)
        if (await self.incoming.next(None)).payload != nonce:
            raise ValueError("unexpected echo")

    async def echo(self) -> None:
        await self.forbidden()
        message = await self.incoming.next(None)
        await self.connection.publish(self.send, message.payload)
        await self.connection.flush()


@asynccontextmanager
async def online(host: Host, peer: str) -> AsyncIterator[Probe]:
    url, password, tls = host.endpoint()
    owner = asyncio.current_task()
    assert owner is not None

    probe: Probe | None = None

    async def disconnected(state: ConnectionState) -> None:
        if probe is not None and probe.retiring and state == ConnectionState.CLOSED:
            probe.lost.set()
        else:
            owner.cancel()

    async with connect(
        url,
        user=host.name,
        password=password,
        tls=tls,
        reconnect=False,
        bounded_close=True,
        on_disconnect=disconnected,
    ) as client:
        await client.flush()
        receive = relay_subject(peer, host.name)
        probe = Probe(
            client,
            await client.subscribe(receive),
            relay_subject(host.name, peer),
            receive,
        )
        await client.flush()
        await confirm_refused(url, peer, password, tls=tls)
        yield probe
        if probe.retiring:
            await probe.lost.wait()
            # The operator may already have replaced the credential on disk.
            await confirm_refused(url, host.name, password, tls=tls)


async def prompt(reader: asyncio.StreamReader, message: str, *choices: str) -> str:
    print(message, flush=True)
    line = await reader.readline()
    if not line or (answer := line.decode().strip()) not in (choices or ("",)):
        raise ValueError("invalid checkpoint")
    return answer


async def _initial_exchange(
    host: Host, peer: str, reader: asyncio.StreamReader
) -> bool:
    """Release the retired client before waiting for the replacement."""
    async with online(host, peer) as first:
        await first.exchange()
        answer = await prompt(reader, CHOICE, "exit", "stay")
        await first.connection.flush()
        if answer == "exit":
            return False
        first.retiring = True
        print(ROTATE, flush=True)
    return True


async def initiate(host: Host, peer: str, reader: asyncio.StreamReader) -> None:
    if not await _initial_exchange(host, peer, reader):
        return
    await prompt(reader, RESUME)
    async with online(host, peer) as replacement:
        await replacement.exchange()
        replacement.retiring = True
        print(REVOKE, flush=True)
    print(REMOVED, flush=True)


async def survive(host: Host, peer: str, reader: asyncio.StreamReader) -> None:
    async with online(host, peer) as live:
        url, password, tls = host.endpoint()
        await confirm_refused(url, "unknown", token_hex(), tls=tls)
        print(READY, flush=True)
        await live.echo()
        await prompt(reader, EXITED)
        await live.connection.flush()
        print(RESTART, flush=True)
        await live.echo()
        await prompt(reader, ROTATED)
        await live.connection.flush()
        await confirm_refused(url, peer, password, tls=tls)
        print(REPLACED, flush=True)
        await live.echo()
        await prompt(reader, REVOKED)
        await live.forbidden()
        url, password, tls = host.endpoint()
        async with connect(
            url,
            user=host.name,
            password=password,
            tls=tls,
            reconnect=False,
            bounded_close=True,
        ) as fresh:
            await fresh.flush()
        await live.connection.flush()
        print(CONTINUITY, flush=True)


async def run(action: str, path: Path) -> None:
    if action == "render":
        render(path)
        return
    config = tomllib.loads(path.read_text())
    host, peer = HOSTS if action == "initiate" else HOSTS[::-1]
    if (config["host"], config["peer"], config["mode"]) != (host, peer, "direct"):
        raise ValueError("unexpected role or mode")
    identity = Host(
        host, config["hub"], Path(config["ca"]), Path(config["password_file"])
    )
    print(f"host={host} client={version('nats-py')}", flush=True)
    reader = asyncio.StreamReader()
    transport, _ = await asyncio.get_running_loop().connect_read_pipe(
        lambda: asyncio.StreamReaderProtocol(reader), sys.stdin.buffer
    )
    with closing(transport):
        role = initiate if action == "initiate" else survive
        await role(identity, peer, reader)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("render", "initiate", "survive"))
    parser.add_argument("path", type=Path)
    args = parser.parse_args()
    # Permission probes produce raw NATS diagnostics. Only emit fixed outcomes.
    logging.disable()
    try:
        asyncio.run(run(args.action, args.path))
    except asyncio.CancelledError, ConnectionClosed:
        raise SystemExit("Admission incomplete (connection lost)") from None
    except (Exception, KeyboardInterrupt) as error:  # noqa: BLE001 - never print credential or parser diagnostics
        raise SystemExit(f"Admission incomplete ({type(error).__name__})") from None


if __name__ == "__main__":
    main()
