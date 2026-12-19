"""Cancel one supervised turn and watch JetStream retry it with fresh access.

Use the openshell extra, a relay-prepared image, an existing workspace provider
and a private state directory dedicated to this worker. Supply the gateway's
mTLS files as ca.crt, client/tls.crt and client/tls.key under --tls.
The guest reports the attempt number without reading any provider values.
"""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import UUID

import grpc
from pydantic import RootModel

from agentmesh.contract.relay import GUEST_PYTHON
from agentmesh.contract.sandbox import POLL_SECONDS
from agentmesh.logs.context import current_delivery
from agentmesh.runtimes.handler import InProcessRuntime
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.spawner import (
    AgentNotice,
    NoticeKind,
    ProfileRefused,
    Refused,
    ServerConfig,
    SpawnContract,
    StartedRuntime,
    open_mesh,
    presets,
)
from agentmesh.spawner.openshell import OpenShell

PROFILE = "demo"
GUEST = """
import asyncio, os
from agentmesh.bridge import Kind
from agentmesh.bridge.client import connect
from agentmesh.contract.relay import SOCKET_ENV
from agentmesh.logs.context import child_trace, current_delivery

async def run():
    with child_trace(os.environ):
        async with connect(os.environ[SOCKET_ENV]) as bridge:
            attempt = current_delivery().delivery_attempt
            if attempt == 1:
                await bridge.reply(Kind.UPDATE, "1")
                await asyncio.Event().wait()
            else:
                await bridge.reply(Kind.RESULT, str(attempt))

asyncio.run(run())
"""


async def run(server: Path, factory: OpenShell) -> None:
    events: asyncio.Queue[tuple[int, UUID] | AgentNotice] = asyncio.Queue()

    async def receive(message: RootModel[int]) -> None:
        delivery = current_delivery()
        if delivery is None:
            raise RuntimeError("handler requires an active delivery")
        events.put_nowait((message.root, delivery.message_id))

    @asynccontextmanager
    async def requester(path: Path) -> AsyncGenerator[StartedRuntime]:
        async with InProcessRuntime(RootModel[int], receive) as runtime:
            yield StartedRuntime(runtime)

    settings = SidecarSettings()
    config = ServerConfig(executable=server, jetstream=True)
    async with open_mesh(config, settings=settings) as mesh:
        source = await mesh.spawn(
            SpawnContract("source", can_talk_to=["worker"]), requester
        )
        worker = await mesh.spawn(
            SpawnContract("worker", durable=True, can_talk_to=["source"]),
            factory,
            on_notice=events.put_nowait,
        )
        receipt = await mesh.start_task(
            source,
            worker.name,
            "Report the attempt",
            credential_profile=PROFILE,
            conversation=presets.collaboration(),
        )
        if isinstance(receipt, Refused):
            raise SystemExit(
                receipt.detail if isinstance(receipt, ProfileRefused) else receipt.code
            )
        print(f"Published task {receipt.task_id}")
        update_id = None
        while True:
            event = await events.get()
            if isinstance(event, AgentNotice):
                notice = event.notice
                # Cancellation may interrupt confirmation of the update we received.
                if (
                    notice.kind == NoticeKind.UNCONFIRMED
                    and notice.envelope_id == update_id
                ):
                    continue
                if notice.kind == NoticeKind.TURN_INTERRUPTED and update_id is not None:
                    continue
                raise SystemExit(f"{notice.kind} for {notice.task_id}: {notice.reason}")
            number, message_id = event
            if number > 1:
                # The result can arrive while the guest still awaits confirmation.
                async with asyncio.timeout(
                    settings.turn_timeout + settings.shutdown_timeout
                ):
                    while worker.active_turn_id is not None and events.empty():
                        await asyncio.sleep(POLL_SECONDS)
                if not events.empty():
                    raise SystemExit(
                        f"Unexpected event after result: {events.get_nowait()}"
                    )
                print(f"Received result on attempt {number}")
                break
            update_id = message_id
            attempt = worker.active_turn_id
            if attempt is None or not await worker.cancel_turn(attempt):
                raise SystemExit("The first attempt already ended")
            print("Cancelled attempt 1. Waiting for durable redelivery.")
        await worker.stop()


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("nats_server", type=Path)
    parser.add_argument("--gateway", required=True, help="gateway host:port")
    parser.add_argument("--tls", type=Path, required=True)
    parser.add_argument("--workspace", required=True)
    parser.add_argument("--provider", required=True, help="provider instance name")
    parser.add_argument("--image", required=True)
    parser.add_argument("--state", type=Path, required=True)
    args = parser.parse_args()
    tls = grpc.ssl_channel_credentials(
        (args.tls / "ca.crt").read_bytes(),
        (args.tls / "client/tls.key").read_bytes(),
        (args.tls / "client/tls.crt").read_bytes(),
    )
    async with grpc.aio.secure_channel(args.gateway, tls) as channel:
        factory = OpenShell(
            channel,
            gateway=args.gateway,
            workspace=args.workspace,
            state=args.state,
            image=args.image,
            argv=(GUEST_PYTHON, "-I", "-c", GUEST),
            profiles={PROFILE: args.provider},
        )
        await run(args.nats_server, factory)


if __name__ == "__main__":
    asyncio.run(main())
