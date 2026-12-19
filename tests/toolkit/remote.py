"""Two-host live relay check. Each role reads only its own local settings."""

from __future__ import annotations

import argparse
import asyncio
import logging
import tomllib
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from importlib.metadata import version
from pathlib import Path

from agentmesh.bridge.client import connect
from agentmesh.contract.protocol import SendReceipt
from agentmesh.logs.context import current_delivery, current_trace_id
from agentmesh.runtimes.lifecycle import Lifecycle
from agentmesh.spawner import (
    Kind,
    RemoteLink,
    SpawnContract,
    StartedRuntime,
    Team,
    open_mesh,
    presets,
    serve_worker,
)
from tests.toolkit.binary import NATS_SERVER, VERSION
from tests.toolkit.chat import Participant
from tests.toolkit.hub import PEER, ROUTE
from tests.toolkit.servers import pinned

logger = logging.getLogger(__name__)


@asynccontextmanager
async def respond(path: Path) -> AsyncGenerator[StartedRuntime]:
    async def turn(payload: str) -> None:
        wake = current_delivery()
        if not wake or wake.sender != "manager" or payload != "check":
            raise ValueError("unexpected remote turn")
        async with connect(path) as client:
            receipt = await client.reply(Kind.RESULT, "verified")
            if not isinstance(receipt, SendReceipt) or receipt.task_id != wake.task_id:
                raise RuntimeError("remote reply was not accepted for this task")
            if receipt.trace_id != current_trace_id():
                raise ValueError("reply lost the active trace")
            logger.info(
                "replied trace=%s task=%s branch=%s parent=%s operation=%s",
                receipt.trace_id.hex,
                wake.task_id,
                wake.conversation_id,
                wake.message_id,
                receipt.operation_id,
            )

    async with Lifecycle(turn) as runtime:
        yield StartedRuntime(runtime)


async def owner(link: RemoteLink) -> None:
    manager = Participant()
    async with open_mesh(pinned()) as mesh:
        requester = await mesh.spawn(SpawnContract("manager", ["peer"]), manager.start)
        team = Team(mesh)
        proxy = await team.attach_remote(link, "owner", PEER, ROUTE)
        opening = await mesh.start_task(
            requester, "peer", "check", conversation=presets.request_reply()
        )
        if not isinstance(opening, SendReceipt):
            raise TypeError("remote task refused")
        result = await manager.messages.get()
        if not (
            result.task_id == opening.task_id
            and result.in_reply_to == opening.message_id
            and manager.trace_id == opening.trace_id
        ):
            raise ValueError("remote result does not match the opening")
        if result.kind != Kind.RESULT or await manager.turns.get() != "verified":
            raise ValueError("unexpected remote result")
        await team.wait_remote(proxy, opening.message_id)
        logger.info(
            "verified trace=%s launch=%s task=%s branch=%s parent=%s hops=%s",
            opening.trace_id.hex,
            proxy.launch_id,
            result.task_id,
            result.conversation_id,
            result.in_reply_to,
            result.hops,
        )


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("role", choices=["owner", "worker"])
    parser.add_argument(
        "config",
        type=Path,
        help="Local TOML with host, peer, hub (hostname:port), ca and password_file (absolute paths), and mode (direct or leaf)",
    )
    args = parser.parse_args()
    config = tomllib.loads(args.config.read_text())
    mode = config["mode"]
    if mode not in {"direct", "leaf"}:
        raise ValueError("invalid mode")
    link = RemoteLink(
        host=config["host"],
        peer=config["peer"],
        hub=config["hub"],
        ca=Path(config["ca"]),
        password_file=Path(config["password_file"]),
        leaf_binary=NATS_SERVER if mode == "leaf" else None,
    )
    logger.info(
        "role=%s host=%s peer=%s mode=%s pinned-server=%s client=%s",
        args.role,
        link.host,
        link.peer,
        mode,
        VERSION,
        version("nats-py"),
    )
    async with asyncio.timeout(60):
        if args.role == "worker":
            await serve_worker(link, "owner", ROUTE, respond)
        else:
            await owner(link)


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING)
    logger.setLevel(logging.INFO)
    asyncio.run(main())
