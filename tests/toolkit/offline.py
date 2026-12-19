"""Publish and resume a durable request in independent host processes."""

import asyncio
import sys
from pathlib import Path

from pydantic import BaseModel

from agentmesh.bridge import Kind
from agentmesh.contract.protocol import SendReceipt
from agentmesh.contract.trace import DeliveryContext
from agentmesh.spawner import open_mesh
from agentmesh.spawner.telemetry import configure_telemetry
from tests.toolkit.meshes import Participant, require_receipt
from tests.toolkit.servers import pinned


class Completed(BaseModel):
    request: DeliveryContext
    reply: SendReceipt
    delivery: DeliveryContext
    text: str


async def publish(store: Path, payload: str) -> SendReceipt:
    owner, worker = Participant(), Participant()
    async with open_mesh(pinned(jetstream=True, store_dir=store)) as mesh:
        handle = await worker.spawn(mesh, "worker", can_talk_to=["owner"])
        await handle.stop()
        await owner.spawn(mesh, "owner", can_talk_to=["worker"])
        return require_receipt(await owner.send("worker", payload))


async def resume(store: Path) -> Completed:
    owner, worker = Participant(), Participant()
    async with open_mesh(pinned(jetstream=True, store_dir=store)) as mesh:
        await owner.spawn(mesh, "owner", can_talk_to=["worker"])
        await worker.spawn(mesh, "worker", can_talk_to=["owner"])
        request = await worker.messages.get()
        reply = await worker.reply(request, Kind.RESULT, (await worker.next()).upper())
        return Completed(
            request=request,
            reply=require_receipt(reply),
            delivery=await owner.messages.get(),
            text=await owner.next(),
        )


if __name__ == "__main__":
    if sys.argv[1] != "publish_unconfigured":
        configure_telemetry(service_name="offline")
    store = Path(sys.argv[2])
    match sys.argv[1]:
        case "publish" | "publish_unconfigured":
            print(asyncio.run(publish(store, sys.argv[3])).model_dump_json())
        case "resume":
            print(asyncio.run(resume(store)).model_dump_json())
