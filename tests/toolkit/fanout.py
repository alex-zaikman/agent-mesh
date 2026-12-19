"""Run a fan-out through a fresh host, broker, sidecars and agent bridges."""

import asyncio
import sys
from typing import ClassVar
from uuid import UUID, uuid7

import pytest
from pydantic import BaseModel

from agentmesh.bridge import Kind
from agentmesh.contract.envelope import decode_envelope
from agentmesh.contract.protocol import Refused, SendReceipt
from agentmesh.contract.subjects import agent_subject
from agentmesh.contract.trace import DeliveryContext
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.spawner import Mesh, open_mesh
from agentmesh.spawner.telemetry import configure_telemetry
from tests.toolkit.clients import queued
from tests.toolkit.meshes import Participant, require_receipt
from tests.toolkit.otlp import Receiver, host_process, receiver
from tests.toolkit.servers import pinned
from tests.toolkit.streams import issued_connection


class Review(BaseModel):
    request: DeliveryContext
    receipt: SendReceipt
    replay: SendReceipt
    result: DeliveryContext
    text: str


class Fanout(BaseModel):
    route: ClassVar[str] = "jobs.review"
    draft: str
    opening: SendReceipt
    crossed: Refused
    reviews: tuple[Review, Review]
    publications: tuple[UUID, ...]


@pytest.fixture(scope="module", params=["core", "jetstream"])
def reviews(request: pytest.FixtureRequest) -> tuple[Fanout, Receiver]:
    with receiver() as peer:
        result = host_process(__name__, request.param, peer.url)
    return Fanout.model_validate_json(result.stdout), peer


async def review(
    owner: Participant, worker: Participant, request: DeliveryContext
) -> Review:
    text = await worker.next()
    receipt = require_receipt(await worker.reply(request, Kind.RESULT, text))
    result = await owner.messages.get()
    replay = await worker.reply(
        request, Kind.RESULT, text, operation_id=receipt.operation_id
    )
    return Review(
        request=request,
        receipt=receipt,
        replay=require_receipt(replay),
        result=result,
        text=await owner.next(),
    )


async def collect_reviews(
    mesh: Mesh, owner: Participant, left: Participant, right: Participant
) -> Fanout:
    draft = f"confidential-{uuid7()}"
    opening = require_receipt(await owner.send(Fanout.route, draft))
    first, second = await left.messages.get(), await right.messages.get()
    async with issued_connection(mesh, owner.agent.name) as observer:
        replies = await observer.subscribe(agent_subject(owner.agent.name))
        await observer.flush()
        crossed = await left.reply(second, Kind.RESULT, "wrong reviewer")
        results = (
            await review(owner, right, second),
            await review(owner, left, first),
        )
        # Both publishers have received broker confirmation before this flush.
        await observer.flush()
        publications = tuple(
            decode_envelope(m.payload).id for m in await queued(replies)
        )
    return Fanout(
        draft=draft,
        opening=opening,
        crossed=crossed,
        reviews=results,
        publications=publications,
    )


async def fanout(*, durable: bool) -> Fanout:
    owner, left, right = Participant(), Participant(), Participant()
    settings = SidecarSettings(durable_roots=("agent", "jobs"))
    async with open_mesh(pinned(jetstream=durable), settings=settings) as mesh:
        await owner.spawn(
            mesh, "owner", durable=durable, can_talk_to=[Fanout.route, "left", "right"]
        )
        for worker, name in ((left, "left"), (right, "right")):
            await worker.spawn(
                mesh,
                name,
                durable=durable,
                listen_to=[Fanout.route],
                can_talk_to=["owner"],
            )
        return await collect_reviews(mesh, owner, left, right)


if __name__ == "__main__":
    configure_telemetry(service_name="review")
    print(asyncio.run(fanout(durable=sys.argv[1] == "jetstream")).model_dump_json())
