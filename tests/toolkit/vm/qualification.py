"""Live, offline M19 qualification with local NATS and Linux ARM64 guests."""

import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory

from tachles.contract import presets
from tachles.contract.protocol import Reason, Refused
from tachles.runtimes.vfkit import Job, digest
from tachles.spawner import SpawnContract, open_mesh
from tests.toolkit.meshes import Participant
from tests.toolkit.servers import pinned
from tests.toolkit.vm.assets import ASSETS
from tests.toolkit.vm.check import crash_owner, crash_worker, factory, failed_boot
from tests.toolkit.vm.teardown import run_case


async def qualify(state: Path) -> None:
    async with open_mesh(pinned()) as mesh:
        source = Participant()
        await source.spawn(mesh, "requester", durable=False, can_talk_to=["a", "b"])
        workers = [
            await mesh.spawn(
                SpawnContract(name, can_talk_to=["requester"]),
                factory(state, name, sample=("refused", peer)),
            )
            for name, peer in ("ab", "ba")
        ]
        refused = await source.send("a", "blocked", credential_profile="private")
        assert isinstance(refused, Refused) and refused.code == Reason.PERMISSION
        print("profile denied", flush=True)
        for number in range(2):
            payloads = [f"{name}-{number}" for name in "ab"]
            sent = [
                await source.send(name, value) for name, value in zip("ab", payloads)
            ]
            replies = set()
            for _ in workers:
                payload = await source.next()
                delivery = await source.messages.get()
                replies.add((delivery.sender, delivery.in_reply_to, payload))
            assert replies == {
                (name, receipt.message_id, payload)
                for name, receipt, payload in zip("ab", sent, payloads)
            }
            while any(worker.active_turn_id for worker in workers):
                await asyncio.sleep(0.1)
            print("correlated", payloads, flush=True)
        for worker in workers:
            await worker.stop()


async def ask(state: Path) -> None:
    async with open_mesh(pinned()) as mesh:
        source = Participant()
        await source.spawn(mesh, "requester", durable=False, can_talk_to=["a"])
        workers = [
            await mesh.spawn(
                SpawnContract("a", can_talk_to=["requester", "b"]),
                factory(state, "a", sample=("ask", "b")),
            ),
            await mesh.spawn(
                SpawnContract("b", can_talk_to=["a"]),
                factory(state, "b", sample=("refused", "requester")),
            ),
        ]
        receipt = await source.send(
            "a", "asked", delegates={"a": presets.request_reply()}
        )
        assert await source.next() == "asked"
        assert (await source.messages.get()).in_reply_to == receipt.message_id
        while any(worker.active_turn_id for worker in workers):
            await asyncio.sleep(0.1)
        for worker in workers:
            await worker.stop()
        print("guest asked its peer guest", flush=True)


async def redelivery(state: Path):
    async with open_mesh(pinned(jetstream=True)) as mesh:
        source = Participant()
        await source.spawn(mesh, "requester", can_talk_to=["a"])
        worker = await mesh.spawn(
            SpawnContract("a", durable=True, can_talk_to=["requester"]),
            factory(state, "a", sample=("refused", "b")),
        )
        receipt = await source.send("a", "retry")
        while not (attempt := worker.active_turn_id):
            await asyncio.sleep(0.01)
        job = Job(state / "a", attempt.hex)
        while not job.plist.exists():
            await asyncio.sleep(0.01)
        assert await worker.cancel_turn(attempt)
        assert not job.directory.exists()
        assert await source.next() == "retry"
        assert (await source.messages.get()).in_reply_to == receipt.message_id
        assert not await worker.cancel_turn(attempt)
        while worker.active_turn_id:
            await asyncio.sleep(0.1)
        await worker.stop()
        print("boot cancelled, JetStream redelivered", flush=True)


async def main():
    with TemporaryDirectory() as directory:
        print(directory, flush=True)
        images = [ASSETS / f"{name}.img" for name in "ab"]
        before = list(map(digest, images))
        async with asyncio.timeout(150):
            await failed_boot(Path(directory) / "boot")
            await qualify(Path(directory))
            await ask(Path(directory) / "ask")
            await redelivery(Path(directory) / "retry")
            await crash_worker(Path(directory) / "worker")
            await crash_owner(Path(directory) / "owner")
        for case in ("guard", "waiter", "close", "interrupt"):
            await run_case(Path(directory) / case, case)
        assert before == list(map(digest, images))


if __name__ == "__main__":
    asyncio.run(main())
