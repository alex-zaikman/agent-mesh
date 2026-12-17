"""Exercise actual Docker workloads through a dedicated OpenShell gateway."""

from __future__ import annotations

import asyncio
import logging
import os
import sys
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import grpc
import pytest
from openshell._proto import datamodel_pb2 as dm
from openshell._proto import openshell_pb2 as pb
from openshell._proto.openshell_pb2_grpc import OpenShellStub

import agentmesh
from agentmesh.contract.relay import GUEST_PYTHON
from agentmesh.credentials.grants import AuthBinding
from agentmesh.runtimes.openshell import AuthVolume, volume_name
from agentmesh.runtimes.sandbox import AllocationMode, SandboxError
from agentmesh.sidecar.sandbox import cleanup
from agentmesh.spawner import SpawnContract, UnresolvedAllocation, open_mesh
from agentmesh.spawner.openshell import OpenShell
from tests.toolkit.access import qualify_access
from tests.toolkit.examples import run_example
from tests.toolkit.gateway import (
    WORKSPACE,
    connect,
    docker,
    images,
    isolated,
    volume,
    witness,
)
from tests.toolkit.grants import PROFILE, PROVIDER
from tests.toolkit.meshes import Participant
from tests.toolkit.servers import pinned

logger = logging.getLogger(__name__)

PROGRAM = """
import asyncio,os,sys,json,subprocess
from importlib.util import find_spec
from pathlib import Path
from agentmesh.bridge import Kind
from agentmesh.bridge.client import connect
from agentmesh.logs.context import child_correlation
from agentmesh.contract.relay import SOCKET_ENV
assert all(find_spec(p) is None for p in ('agentmesh.credentials','agentmesh.bus','nats','openshell'))
assert not Path('/tmp/unexpected').exists()
assert not Path('/tmp/ran').exists()
Path('/tmp/ran').touch()
os.mkfifo('/tmp/finish')
for detached in (False,True):
    subprocess.Popen(['/bin/sleep','300'],stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=detached)
assert sys.argv[1:]==['a b', '', 'Δ', '$HOME']
async def main():
    with child_correlation(os.environ):
        async with connect(os.environ[SOCKET_ENV]) as client:
            data=sys.stdin.buffer.read().decode()
            print("isolated")
            await client.reply(Kind.RESULT,data)
            Path('/tmp/finish').read_bytes()
asyncio.run(main())
"""


def factory_for(
    channel: grpc.aio.Channel, state: Path, image: str, *, approved: bool = False
) -> OpenShell:
    return OpenShell(
        channel,
        gateway="test",
        workspace=WORKSPACE,
        state=state,
        profiles={PROFILE: PROVIDER} if approved else None,
        auth_profile=PROFILE if approved else None,
        image=image,
        argv=(
            "/bin/sh",
            "-c",
            'exec "$@"',
            "agent",
            GUEST_PYTHON,
            "-I",
            "-c",
            PROGRAM,
            "a b",
            "",
            "Δ",
            "$HOME",
        ),
    )


async def resources(channel: grpc.aio.Channel) -> list[pb.Sandbox]:
    result = await OpenShellStub(channel).ListSandboxes(
        pb.ListSandboxesRequest(
            workspace_scope=dm.WorkspaceSelector(workspace=WORKSPACE)
        ),
        timeout=10,
    )
    return list(result.sandboxes)


async def hold(identity: str) -> None:
    sys.stdout.write(identity + "\n")
    sys.stdout.flush()
    await asyncio.Event().wait()


class LostReply(grpc.aio.UnaryUnaryClientInterceptor):
    def __init__(self, stage: str) -> None:
        self.stage = stage

    async def intercept_unary_unary(self, continuation, client_call_details, request):
        call = await continuation(client_call_details, request)
        if type(request).__name__ == self.stage:
            response = await call
            if isinstance(request, pb.CreateSandboxRequest):
                await hold(response.sandbox.metadata.id)
            elif isinstance(request, pb.DeleteSandboxRequest):
                await hold(response.sandbox_id)
            else:
                await hold(response.receipt.desired.sandbox_id)
        return call


async def crash(directory: Path, image: str, stage: str) -> None:
    async with (
        connect(directory, LostReply(stage)) as channel,
        factory_for(channel, directory / "state", image, approved=True).managed(
            "worker"
        ) as (runtime, grants),
    ):
        if stage == "allocated":
            await hold((await runtime.new(uuid4()).allocate()).id)
            return
        sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
        selected, expected = await grants.check_provider(sandbox, PROFILE)
        identity = await sandbox.allocate(selected)
        grant = await grants.attach(
            sandbox,
            uuid4(),
            PROFILE,
            datetime.now(UTC) + timedelta(minutes=2),
            expected,
        )
        await grants.revoke(sandbox, grant)
        await sandbox.stop()
        if stage == "DeleteSandboxRequest":
            await sandbox.release()
            await sandbox.destroy()
            raise AssertionError("missed deletion")
        assert stage == "stopped"
        await hold(identity.id)


async def recover_crash(
    factory: OpenShell,
    channel: grpc.aio.Channel,
    directory: Path,
    image: str,
    stage: str = "allocated",
) -> None:
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        __spec__.name,
        "crash",
        str(directory),
        image,
        stage,
        # Use posix_spawn for this trusted helper on macOS. Forking the
        # gateway's live gRPC poller can abort before the child starts.
        close_fds=False,
        stdout=asyncio.subprocess.PIPE,
    )
    try:
        assert process.stdout
        original = (await process.stdout.readline()).decode().strip()
        ids = [s.metadata.id for s in await resources(channel)]
        assert original and (
            ids == [original] or (stage == "DeleteSandboxRequest" and not ids)
        )
    finally:
        if process.returncode is None:
            process.kill()
        await process.wait()
        await factory.reconcile("worker")
    assert await resources(channel) == []
    logger.info(
        "host killed during %s and original resource recovered id=%s", stage, original
    )


async def qualify(channel: grpc.aio.Channel, state: Path, image: str) -> None:
    factory = factory_for(channel, state, image)
    async with open_mesh(pinned()) as mesh:
        source = Participant()
        await source.spawn(mesh, "requester", durable=False, can_talk_to=["worker"])
        worker = await mesh.spawn(
            SpawnContract("worker", can_talk_to=["requester"]), factory
        )
        ids = set()
        for value in ("mesh café", "hold"):
            receipt = await source.send("worker", value)
            assert await source.next() == value
            reply = await source.messages.get()
            assert (
                reply.in_reply_to == receipt.message_id
                and reply.task_id == receipt.task_id
            )
            attempt = worker.active_turn_id
            (sandbox,) = await resources(channel)
            identity = sandbox.metadata.id
            assert attempt and identity not in ids and not sandbox.spec.providers
            ids.add(identity)
            workload = docker("ps", "-q", "--filter", f"name={identity}$")
            processes = docker("top", workload, "-eo", "pid,pgid,sid,comm")
            children = [
                line.split()
                for line in processes.splitlines()
                if line.strip().endswith("sleep")
            ]
            assert len(children) == 2 and children[0][2] != children[1][2], children
            logger.info("sandbox=%s two distinct child sessions verified", identity)
            if value != "hold":
                await witness(
                    channel,
                    sandbox.metadata.name,
                    ["/bin/sh", "-c", "echo done >/tmp/finish"],
                )
            logger.info("correlated reply task=%s attempt=%s", reply.task_id, attempt)
        assert await worker.cancel_turn(attempt)
        assert await resources(channel) == []
        assert not docker("ps", "-q", "--filter", f"name={identity}")
        logger.info("running attempt and both child sessions removed")
        await worker.stop()
    async with factory.open("worker") as runtime:
        resource = runtime.new(uuid4())
        identity = await resource.allocate()
        await resource.prepare_bridge(asyncio.get_running_loop().time() + 30)
        logger.info("prepared without admission id=%s", identity.id)
        resource.interrupt()
        await witness(channel, identity.name, ["/bin/test", "!", "-e", "/tmp/ran"])
        await resource.stop()
        (stopped,) = await resources(channel)
        assert (
            stopped.metadata.id == identity.id
            and stopped.status.phase == pb.SANDBOX_PHASE_STOPPED
        )
        assert resource.allocation.stopped and not resource.allocation.released
        logger.info("STOPPED retained before release id=%s", identity.id)
    await factory.reconcile("worker")
    await factory.reconcile("worker")
    logger.info("restart cleanup idempotent")
    await recover_crash(factory, channel, state.parent, image)
    incompatible = OpenShell(
        channel,
        gateway="test",
        workspace=WORKSPACE,
        state=state,
        image=image,
        argv=("/missing",),
    )
    async with incompatible.open("worker") as runtime:
        unused = runtime.new(uuid4())
        try:
            await unused.allocate()
            try:
                await unused.prepare_bridge(asyncio.get_running_loop().time() + 15)
            except SandboxError:
                logger.info("missing executable refused before admission")
            else:
                raise AssertionError("incompatible image accepted")
        finally:
            await cleanup(unused, 30)


async def profiled_example(directory: Path, image: str) -> None:
    output = await asyncio.to_thread(
        run_example,
        "profiled_turn.py",
        "--gateway",
        (directory / "endpoint").read_text(),
        "--tls",
        str(directory / "tls"),
        "--workspace",
        WORKSPACE,
        "--provider",
        PROVIDER,
        "--state",
        str(directory / "demo"),
        "--image",
        image,
        timeout=120,
    )
    assert (
        "Cancelled attempt 1" in output and "Received result on attempt 2" in output
    ), output
    logger.info("profiled example cancelled and received a result on redelivery")


async def missing_image(channel: grpc.aio.Channel, state: Path) -> None:
    # Use a local-only registry address even if the driver's pull policy regresses.
    tag = f"localhost:1/agentmesh-test-{uuid4().hex}:missing"
    factory = factory_for(channel, state, tag)
    async with factory.open("worker") as runtime:
        sandbox = runtime.new(uuid4())
        with pytest.raises(SandboxError):
            await sandbox.allocate()
        (failed,) = await resources(channel)
        assert failed.status.phase == pb.SANDBOX_PHASE_ERROR
        assert not docker("image", "ls", "-q", tag)
        # This driver drops failed compute during stop without confirming STOPPED.
        with pytest.raises(UnresolvedAllocation):
            await cleanup(sandbox, 30)
        assert not sandbox.allocation.released and not sandbox.allocation.result
    with pytest.raises(UnresolvedAllocation):
        await factory.reconcile("worker")
    assert await resources(channel) == []
    logger.info("missing image refused, unconfirmed stop retained as unresolved")


async def refuse_mount(
    channel: grpc.aio.Channel, state: Path, image: str, case: str
) -> None:
    factory = factory_for(channel, state, image)
    async with factory.managed("worker") as (runtime, grants):
        saved = await runtime.store.enroll(AuthBinding(PROFILE, PROVIDER, "fixture"))
        details = AuthVolume(volume_name(saved.volume), WORKSPACE)
        labels = {} if case == "unlabeled" else details.labels
        with nullcontext() if case == "missing" else volume(details.name, labels):
            sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
            with pytest.raises(grpc.aio.AioRpcError) as refusal:
                await sandbox.allocate(saved.volume)
            assert refusal.value.code() == grpc.StatusCode.FAILED_PRECONDITION
            reason = {
                "missing": f"docker volume '{details.name}' does not exist",
                "unlabeled": f"docker volume '{details.name}': external resource not admitted by required labels",
                "disabled": "caller driver config is disabled",
            }[case]
            assert reason in refusal.value.details()
            with pytest.raises(UnresolvedAllocation):
                await cleanup(sandbox, 30, grants)
            assert not sandbox.allocation.result and not sandbox.allocation.released
            assert await resources(channel) == []
            assert not docker("ps", "-aq", "--filter", f"volume={details.name}")
    with pytest.raises(UnresolvedAllocation):
        await factory.reconcile("worker")
    logger.info("%s volume refused and quarantined", case)


async def main() -> None:
    with TemporaryDirectory() as tmp, images() as image:
        async with isolated(Path(tmp)) as channel, asyncio.timeout(360):
            for case in ("missing", "unlabeled"):
                await refuse_mount(channel, Path(tmp) / case, image, case)
            await qualify(channel, Path(tmp) / "state", image)
            async with qualify_access(channel, Path(tmp), image):
                await profiled_example(Path(tmp), image)
                enrolled = factory_for(
                    channel, Path(tmp) / "state", image, approved=True
                )
                details = await enrolled.prepare_auth_volume("worker")
                with volume(details.name, details.labels):
                    for stage in (
                        "CreateSandboxRequest",
                        "DeleteSandboxRequest",
                        "AttachSandboxProviderRequest",
                        "DetachSandboxProviderRequest",
                        "stopped",
                    ):
                        await recover_crash(
                            factory_for(channel, Path(tmp) / "state", image),
                            channel,
                            Path(tmp),
                            image,
                            stage,
                        )
            await missing_image(channel, Path(tmp) / "missing-image")
        with TemporaryDirectory() as disabled:
            async with isolated(Path(disabled), mounts=False) as channel:
                await refuse_mount(
                    channel, Path(disabled) / "worker", image, "disabled"
                )
        logger.info("qualification workspaces empty and removed")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    if source := os.getenv("AGENTMESH_GUEST_SOURCE"):
        assert Path(agentmesh.__file__).parent == Path(source)
        assert Path(source).is_relative_to(sys.prefix)
        logger.info("installed host or recovery process: %s", source)
    if len(sys.argv) > 1:
        asyncio.run(crash(Path(sys.argv[2]), sys.argv[3], sys.argv[4]))
    else:
        asyncio.run(main())
