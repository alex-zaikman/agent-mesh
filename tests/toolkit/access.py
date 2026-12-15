"""Qualify supervised provider access against a private Docker HTTP service."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import secrets
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import uuid4

import grpc
from openshell._proto import datamodel_pb2 as dm
from openshell._proto import openshell_pb2 as pb
from openshell._proto.openshell_pb2_grpc import OpenShellStub

from agentmesh.contract.relay import GUEST_PYTHON
from agentmesh.runtimes.openshell import AUTH_TARGET, AuthVolume
from agentmesh.runtimes.sandbox import AllocationMode
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.sidecar.sandbox import cleanup
from agentmesh.spawner import NoticeKind, SpawnContract, open_mesh
from agentmesh.spawner.openshell import OpenShell
from tests.toolkit.gateway import WORKSPACE, connect, docker, volume, witness
from tests.toolkit.grants import PROFILE, PROVIDER
from tests.toolkit.meshes import Participant
from tests.toolkit.servers import pinned

logger = logging.getLogger(__name__)
KEY = "MESH_TRIAL_TOKEN"
PORT = 18763
SCOPE = dm.WorkspaceSelector(workspace=WORKSPACE)
SERVER = """
import sys,http.server,hashlib
class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self,*args): pass
    def do_GET(self):
        ok=hashlib.sha256(self.headers.get('Authorization','').encode()).hexdigest()==sys.argv[1]
        status=200 if ok or self.path=='/health' else 401
        print(self.path,status,flush=True)
        self.send_response(status)
        self.end_headers()
http.server.HTTPServer(('',int(sys.argv[2])),Handler).serve_forever()
"""

PROBE = """
import errno,hashlib,os,sys,time,urllib.error,urllib.request
from pathlib import Path
token=os.getenv(sys.argv[2],'')
assert hashlib.sha256(token.encode()).hexdigest()!=sys.argv[3]
def probe():
    request=urllib.request.Request(sys.argv[1],headers={'Authorization':'Bearer '+(token or 'none')})
    with urllib.request.urlopen(request,timeout=4) as response:
        assert response.status==200
root=Path(sys.argv[4])
hint=root/'hint'
if token:
    probe()
    if sys.argv[6]=='new':
        assert not list(root.iterdir())
        hint.write_text(sys.argv[5])
        (root/'placeholder').write_text(token)
    else:
        assert hint.read_text()==sys.argv[5]
    Path('/tmp/approved').touch()
    while not Path('/tmp/check').exists():
        time.sleep(.05)
elif sys.argv[6]=='remount':
    assert hint.read_text()==sys.argv[5]
    token=(root/'placeholder').read_text()
    assert token
else:
    assert not hint.exists()
try:
    probe()
except urllib.error.URLError as error:
    assert isinstance(error.reason,PermissionError) and error.reason.errno==errno.EACCES
else:
    raise AssertionError('unexpected provider access')
Path('/tmp/denied').touch()
"""

AGENT = """
import asyncio,os,subprocess,sys
from pathlib import Path
from agentmesh.bridge import Kind
from agentmesh.bridge.client import connect
from agentmesh.logs.context import child_correlation
from agentmesh.contract.relay import SOCKET_ENV
async def main():
    approved=bool(os.getenv(sys.argv[3]))
    child=subprocess.Popen([sys.executable,'-I','-c',*sys.argv[1:]],start_new_session=True)
    while not Path('/tmp/approved' if approved else '/tmp/denied').exists():
        assert child.poll() is None
        await asyncio.sleep(.05)
    with child_correlation(os.environ):
        async with connect(os.environ[SOCKET_ENV]) as client:
            await client.reply(Kind.RESULT,'"approved"' if approved else '"denied"')
asyncio.run(main())
"""


class StopGate(grpc.aio.UnaryUnaryClientInterceptor):
    def __init__(self) -> None:
        self.stopping: asyncio.Queue[str] = asyncio.Queue()
        self.resume = asyncio.Event()

    async def intercept_unary_unary(self, continuation, client_call_details, request):
        if isinstance(request, pb.StopSandboxRequest):
            self.stopping.put_nowait(request.name)
            await self.resume.wait()
        return await continuation(client_call_details, request)


@asynccontextmanager
async def provider(
    channel: grpc.aio.Channel, ip: str, secret: str
) -> AsyncGenerator[None]:
    stub = OpenShellStub(channel)
    profile = pb.ProviderProfile(id=PROFILE, display_name="Trial", category=1)
    profile.credentials.add(
        name="synthetic",
        env_vars=[KEY],
        required=True,
        auth_style="bearer",
        header_name="authorization",
    )
    profile.endpoints.add(
        host=ip, port=PORT, protocol="rest", access=1, enforcement=1, allowed_ips=[ip]
    )
    profile.binaries.add(path=GUEST_PYTHON + ".14")
    result = await stub.ImportProviderProfiles(
        pb.ImportProviderProfilesRequest(
            workspace_scope=SCOPE,
            request_id=str(uuid4()),
            profiles=[
                pb.ProviderProfileImportItem(profile=profile, source="trial.yaml")
            ],
        )
    )
    assert result.imported
    try:
        await stub.CreateProvider(
            pb.CreateProviderRequest(
                workspace_scope=SCOPE,
                request_id=str(uuid4()),
                provider=dm.Provider(
                    metadata=dm.ObjectMeta(name=PROVIDER),
                    type=PROFILE,
                    profile_workspace=WORKSPACE,
                    credentials={KEY: secret},
                ),
            )
        )
        try:
            yield
        finally:
            await stub.DeleteProvider(
                pb.DeleteProviderRequest(
                    workspace_scope=SCOPE, request_id=str(uuid4()), name=PROVIDER
                )
            )
    finally:
        await stub.DeleteProviderProfile(
            pb.DeleteProviderProfileRequest(
                workspace_scope=SCOPE, request_id=str(uuid4()), id=PROFILE
            )
        )


@asynccontextmanager
async def qualify_access(
    channel: grpc.aio.Channel, directory: Path, image: str
) -> AsyncGenerator[None]:
    secret = secrets.token_hex(24)
    service = docker(
        "run",
        "--pull",
        "never",
        "-d",
        "--read-only",
        "--cap-drop=ALL",
        "--user",
        "65534",
        "ghcr.io/astral-sh/uv:python3.14-bookworm-slim",
        "python",
        "-u",
        "-c",
        SERVER,
        hashlib.sha256(("Bearer " + secret).encode()).hexdigest(),
        str(PORT),
    )
    try:
        ip = docker(
            "inspect",
            "-f",
            "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
            service,
        )
        gate = StopGate()
        async with (
            provider(channel, ip, secret),
            connect(directory, gate) as worker_channel,
        ):
            args = (
                PROBE,
                f"http://{ip}:{PORT}/probe",
                KEY,
                hashlib.sha256(secret.encode()).hexdigest(),
                AUTH_TARGET,
            )
            await mounted_turns(worker_channel, directory, image, args, gate, service)
            yield
    finally:
        docker("rm", "-f", service)


def assert_healthy(service: str) -> None:
    assert (
        docker(
            "exec",
            service,
            "python",
            "-c",
            f"import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:{PORT}/health').status)",
        )
        == "200"
    )


def assert_mount(details: AuthVolume) -> str:
    workloads = docker("ps", "-q", "--filter", f"volume={details.name}").splitlines()
    (workload,) = workloads
    mounts = json.loads(docker("inspect", "--format", "{{json .Mounts}}", workload))
    (mount,) = [item for item in mounts if item["Destination"] == details.target]
    assert (mount["Type"], mount["Name"], mount["RW"]) == ("volume", details.name, True)
    return workload


async def mounted_turns(
    channel: grpc.aio.Channel,
    directory: Path,
    image: str,
    args: tuple[str, ...],
    gate: StopGate,
    service: str,
) -> None:
    def worker_for(agent: str, marker: str, phase: str) -> OpenShell:
        return OpenShell(
            channel,
            gateway="test",
            workspace=WORKSPACE,
            state=directory / agent,
            image=image,
            profiles={PROFILE: PROVIDER, "missing": "absent-provider"},
            auth_profile=PROFILE,
            argv=(GUEST_PYTHON, "-I", "-c", AGENT, *args, marker, phase),
        )

    marker = uuid4().hex
    other_marker = uuid4().hex
    factory = worker_for("worker", marker, "new")
    other = worker_for("other", other_marker, "new")
    first = await factory.prepare_auth_volume("worker")
    second = await other.prepare_auth_volume("other")
    assert first.name != second.name
    with volume(first.name, first.labels), volume(second.name, second.labels):
        async with open_mesh(
            pinned(), settings=SidecarSettings(shutdown_timeout=90)
        ) as mesh:
            source = Participant()
            await source.spawn(
                mesh, "requester", durable=False, can_talk_to=["worker", "other"]
            )
            notices = asyncio.Queue()
            worker = await mesh.spawn(
                SpawnContract("worker", can_talk_to=["requester"]),
                factory,
                on_notice=notices.put_nowait,
            )
            try:
                missing = await source.send(
                    "worker", "invalid", credential_profile="missing"
                )
                notice = (await notices.get()).notice
                assert (
                    notice.kind,
                    notice.reason,
                    notice.task_id,
                    notice.operation_id,
                ) == (
                    NoticeKind.TURN_FAILED,
                    "ProviderNotFound",
                    missing.task_id,
                    missing.operation_id,
                )
                assert gate.stopping.empty()
                logger.info("missing provider reported before compute, reusing worker")
                original = await source.send(
                    "worker", "use", credential_profile=PROFILE
                )
                assert await source.next() == "approved"
                sibling = await mesh.spawn(
                    SpawnContract("other", can_talk_to=["requester"]), other
                )
                await source.send("other", "use", credential_profile=PROFILE)
                assert await source.next() == "approved"
                names = {await gate.stopping.get(), await gate.stopping.get()}
                workload = assert_mount(first)
                container = docker("inspect", "--format", "{{.Name}}", workload)
                (name,) = [n for n in names if n in container]
                (sibling_name,) = names - {name}
                assert assert_mount(second) != workload
                await witness(
                    channel,
                    sibling_name,
                    ["grep", "-qx", other_marker, second.target + "/hint"],
                )
                await witness(
                    channel, name, ["grep", "-qx", marker, first.target + "/hint"]
                )
                logger.info("two concurrent dedicated volumes isolated")
                await witness(
                    channel,
                    name,
                    [
                        "/bin/sh",
                        "-c",
                        "touch /tmp/check; until test -f /tmp/denied; do sleep .1; done",
                    ],
                )
                assert_healthy(service)
                logger.info("same child denied after revocation before stop")
            finally:
                gate.resume.set()
            await sibling.stop()
            await source.send("worker", "ordinary")
            assert await source.next() == "denied"
            assert await gate.stopping.get() != name
            await worker.stop()
            assert docker("logs", service).splitlines().count("/probe 200") == 2
            logger.info("ordinary replacement denied")

            fresh = worker_for("worker", marker, "again")
            assert await fresh.prepare_auth_volume("worker") == first
            async with fresh.managed("worker") as (runtime, grants):
                assert grants.enrollment
                sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
                try:
                    identity = await sandbox.allocate(grants.enrollment.volume)
                    assert identity.name != name
                    assert_mount(first)
                    await witness(
                        channel,
                        identity.name,
                        [GUEST_PYTHON, "-I", "-c", *args, marker, "remount"],
                    )
                finally:
                    await cleanup(sandbox, 30, grants)
            assert await gate.stopping.get() == identity.name
            assert docker("logs", service).splitlines().count("/probe 200") == 2
            assert_healthy(service)
            logger.info(
                "provider-free remount preserved hint and denied saved placeholder"
            )
            worker = await mesh.spawn(
                SpawnContract("worker", can_talk_to=["requester"]), fresh
            )
            retry = await source.send("worker", "again", credential_profile=PROFILE)
            assert retry.task_id != original.task_id
            assert await source.next() == "approved"
            assert await gate.stopping.get() not in (identity.name, name)
            await worker.stop()
            assert docker("logs", service).splitlines().count("/probe 200") == 3
            async with fresh.managed("worker") as (_, grants):
                issued = {
                    grants.journal.load(key)[0].grant.id
                    for key in grants.journal.requests()
                }
                assert len(issued) == 2
            logger.info("fresh approval recovered hint and service access")
