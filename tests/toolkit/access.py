"""Qualify supervised provider access against a private Docker HTTP service."""

from __future__ import annotations

import asyncio
import hashlib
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
from agentmesh.spawner import NoticeKind, SpawnContract, open_mesh
from agentmesh.spawner.openshell import OpenShell
from tests.toolkit.gateway import WORKSPACE, connect, docker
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
import hashlib,os,sys,time,urllib.request
from pathlib import Path
token=os.getenv(sys.argv[2],'')
assert hashlib.sha256(token.encode()).hexdigest()!=sys.argv[3]
def allowed():
    request=urllib.request.Request(sys.argv[1],headers={'Authorization':'Bearer '+(token or 'none')})
    try:
        with urllib.request.urlopen(request,timeout=4) as response:
            return response.status==200
    except OSError:
        return False
if token:
    assert allowed()
    Path('/tmp/approved').touch()
    while not Path('/tmp/check').exists():
        time.sleep(.05)
assert not allowed()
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
            open_mesh(pinned()) as mesh,
        ):
            factory = OpenShell(
                worker_channel,
                gateway="test",
                workspace=WORKSPACE,
                state=directory / "profiled",
                image=image,
                profiles={PROFILE: PROVIDER, "missing": "absent-provider"},
                argv=(
                    GUEST_PYTHON,
                    "-I",
                    "-c",
                    AGENT,
                    PROBE,
                    f"http://{ip}:{PORT}/probe",
                    KEY,
                    hashlib.sha256(secret.encode()).hexdigest(),
                ),
            )
            source = Participant()
            await source.spawn(mesh, "requester", durable=False, can_talk_to=["worker"])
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
                await source.send("worker", "use", credential_profile=PROFILE)
                assert await source.next() == "approved"
                name = await gate.stopping.get()
                stream = OpenShellStub(channel).ExecSandbox(
                    pb.ExecSandboxRequest(
                        workspace_scope=SCOPE,
                        sandbox=name,
                        request_id=str(uuid4()),
                        no_login_shell=True,
                        command=[
                            "/bin/sh",
                            "-c",
                            "touch /tmp/check; until test -f /tmp/denied; do sleep .1; done",
                        ],
                    ),
                    timeout=10,
                )
                assert [
                    e.exit.exit_code async for e in stream if e.HasField("exit")
                ] == [0]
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
                logger.info("same child denied after revocation before stop")
            finally:
                gate.resume.set()
            await source.send("worker", "ordinary")
            assert await source.next() == "denied"
            assert await gate.stopping.get() != name
            await worker.stop()
            assert docker("logs", service).splitlines().count("/probe 200") == 1
            logger.info("ordinary replacement denied")
            yield
    finally:
        docker("rm", "-f", service)
