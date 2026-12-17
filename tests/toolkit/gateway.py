"""Own the temporary mTLS gateway and prepared images for Docker qualification."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import shutil
import socket
import subprocess
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager, contextmanager
from importlib.metadata import version
from pathlib import Path
from uuid import uuid4

import grpc
from openshell._proto import datamodel_pb2 as dm
from openshell._proto import openshell_pb2 as pb
from openshell._proto.openshell_pb2_grpc import OpenShellStub

from agentmesh.broker.server import HOST
from agentmesh.contract.relay import GUEST_PYTHON
from tests.toolkit.ports import ANY_FREE_PORT

VERSION = version("openshell")
GATEWAY = f"quay.io/ai-openshell/gateway:{VERSION}"
WORKSPACE = "qualification"
BASE = "nvcr.io/nvidia/base/ubuntu:24.04"


def docker(*args: str, stdin: str | None = None) -> str:
    executable = shutil.which("docker")
    if not executable:
        raise FileNotFoundError("docker")
    # Let CPython use posix_spawn on macOS. Forking a live gRPC poller can abort.
    return subprocess.run(
        [executable, *args],
        input=stdin,
        text=True,
        stdout=subprocess.PIPE,
        check=True,
        close_fds=False,
    ).stdout.strip()


@contextmanager
def images() -> Generator[str]:
    tag = f"agentmesh-test-{uuid4().hex}"
    original = f"{tag}:base"
    prepared = f"{tag}:prepared"
    docker("image", "inspect", BASE)
    docker(
        "build",
        "--network",
        "none",
        "-t",
        original,
        "-",
        stdin=f"""FROM {BASE}
HEALTHCHECK CMD touch /tmp/unexpected
CMD ["touch","/tmp/unexpected"]
""",
    )
    try:
        subprocess.run(
            ["just", "sandbox-image", original, prepared],
            cwd=os.getenv("AGENTMESH_IMAGE_BUILD_DIR"),
            check=True,
        )
        try:
            assert (
                docker(
                    "image",
                    "inspect",
                    "--format",
                    "{{json .Config.Healthcheck.Test}}",
                    prepared,
                )
                == '["NONE"]'
            )
            if source := os.getenv("AGENTMESH_GUEST_SOURCE"):
                verify_guest(prepared, Path(source))
            yield prepared
        finally:
            docker("image", "rm", prepared)
    finally:
        docker("image", "rm", original)


@contextmanager
def gateway(directory: Path, *, mounts: bool) -> Generator[int]:
    with socket.socket() as probe:
        probe.bind((HOST, ANY_FREE_PORT))
        port = probe.getsockname()[1]
    docker(
        "run",
        "--rm",
        "--pull",
        "never",
        "--network",
        "none",
        "--user",
        "0:0",
        "-v",
        f"{directory}:/test",
        GATEWAY,
        "generate-certs",
        "--output-dir",
        "/test/tls",
        "--server-san",
        HOST,
        "--server-san",
        "host.docker.internal",
    )
    tls = directory / "tls"
    (tls / "gateway.toml").write_text(f"""[openshell]
version = 2
[openshell.drivers.docker]
allow_driver_config = {str(mounts).lower()}
enable_bind_mounts = false
supervisor_network_mode = "bridge"
grpc_endpoint = "https://host.docker.internal:{port}"
image_pull_policy = "never"
sandbox_runtime_image = "quay.io/ai-openshell/sandbox:{VERSION}"
supervisor_image = "quay.io/ai-openshell/supervisor:{VERSION}"
[openshell.gateway]
guest_tls_ca = "/tls/ca.crt"
[openshell.gateway.gateway_jwt]
signing_key_path = "/tls/jwt/signing.pem"
public_key_path = "/tls/jwt/public.pem"
kid_path = "/tls/jwt/kid"
gateway_id = "openshell"
""")
    container = docker(
        "run",
        "-d",
        "--pull",
        "never",
        "--user",
        "0:0",
        "-v",
        "/var/run/docker.sock:/var/run/docker.sock",
        "-v",
        f"{tls}:/tls:ro",
        "-p",
        f"{HOST}:{port}:8080",
        GATEWAY,
        "--config",
        "/tls/gateway.toml",
        "--compute-driver",
        "docker",
        "--bind-address",
        "0.0.0.0",
        "--port",
        "8080",
        "--tls-key",
        "/tls/server/tls.key",
        "--tls-cert",
        "/tls/server/tls.crt",
        "--tls-client-ca",
        "/tls/ca.crt",
        "--db-url",
        "sqlite:///tmp/gateway.db",
    )
    try:
        yield port
    finally:
        docker("stop", container)
        docker("rm", container)


@asynccontextmanager
async def isolated(
    directory: Path, *, mounts: bool = True
) -> AsyncGenerator[grpc.aio.Channel]:
    with gateway(directory, mounts=mounts) as port:
        (directory / "endpoint").write_text(f"{HOST}:{port}")
        async with connect(directory) as channel:
            await workspace(channel)
            try:
                yield channel
            finally:
                await remove_workspace(channel)


@asynccontextmanager
async def connect(
    directory: Path, *interceptors: grpc.aio.ClientInterceptor
) -> AsyncGenerator[grpc.aio.Channel]:
    tls = directory / "tls"
    creds = grpc.ssl_channel_credentials(
        (tls / "ca.crt").read_bytes(),
        (tls / "client/tls.key").read_bytes(),
        (tls / "client/tls.crt").read_bytes(),
    )
    async with grpc.aio.secure_channel(
        (directory / "endpoint").read_text(), creds, interceptors=interceptors
    ) as channel:
        await asyncio.wait_for(channel.channel_ready(), 20)
        yield channel


async def workspace(channel: grpc.aio.Channel) -> None:
    stub = OpenShellStub(channel)
    await stub.CreateWorkspace(
        pb.CreateWorkspaceRequest(name=WORKSPACE, request_id=str(uuid4())),
        timeout=10,
    )


async def remove_workspace(channel: grpc.aio.Channel) -> None:
    stub = OpenShellStub(channel)
    result = await stub.ListSandboxes(
        pb.ListSandboxesRequest(
            workspace_scope=dm.WorkspaceSelector(workspace=WORKSPACE)
        ),
        timeout=10,
    )
    assert not result.sandboxes, "unreconciled qualification resources"
    await stub.DeleteWorkspace(
        pb.DeleteWorkspaceRequest(name=WORKSPACE, request_id=str(uuid4())),
        timeout=10,
    )


@contextmanager
def volume(name: str, labels: dict[str, str]) -> Generator[None]:
    assert name not in docker("volume", "ls", "-q").splitlines()
    flags = [
        arg for key, value in labels.items() for arg in ("--label", f"{key}={value}")
    ]
    assert docker("volume", "create", *flags, name) == name
    try:
        docker(
            "run",
            "--rm",
            "--network",
            "none",
            "--pull",
            "never",
            "-v",
            f"{name}:/data",
            BASE,
            "chmod",
            "0777",
            "/data",
        )
        yield
    finally:
        docker("volume", "rm", name)
        assert name not in docker("volume", "ls", "-q").splitlines()


async def witness(channel: grpc.aio.Channel, name: str, argv: list[str]) -> None:
    stream = OpenShellStub(channel).ExecSandbox(
        pb.ExecSandboxRequest(
            workspace_scope=dm.WorkspaceSelector(workspace=WORKSPACE),
            sandbox=name,
            command=argv,
            request_id=str(uuid4()),
            no_login_shell=True,
        ),
        timeout=10,
    )
    exits = [event.exit.exit_code async for event in stream if event.HasField("exit")]
    assert exits == [0], exits


def verify_guest(image: str, source: Path) -> None:
    files = json.loads(
        docker(
            "run",
            "--rm",
            "--network",
            "none",
            "--entrypoint",
            GUEST_PYTHON,
            image,
            "-I",
            "-c",
            """
import agentmesh.bridge.relay, hashlib, json, pathlib
root = pathlib.Path(agentmesh.__file__).parent
print(json.dumps({str(p.relative_to(root)):hashlib.sha256(p.read_bytes()).hexdigest()
                  for p in root.rglob("*.py")}))
""",
        )
    )
    assert {name.split("/")[0] for name in files} == {
        "__init__.py",
        "contract",
        "logs",
        "settings",
        "bridge",
    }
    assert files == {
        name: hashlib.sha256((source / name).read_bytes()).hexdigest() for name in files
    }
