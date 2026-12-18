"""Online provisioning and installed-distribution qualification only."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
from mcp import Client
from mcp.client.stdio import StdioServerParameters

from tests.paths import REPO_ROOT
from tests.toolkit.otlp import deliveries, log_records, receiver, task_traces
from tests.toolkit.release import artifacts, build_adapter, consumer

PYTHON = os.environ["RELEASE_PYTHON"]


@pytest.fixture(scope="module")
def pair() -> tuple[Path, Path]:
    return artifacts(Path(os.environ["RELEASE_DIRECTORY"]).resolve())


def test_base_exchange_and_recovery(pair: tuple[Path, Path]) -> None:
    wheel, _ = pair
    with consumer(PYTHON) as base:
        base.install(str(wheel))
        base.verify(wheel)
        base.probe("""
from importlib.util import find_spec
assert find_spec('opentelemetry') and find_spec('opentelemetry.sdk') is None
assert all(find_spec(name) is None for name in ('mcp','openshell','slack_sdk','psycopg','pytest'))
""")
        hint = base.run("agent-mesh-mcp", "--socket", "unused", status=2)
        assert "agent-mesh-kit[mcp]" in hint.stderr
        assert "agent-mesh setup" in base.run("agent-mesh", "demo", status=1).stderr
        setup = base.run("agent-mesh", "setup")
        base.offline()
        assert base.run("agent-mesh", "setup").stdout == setup.stdout
        assert base.run("agent-mesh", "demo").stdout == "hello → HELLO\n"
        assert base.run("agent-mesh", "demo").stdout == "hello → HELLO\n"
        server = Path(setup.stdout.strip().removeprefix("Ready: "))
        assert server.is_relative_to(base.root)
        server.write_bytes(b"damaged")
        assert "agent-mesh setup" in base.run("agent-mesh", "demo", status=1).stderr


@pytest.mark.parametrize(
    ("split", "shared_paths", "log_paths"),
    [
        pytest.param(
            False,
            {"/ingest/v1/traces", "/ingest/v1/metrics", "/ingest/v1/logs"},
            set(),
            id="shared",
        ),
        pytest.param(
            True,
            {"/ingest/v1/traces", "/ingest/v1/metrics"},
            {"/separate/logs"},
            id="split",
        ),
    ],
)
def test_otel_without_mcp(
    pair: tuple[Path, Path], split: bool, shared_paths: set[str], log_paths: set[str]
) -> None:
    wheel, _ = pair
    with consumer(PYTHON) as host, receiver() as shared, receiver() as logs:
        host.install(f"{wheel}[otel]")
        host.verify(wheel)
        host.probe(
            "from importlib.util import find_spec; assert find_spec('mcp') is None"
        )
        binary = host.stage_server()
        example = REPO_ROOT / "examples/telemetry.py"
        assert "examples/telemetry.py)" in (REPO_ROOT / "README.md").read_text()
        env = {"OTEL_EXPORTER_OTLP_ENDPOINT": shared.url + "/ingest"}
        if split:
            env["OTEL_EXPORTER_OTLP_LOGS_ENDPOINT"] = logs.url + "/separate/logs"
        result = host.run("python", "-I", str(example), str(binary), **env)
        identity, exchange = result.stdout.splitlines()
        assert exchange == "hello → HELLO"
        assert (shared.paths, logs.paths) == (shared_paths, log_paths)
        batches = shared.decode() + logs.decode()
        assert identity in task_traces(batches)
        assert identity in {log.trace_id.hex() for log in log_records(batches)}
        assert deliveries(batches, "review-team") >= 2
        print(
            f"{identity} matched trace and log, deliveries observed, paths {sorted(shared.paths | logs.paths)}"
        )


def test_same_schema_and_decoder_policy(pair: tuple[Path, Path]) -> None:
    schemas = []
    for artifact in pair:
        with consumer(PYTHON) as base:
            base.install(str(artifact))
            base.verify(artifact)
            external = base.stage_server()
            assert (
                base.run("agent-mesh", "demo", "--nats-server", str(external)).stdout
                == "hello → HELLO\n"
            )
            schemas.append(
                json.loads(
                    base.probe("""
import json, sys
from agentmesh.contract.protocol import wire_schema
sys.stdout.write(json.dumps(wire_schema()))
""")
                )
            )
            frame = """
import json
from agentmesh.contract.errors import ProtocolError
from agentmesh.contract.protocol import Wait, decode_request, encode_frame
from agentmesh.settings.wire import WireSettings
policy=WireSettings().unknown_fields
frame=Wait(id=1,timeout=0)
raw=encode_frame(frame)
assert decode_request(raw,policy)==frame
extra=json.dumps({**json.loads(raw),"future":True}).encode()
"""
            base.probe(
                frame
                + """
try:
    decode_request(extra,policy)
except ProtocolError:
    pass
else:
    raise AssertionError("accepted extra field")
"""
            )
            base.probe(
                frame + "assert decode_request(extra,policy)==frame",
                AGENTMESH_WIRE_UNKNOWN_FIELDS="ignore",
            )
    assert schemas[0] == schemas[1]


async def test_pristine_mcp_command(pair: tuple[Path, Path]) -> None:
    wheel, _ = pair
    with consumer(PYTHON) as host:
        host.install(f"{wheel}[mcp]")
        host.verify(wheel)
        path = host.root / "socket"
        parameters = StdioServerParameters(
            command=str(host.scripts / "agent-mesh-mcp"),
            args=["--socket", str(path)],
            cwd=host.root,
            env={"HOME": str(host.root), "PATH": f"{host.scripts}:{os.defpath}"},
        )
        async with Client(parameters) as client:
            assert [tool.name for tool in (await client.list_tools()).tools] == [
                "send_message",
                "wait_for_message",
            ]


def test_messaging_and_storage(pair: tuple[Path, Path]) -> None:
    wheel, _ = pair
    with consumer(PYTHON) as host:
        host.install(f"{wheel}[mcp]")
        host.verify(wheel)
        host.install("jsonschema")
        host.scenarios(
            "tests/contract/test_schema.py",
            "tests/proc/test_stop.py",
            "tests/bridge/test_mcp.py::TestMCP::test_stdio_tools_advertise_and_return_the_same_shapes",
            "tests/e2e/test_harnesses.py::test_recursive_team",
            "tests/e2e/test_storage.py::test_mcp_watch_and_lease_interoperate_with_native_client",
            "tests/e2e/test_storage.py::test_mcp_upload_and_download_cross_frame_boundary",
            "tests/e2e/test_storage.py::test_local_harness_projects_only_granted_tools",
            mcp=True,
        )


def test_slack_without_mcp(pair: tuple[Path, Path]) -> None:
    wheel, _ = pair
    with consumer(PYTHON) as host:
        host.install(f"{wheel}[slack]")
        host.verify(wheel)
        host.probe("import agentmesh.steering.slack")
        host.scenarios("tests/steering/test_slack.py")


def test_custom_adapter_and_permissions(pair: tuple[Path, Path]) -> None:
    wheel, _ = pair
    with consumer(PYTHON) as host:
        acme = build_adapter(host.root / "adapter")
        host.install(f"{wheel}[slack,mcp]", str(acme))
        host.verify(wheel)
        host.install("cryptography")
        host.scenarios(
            "tests/e2e/test_remote_slack.py", "tests/e2e/consumer.py", mcp=True
        )


def test_postgres_driver(pair: tuple[Path, Path]) -> None:
    wheel, _ = pair
    with consumer(PYTHON) as host:
        host.install(f"{wheel}[postgres]")
        host.verify(wheel)
        host.probe("import psycopg")


def test_checkout_import_is_rejected(pair: tuple[Path, Path]) -> None:
    wheel, _ = pair
    with consumer(PYTHON) as host:
        host.install(str(wheel))
        host.verify(wheel)
        host.startup(f"import sys\nsys.path.insert(0,{str(REPO_ROOT / 'src')!r})\n")
        with pytest.raises(AssertionError):
            host.verify(wheel)
