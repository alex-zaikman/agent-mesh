"""Check trace isolation and agent endpoint opt-in."""

from __future__ import annotations

import asyncio
import json
import tomllib
from dataclasses import replace
from itertools import pairwise
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from opentelemetry import trace

from agentmesh.contract.protocol import Refused
from agentmesh.spawner import SpawnContract, open_mesh
from agentmesh.telemetry import names, trace_scope
from tests.toolkit.chat import LocalChat, card
from tests.toolkit.faults import file_spec
from tests.toolkit.harnesses import Harnesses
from tests.toolkit.manager import native_manager
from tests.toolkit.meshes import Participant
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned

if TYPE_CHECKING:
    from tests.toolkit.telemetry import Capture

pytest_plugins = ["tests.toolkit.telemetry"]
AGENT_ENDPOINT = "http://127.0.0.1:51980"
W3C_PARENT = "00-{trace_id}-{span_id}-{flags:02x}"


@pytest.mark.parametrize(
    ("adapter", "carrier", "pattern"),
    [
        ("codex", "TRACEPARENT", W3C_PARENT),
        ("claude", "TRACEPARENT", W3C_PARENT),
        ("cursor", "AGENTMESH_TRACE_ID", "{trace_id}"),
    ],
)
async def test_harness_isolation(
    recording: Capture, tmp_path: Path, adapter: str, carrier: str, pattern: str
) -> None:
    config = Harnesses(tmp_path).config("worker")
    config = replace(
        config,
        env={
            "CAPTURE_TELEMETRY": "1",
            "OTEL_EXPORTER_OTLP_HEADERS": "secret",
            "OTEL_EXPORTER_OTLP_ENDPOINT": "http://host",
            "TRACEPARENT": "stale",
        },
    )
    owner = Participant()
    async with open_mesh(pinned()) as mesh, asyncio.timeout(HUNG_TEST_GUARD):
        await owner.spawn(mesh, "owner", durable=False, can_talk_to=["worker"])
        await mesh.spawn_harness(
            SpawnContract("worker", ["owner"]), harness=adapter, config=config
        )
        receipt = await owner.send("worker", "job")
        (span,) = await recording.ended(recording.PROCESS_WORKER, receipt.trace_id)
        env = json.loads((config.workspace / "telemetry.json").read_text())
        assert span.context is not None
        arguments = env.pop("arguments")
        assert not any(arg.startswith("otel.") for arg in arguments)
        assert env == {
            carrier: pattern.format(
                trace_id=receipt.trace_id.hex,
                span_id=trace.format_span_id(span.context.span_id),
                flags=span.context.trace_flags,
            ),
        }
        assert span.attributes[names.INPUT] == 17
        assert span.attributes[names.OUTPUT] == 6
        tokens = recording.points(names.TOKENS)
        assert sorted(
            (p.attributes[names.AGENT], p.attributes[names.DIRECTION], p.value)
            for p in tokens
            if p.attributes
        ) == [("worker", "input", 17), ("worker", "output", 6)]


async def test_launch_and_denial_are_isolated(recording: Capture) -> None:
    owner, worker = Participant(), Participant()
    async with open_mesh(pinned()) as mesh, asyncio.timeout(HUNG_TEST_GUARD):
        with trace_scope() as setup:
            await owner.spawn(mesh, "owner", durable=False, can_talk_to=["worker"])
            await worker.spawn(mesh, "worker", durable=False)
        denied = await owner.send("other", "private")
        (refused,) = recording.matching("send agent.other", denied.trace_id)
        assert isinstance(denied, Refused)
        assert refused.status.status_code == trace.StatusCode.ERROR
        assert refused.attributes[names.ERROR] == denied.code
        assert sum(p.value for p in recording.points(names.REFUSALS)) == 1
        receipt = await owner.send("worker", "ok")
        assert receipt.trace_id not in (setup, denied.trace_id)
        await recording.ended(recording.PROCESS_WORKER, receipt.trace_id)


@pytest.mark.parametrize(("adapter", "native"), [("cursor", False), ("codex", True)])
async def test_unsupported_agent_endpoint_is_rejected(
    tmp_path: Path, adapter: str, native: bool
) -> None:
    config = replace(
        Harnesses(tmp_path).config("worker"),
        agent_telemetry_endpoint=AGENT_ENDPOINT,
        native_approvals=native,
    )
    async with open_mesh(pinned()) as mesh:
        with pytest.raises(ValueError, match="unsupported agent telemetry"):
            await mesh.spawn_harness(
                SpawnContract("worker", ["owner"]), harness=adapter, config=config
            )


@pytest.mark.parametrize("adapter", ["claude", "codex"])
async def test_agent_endpoint(tmp_path: Path, adapter: str, recording: Capture) -> None:
    config = Harnesses(tmp_path).config("worker")
    config = replace(
        config,
        agent_telemetry_endpoint=AGENT_ENDPOINT,
        env={"CAPTURE_TELEMETRY": "1", "OTEL_LOG_USER_PROMPTS": "1"},
    )
    async with open_mesh(pinned()) as mesh, asyncio.timeout(HUNG_TEST_GUARD):
        owner = Participant()
        await owner.spawn(mesh, "owner", durable=False, can_talk_to=["worker"])
        contract = SpawnContract("worker", ["owner"])
        await mesh.spawn_harness(contract, harness=adapter, config=config)
        job = await owner.send("worker", "job")
        await recording.ended(recording.PROCESS_WORKER, job.trace_id)
        env = json.loads((config.workspace / "telemetry.json").read_text())
        args = env.pop("arguments")
        assert env.pop("TRACEPARENT").split("-")[1] == job.trace_id.hex
        if adapter == "claude":
            assert env == {
                "CLAUDE_CODE_ENABLE_TELEMETRY": "1",
                "CLAUDE_CODE_ENHANCED_TELEMETRY_BETA": "1",
                "OTEL_EXPORTER_OTLP_ENDPOINT": AGENT_ENDPOINT,
                "OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
                "OTEL_LOGS_EXPORTER": "otlp",
                "OTEL_METRICS_EXPORTER": "otlp",
                "OTEL_TRACES_EXPORTER": "otlp",
            }
        else:
            assert not env
            assert "--ignore-user-config" in args
            overrides = (
                value
                for flag, value in pairwise(args)
                if flag == "-c" and value.startswith("otel.")
            )
            assert tomllib.loads("\n".join(overrides))["otel"] == {
                key: {
                    "otlp-http": {
                        "endpoint": f"{AGENT_ENDPOINT}/v1/{signal}",
                        "protocol": "binary",
                    }
                }
                for key, signal in (("exporter", "logs"), ("trace_exporter", "traces"))
            }


async def test_native_codex_child_gets_only_the_current_trace(
    recording: Capture, tmp_path: Path
) -> None:
    config = replace(
        file_spec(Harnesses(tmp_path)).config,
        env={
            "CAPTURE_TELEMETRY": "1",
            "TRACEPARENT": "stale",
            "TRACESTATE": "vendor=stale",
            "AGENTMESH_TRACE_ID": "a" * 32,
            "OTEL_EXPORTER_OTLP_HEADERS": "secret",
            "OTEL_EXPORTER_OTLP_ENDPOINT": "http://host",
        },
    )
    chat = LocalChat()
    async with (
        open_mesh(pinned()) as mesh,
        asyncio.timeout(HUNG_TEST_GUARD),
        asyncio.TaskGroup() as group,
    ):
        host = native_manager(mesh, chat, config)
        group.create_task(host.run())
        chat.send("create sample.txt")
        chat.incoming.put_nowait(await card(chat, approve=True))
        (span,) = await recording.ended("process agent.manager")
        chat.incoming.put_nowait(None)
        assert span.status.status_code != trace.StatusCode.ERROR
        assert (config.workspace / "sample.txt").read_bytes() == b"hello\n"
        assert span.context is not None
        env = json.loads((config.workspace / "telemetry.json").read_text())
        assert env == {
            "AGENTMESH_TRACE_ID": trace.format_trace_id(span.context.trace_id)
        }
