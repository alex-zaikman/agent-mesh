"""Check trace isolation and agent endpoint opt-in."""

from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from opentelemetry import trace

from agentmesh.contract.protocol import Refused
from agentmesh.spawner import SpawnContract, open_mesh
from agentmesh.telemetry import names, trace_scope
from tests.toolkit.harnesses import Harnesses
from tests.toolkit.meshes import Participant
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned

if TYPE_CHECKING:
    from tests.toolkit.telemetry import Capture

pytest_plugins = ["tests.toolkit.telemetry"]


@pytest.mark.parametrize("adapter", ["codex", "claude", "cursor"])
async def test_harness_isolation(
    recording: Capture, tmp_path: Path, adapter: str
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
        assert not any(k.startswith("OTEL_EXPORTER_") for k in env)
        if adapter == "cursor":
            assert env["AGENTMESH_TRACE_ID"] == receipt.trace_id.hex
        else:
            assert span.context is not None
            assert env["TRACEPARENT"].split("-")[1:3] == [
                receipt.trace_id.hex,
                trace.format_span_id(span.context.span_id),
            ]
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


@pytest.mark.parametrize("adapter", ["claude", "codex", "cursor", "app-server"])
async def test_agent_endpoint(tmp_path: Path, adapter: str, recording: Capture) -> None:
    config = Harnesses(tmp_path).config("worker")
    endpoint = "http://127.0.0.1:51980"
    config = replace(
        config,
        agent_telemetry_endpoint=endpoint,
        native_approvals=adapter == "app-server",
        env={"CAPTURE_TELEMETRY": "1"},
    )
    async with open_mesh(pinned()) as mesh, asyncio.timeout(HUNG_TEST_GUARD):
        owner = Participant()
        await owner.spawn(mesh, "owner", durable=False, can_talk_to=["worker"])
        contract = SpawnContract("worker", ["owner"])
        if adapter in ("cursor", "app-server"):
            with pytest.raises(ValueError, match="unsupported agent telemetry"):
                await mesh.spawn_harness(
                    contract,
                    harness="codex" if adapter == "app-server" else adapter,
                    config=config,
                )
            return
        await mesh.spawn_harness(contract, harness=adapter, config=config)
        job = await owner.send("worker", "job")
        await recording.ended(recording.PROCESS_WORKER, job.trace_id)
        env = json.loads((config.workspace / "telemetry.json").read_text())
        assert env["TRACEPARENT"].split("-")[1] == job.trace_id.hex
        if adapter == "claude":
            assert env["OTEL_EXPORTER_OTLP_ENDPOINT"] == endpoint
            assert env["CLAUDE_CODE_ENABLE_TELEMETRY"] == "1"
            assert env["OTEL_EXPORTER_OTLP_PROTOCOL"] == "http/protobuf"
            assert all(
                env[f"OTEL_{signal}_EXPORTER"] == "otlp"
                for signal in ("LOGS", "METRICS", "TRACES")
            )
        else:
            assert "--ignore-user-config" in env["arguments"]
            for signal in ("logs", "traces"):
                assert any(
                    f"{endpoint}/v1/{signal}" in arg and 'protocol="binary"' in arg
                    for arg in env["arguments"]
                )
