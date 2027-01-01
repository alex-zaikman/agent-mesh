"""Opt-in provider qualification with the stock harness image and loopback OTLP."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from opentelemetry import logs, metrics, trace
from opentelemetry.proto.common.v1.common_pb2 import AnyValue
from opentelemetry.proto.trace.v1.trace_pb2 import Span

from tachles.contract import presets
from tachles.contract.relay import (
    ANTHROPIC_HOST,
    ANTHROPIC_KEYS,
    OPENAI_HOST,
    OPENAI_KEYS,
)
from tachles.settings.sidecar import SidecarSettings
from tachles.spawner import SpawnContract, open_mesh
from tachles.spawner.declare import RESULT_APPENDIX
from tachles.spawner.local import on_text
from tachles.spawner.placement import factory, prepare_member
from tachles.spawner.telemetry import configure_telemetry
from tachles.telemetry import names
from tests.toolkit.otlp import receiver, trace_spans
from tests.toolkit.servers import pinned
from tests.toolkit.vm.reference import Reference
from tests.toolkit.vm.tap import TapLoop


async def turn(harness, root, results, attempts):
    image = await prepare_member(
        "worker",
        harness,
        root,
        "Use send_message to reply with ok to source. Peers: source.\n"
        + RESULT_APPENDIX,
        (),
    )
    keys = {
        key: os.environ[key]
        for key in (*OPENAI_KEYS, *ANTHROPIC_KEYS)
        if os.getenv(key)
    }
    reply = asyncio.Event()

    async def received(text):
        reply.set()

    async with open_mesh(
        pinned(),
        settings=SidecarSettings(reply_required=True),
        default_conversation=presets.request_reply(),
    ) as mesh:
        source = await mesh.spawn(
            SpawnContract("source", ["worker"], durable=False), on_text(received)
        )
        worker = await mesh.spawn(
            SpawnContract("worker", ["source"], durable=False),
            factory("worker", image, root, keys),
        )

        def observe(host):
            if host in (OPENAI_HOST, ANTHROPIC_HOST):
                attempts.add(str(worker.active_turn_id))
                return Reference(results, host)
            return None

        loop = asyncio.get_running_loop()
        loop.observe = observe
        async with asyncio.timeout(180):
            receipt = await mesh.start_task(source, "worker", "Reply with ok.")
            await reply.wait()
            while worker.active_turn_id:
                await asyncio.sleep(0.1)
    return receipt


def qualify(harness, collector):
    results = []
    attempts = set()
    with (
        TemporaryDirectory() as directory,
        asyncio.Runner(loop_factory=lambda: TapLoop(lambda host: None)) as runner,
    ):
        receipt = runner.run(turn(harness, Path(directory), results, attempts))
        loop = runner.get_loop()
    assert not loop.lost and not loop.pending
    trace.get_tracer_provider().force_flush()
    (attempt,) = attempts
    (span,) = [
        s
        for s in trace_spans(collector.decode())
        if any(
            a.key == names.TURN and a.value.string_value == attempt
            for a in s.attributes
        )
    ]
    fields = {a.key: a.value.string_value for a in span.attributes}
    assert fields[names.MESSAGE] == str(receipt.message_id)
    assert fields[names.TASK] == str(receipt.task_id)
    print(
        "PROOF guest",
        harness,
        fields[names.GUEST_OUTCOME],
        fields.get(names.GUEST_REASON),
    )
    assert fields[names.GUEST_OUTCOME] == "completed"
    events = [event for event in span.events if event.name == names.RESPONSE]
    assert sum(row[names.TOOLS] for row in results) > 0
    for event, expected in zip(events, results, strict=True):
        check_response(event, expected)
        print("PROOF", harness, expected)


def check_response(event: Span.Event, expected: dict[str, str | int | bool]) -> None:
    fields = {int: "int_value", bool: "bool_value", str: "string_value"}
    assert not event.dropped_attributes_count
    assert len(event.attributes) == len(expected)
    assert {a.key: a.value for a in event.attributes} == {
        key: AnyValue(**{fields[type(value)]: value}) for key, value in expected.items()
    }


if __name__ == "__main__":
    with receiver() as collector:
        os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"] = collector.url
        configure_telemetry(service_name="vm-qualification")
        try:
            for harness in ("codex", "claude"):
                qualify(harness, collector)
        finally:
            trace.get_tracer_provider().shutdown()
            metrics.get_meter_provider().shutdown()
            logs.get_logger_provider().shutdown()
