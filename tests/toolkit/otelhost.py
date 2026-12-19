"""Isolated host for tests that install process-wide OTLP providers."""

from __future__ import annotations

import asyncio
import json
import os
import sys
from collections.abc import Callable
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid7

import pytest
from opentelemetry import metrics
from opentelemetry.sdk.metrics import MeterProvider
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError

from agentmesh.database.connection import open_engine
from agentmesh.sidecar.publication import sent
from agentmesh.spawner import open_mesh
from agentmesh.spawner.telemetry import MAX_SERIES, configure_telemetry
from agentmesh.telemetry import context as ot
from tests.toolkit.meshes import Participant, require_receipt
from tests.toolkit.messages import an_envelope
from tests.toolkit.otlp import host_process
from tests.toolkit.servers import pinned


def run_host[T](work: Callable[[], T], endpoint: str) -> T:
    return json.loads(host_process(__name__, work.__name__, endpoint).stdout)


def mixed_metrics() -> list[str]:
    name = "application.calls"
    payload = f"private-{uuid7()}"
    metrics.get_meter("application").create_counter(name).add(1, {"payload": payload})
    with ot.operation("host"):
        sent(an_envelope())
    return [name, payload]


def churn() -> list[int]:
    provider = metrics.get_meter_provider()
    if not isinstance(provider, MeterProvider):
        raise TypeError("metric churn requires an SDK meter provider")
    checkpoints = []
    total = 0
    for turn in range(2):
        for i in range(MAX_SERIES * 2):
            sent(
                an_envelope(sender=f"agent-{turn}-{i}", target=f"jobs.private.{total}")
            )
            total += 1
        if not provider.force_flush():
            raise TimeoutError("metric export did not finish")
        checkpoints.append(total)
    return checkpoints


def queries() -> None:
    with TemporaryDirectory() as root, ExitStack() as stack:
        urls = [f"sqlite:///{Path(root) / f'private_db_{i}'}" for i in range(3)]
        borrowed = create_engine(urls[2])
        stack.callback(borrowed.dispose)
        for role, target in (
            ("first", urls[0]),
            ("second", urls[1]),
            ("borrowed", borrowed),
        ):
            engine = stack.enter_context(open_engine(target))
            with ot.operation(role), engine.connect() as connection:
                connection.exec_driver_sql("select ?", ("private_value",)).one()
                with pytest.raises(OperationalError):
                    connection.exec_driver_sql(
                        "select * from private_sql where value=?", ("private_arg",)
                    )


async def exchange() -> list[str]:
    owner, worker = Participant(), Participant()
    async with open_mesh(pinned()) as mesh:
        await owner.spawn(mesh, "owner", durable=False, can_talk_to=["worker"])
        await worker.spawn(mesh, "worker", durable=False)
        operation = uuid7()
        job = require_receipt(await owner.send("worker", "job", operation_id=operation))
        received = await worker.messages.get()
        replay = require_receipt(
            await owner.send("worker", "job", operation_id=operation)
        )
        return [
            str(job.trace_id),
            str(job.message_id),
            str(received.message_id),
            str(replay.message_id),
            str(replay.trace_id),
            await worker.next(),
        ]


def send_and_replay() -> list[str]:
    return asyncio.run(exchange())


if __name__ == "__main__":
    if sys.argv[1] == mixed_metrics.__name__:
        os.environ["OTEL_PYTHON_SDK_INTERNAL_METRICS_ENABLED"] = "true"
    configure_telemetry(service_name="test-host")
    work = {fn.__name__: fn for fn in (churn, mixed_metrics, queries, send_and_replay)}
    print(json.dumps(work[sys.argv[1]]()))
