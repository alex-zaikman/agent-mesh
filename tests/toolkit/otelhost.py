"""Isolated host for tests that install process-wide OTLP providers."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
from collections.abc import Callable
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid7

import pytest
from opentelemetry import metrics, trace
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError

from agentmesh.database.connection import open_engine
from agentmesh.spawner import open_mesh
from agentmesh.spawner.telemetry import MAX_SERIES, configure_telemetry
from agentmesh.telemetry import context as ot
from agentmesh.telemetry import names
from tests.toolkit.meshes import Participant
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned


def run_host(work: Callable, endpoint: str):
    env = {k: v for k, v in os.environ.items() if not k.startswith("OTEL_")}
    result = subprocess.run(
        [sys.executable, "-m", __name__, work.__name__],
        env=dict(
            env,
            OTEL_EXPORTER_OTLP_ENDPOINT=endpoint,
            OTEL_EXPORTER_OTLP_TIMEOUT="1",
            NO_PROXY="127.0.0.1",
        ),
        check=False,
        capture_output=True,
        text=True,
        timeout=HUNG_TEST_GUARD,
    )
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def churn() -> None:
    counter = ot.counter(names.SENT)
    for turn in range(2):
        for i in range(MAX_SERIES * 2):
            counter.add(1, {names.SENDER: f"agent-{turn}-{i}"})
        metrics.get_meter_provider().force_flush()


def failed_queries() -> list[str]:
    parents = []
    with TemporaryDirectory() as root, ExitStack() as stack:
        urls = [f"sqlite:///{Path(root) / f'private_db_{i}'}" for i in range(3)]
        borrowed = create_engine(urls[2])
        stack.callback(borrowed.dispose)
        for target in (urls[0], urls[1], borrowed):
            engine = stack.enter_context(open_engine(target))
            with ot.operation("process agent.worker"), engine.connect() as connection:
                parents.append(trace.format_span_id(ot.current().span_id))
                with pytest.raises(OperationalError):
                    connection.exec_driver_sql(
                        "select * from private_sql where value=?", ("private_arg",)
                    )
    return parents


async def exchange() -> list[str]:
    owner, worker = Participant(), Participant()
    async with open_mesh(pinned()) as mesh:
        await owner.spawn(mesh, "owner", durable=False, can_talk_to=["worker"])
        await worker.spawn(mesh, "worker", durable=False)
        operation = uuid7()
        job = await owner.send("worker", "job", operation_id=operation)
        received = await worker.messages.get()
        replay = await owner.send("worker", "job", operation_id=operation)
        return [
            str(job.trace_id),
            str(job.message_id),
            str(received.message_id),
            str(replay.message_id),
            str(replay.trace_id),
            await worker.next(),
        ]


def outage() -> list[str]:
    return asyncio.run(exchange())


if __name__ == "__main__":
    configure_telemetry(service_name="test-host")
    work = {fn.__name__: fn for fn in (churn, failed_queries, outage)}
    print(json.dumps(work[sys.argv[1]]()))
