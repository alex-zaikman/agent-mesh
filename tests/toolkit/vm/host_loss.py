"""Restart a trusted VM host against the same task and allocation journals."""

from __future__ import annotations

import asyncio
import json
import os
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import UUID

import pytest
from opentelemetry import trace

from tachles.contract import presets
from tachles.contract.protocol import Received
from tachles.contract.spawn import SpawnContract
from tachles.runtimes.vfkit import Job
from tachles.runtimes.vm_owner import Outcome
from tachles.settings.sidecar import SidecarSettings
from tachles.sidecar.notices import NO_REPLY
from tachles.sidecar.service import serve, serve_supervised
from tachles.sidecar.tasks import open_tasks
from tachles.spawner.paths import socket_path
from tachles.spawner.telemetry import configure_telemetry
from tachles.telemetry import names
from tests.toolkit.otlp import host_process, trace_spans
from tests.toolkit.vm.peer import RESPONSE, local_vm


async def run_host(root, broker, collector, mode, stage):
    with socket_path() as path:
        result = await asyncio.to_thread(
            host_process,
            __name__,
            mode,
            collector.url,
            stage,
            str(root),
            broker.url,
            str(path),
        )
    return json.loads(result.stdout)


@asynccontextmanager
async def lost_host(root, broker, collector, mode, stage):
    record = await run_host(root, broker, collector, mode, stage)
    job = Job(root / "worker", UUID(record["turn"]).hex)
    try:
        if stage in ("before", "effect"):
            # The local guest died with the host. Its external owner confirms exit.
            assert job.directory.is_dir()
            job.receipt.write_text(Outcome.EXITED.receipt(job.attempt))
        yield record
        assert not job.directory.exists()
        assert not job.sockets.exists()
    finally:
        job.remove()


def usage(collector):
    records = []
    for span in trace_spans(collector.decode()):
        attrs = {a.key: a.value for a in span.attributes}
        if names.TURN in attrs:
            records.append(
                (
                    attrs[names.TURN].string_value,
                    attrs[names.MESSAGE].string_value,
                    attrs[names.INPUT].int_value,
                    attrs[names.GUEST_OUTCOME].string_value,
                )
            )
    return records


async def host(enabled: bool, stage: str, root: Path, url: str, path: Path) -> None:
    prior = root / "delivery"
    deliveries = asyncio.Queue()
    with pytest.MonkeyPatch.context() as patch:
        async with (
            local_vm(root, patch, True) as (guest, peer, factory),
            open_tasks(
                root,
                default_conversation=presets.request_reply(),
                on_message=lambda _, item: deliveries.put_nowait(item),
            ) as tasks,
            serve(SpawnContract("source", ["worker"]), path, url, tasks=tasks),
            serve_supervised(
                SpawnContract("worker", ["source"]),
                path,
                url,
                factory("worker"),
                settings=SidecarSettings(reply_required=True),
                on_notice=guest.notices.put_nowait,
                tasks=tasks,
            ) as worker,
        ):
            if stage == "restart":
                old = Received.model_validate_json(prior.read_bytes())
                assert not tasks.answered("worker", old)
            if stage == "before":
                guest.paths.clear()
            guest.reply = stage == "restart"
            guest.finish.clear()
            peer.responses.append(RESPONSE)
            receipt = await tasks.start_task("source", "worker", stage)
            work = await guest.started.get()
            delivery = await deliveries.get()
            assert work.delivery.message_id == receipt.message_id == delivery.id
            turn = worker.active_turn_id
            assert turn is not None
            if stage != "restart":
                prior.write_text(delivery.model_dump_json())
            if stage in ("export", "restart"):
                guest.finish.set()
                while worker.active_turn_id:
                    await asyncio.sleep(0)
                if stage == "export":
                    assert guest.notices.get_nowait().reason == NO_REPLY
                else:
                    assert tasks.answered("worker", delivery)
                    assert not tasks.answered("worker", old)
                if enabled:
                    assert trace.get_tracer_provider().force_flush()
            print(
                json.dumps(
                    {
                        "turn": str(turn),
                        "message": str(delivery.id),
                        "contacts": len(peer.requests),
                    }
                ),
                flush=True,
            )
            if stage != "restart":
                os._exit(0)


if __name__ == "__main__":
    _, mode, stage, root, url, path = sys.argv
    if mode == "enabled":
        configure_telemetry(service_name="vm-host")
    asyncio.run(host(mode == "enabled", stage, Path(root), url, Path(path)))
