"""Drive isolated exporter and abrupt exit checks without leaving a broker behind."""

import asyncio
import json
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pytest
from opentelemetry import trace

from tachles.contract.relay import OPENAI_HOST
from tachles.credentials.proxy import ProviderProxy, loopback_upstream
from tachles.sidecar.diagnostics import Diagnostics
from tachles.spawner.telemetry import configure_telemetry
from tachles.telemetry import context as ot
from tests.toolkit.vm.peer import PROMPT, RESPONSE, SECRET, vm_team


async def exercise(enabled):
    with TemporaryDirectory() as root, pytest.MonkeyPatch.context() as patch:
        async with vm_team(Path(root), patch, durable=True, retry_delays=(0.02,)) as (
            source,
            worker,
            guest,
            peer,
        ):
            peer.responses.extend([RESPONSE, RESPONSE])
            denied = await source.send("blocked", "forbidden")
            profile = await source.send(
                "worker", "refused", credential_profile="private"
            )
            guest.finish.clear()
            receipt = await source.send("worker", PROMPT)
            first = await guest.started.get()
            if enabled:
                await asyncio.to_thread(trace.get_tracer_provider().force_flush)
            await worker.cancel_turn(worker.active_turn_id)
            second = await guest.started.get()
            guest.finish.set()
            answer = await source.next()
            return [
                denied.code,
                profile.code,
                first.delivery.message_id
                == second.delivery.message_id
                == receipt.message_id,
                second.delivery.delivery_attempt,
                answer == PROMPT,
                len(peer.requests),
            ]


async def exit_at(stage, url):
    # Leave the provider and collector in the parent. No broker or guest to orphan.
    with ot.operation("attempt") as span:
        diagnostic = Diagnostics(span, uuid4(), "worker")
        proxy = ProviderProxy(
            {"OPENAI_API_KEY": SECRET},
            {OPENAI_HOST: loopback_upstream(url)},
            observations=diagnostic.observations,
        )
        port = await proxy.listen_tcp("127.0.0.1", 0)
        proxy.bind("placeholder")
        if stage == "before":
            os._exit(0)
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(
            f"POST /v1/responses HTTP/1.1\r\nHost: {OPENAI_HOST}\r\nAuthorization: Bearer placeholder\r\n\r\n".encode()
        )
        await reader.read()
        if stage == "effect":
            os._exit(0)
        writer.close()
        await writer.wait_closed()
        await proxy.close()
        diagnostic.finish(False)
    trace.get_tracer_provider().force_flush()
    os._exit(0)


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "metrics":
        os.environ["OTEL_TRACES_SAMPLER"] = "always_off"
    if mode != "disabled":
        configure_telemetry(service_name="vm-host")
    if len(sys.argv) > 2:
        asyncio.run(exit_at(mode, sys.argv[2]))
    else:
        print(json.dumps(asyncio.run(exercise(mode != "disabled"))))
