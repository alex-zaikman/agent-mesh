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
from tests.toolkit.provider import http_response
from tests.toolkit.vm.peer import PARTIAL_STREAM, PROMPT, RESPONSE, SECRET, vm_team


async def exercise(enabled):
    with TemporaryDirectory() as root, pytest.MonkeyPatch.context() as patch:
        async with vm_team(
            Path(root), patch, durable=True, concurrent=True, retry_delays=(0.02,)
        ) as (
            source,
            worker,
            guest,
            peer,
        ):
            guest.paths *= 2
            peer.responses.extend(
                [
                    RESPONSE,
                    http_response(PARTIAL_STREAM, content_type="text/event-stream"),
                    RESPONSE,
                    RESPONSE,
                ]
            )
            denied = await source.send("blocked", "forbidden")
            profile = await source.send(
                "worker", "refused", credential_profile="private"
            )
            guest.finish.clear()
            receipt = await source.send("worker", PROMPT)
            first = await guest.started.get()
            guest.paths.pop()
            guest.reply = False
            silent = await source.send("other", "unrelated")
            unrelated = await guest.started.get()
            guest.reply = True
            if enabled:
                await asyncio.to_thread(trace.get_tracer_provider().force_flush)
            await worker.cancel_turn(worker.active_turn_id)
            second = await guest.started.get()
            guest.finish.set()
            answer = await source.next()
            notice = (await guest.notices.get()).notice
            guest.paths.clear()
            follow = await source.send("other", "follow-up")
            next_start = await guest.started.get()
            return {
                "send": denied.code,
                "profile": profile.code,
                "same_message": first.delivery.message_id
                == second.delivery.message_id
                == receipt.message_id,
                "attempt": second.delivery.delivery_attempt,
                "reply": answer == PROMPT,
                "requests": len(peer.requests),
                "silent_notice": unrelated.delivery.message_id
                == silent.message_id
                == notice.envelope_id,
                "reason": notice.reason,
                "follow_up": next_start.delivery.message_id == follow.message_id
                and await source.next() == "follow-up",
                "extra_starts": guest.started.qsize(),
                "extra_notices": guest.notices.qsize(),
            }


async def exit_at(stage, url, enabled):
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
    if enabled:
        trace.get_tracer_provider().force_flush()
    os._exit(0)


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "metrics":
        os.environ["OTEL_TRACES_SAMPLER"] = "always_off"
    enabled = mode != "disabled"
    if enabled:
        configure_telemetry(service_name="vm-host")
    if len(sys.argv) > 2:
        asyncio.run(exit_at(sys.argv[2], sys.argv[3], enabled))
    else:
        print(json.dumps(asyncio.run(exercise(enabled))))
