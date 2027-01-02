"""Exercise VM delivery with healthy, absent and rejecting collectors."""

import asyncio
import json
import logging
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest
from opentelemetry import trace

from tachles.logs.configure import configure
from tachles.settings.logs import LogSettings
from tachles.sidecar.notices import NoticeKind
from tachles.spawner.telemetry import configure_telemetry
from tachles.telemetry import names
from tests.toolkit.otlp import metrics_named
from tests.toolkit.provider import http_response
from tests.toolkit.vm.peer import PARTIAL_STREAM, PROMPT, RESPONSE, vm_team


def assert_turn_metrics(batches):
    def points(name, *keys):
        for metric in metrics_named(batches, name):
            for point in metric.sum.data_points:
                labels = {a.key: a.value.string_value for a in point.attributes}
                assert set(labels) == set(keys)
                yield (*(labels[k] for k in keys), point.as_int)

    assert sorted(points(names.TOKENS, names.AGENT, names.DIRECTION)) == [
        ("other", "input", 12),
        ("other", "output", 0),
        ("worker", "input", 24),
        ("worker", "output", 0),
    ]
    assert sorted(points(names.NOTICES, names.NOTICE)) == [
        (NoticeKind.TURN_FAILED, 1),
        (NoticeKind.TURN_INTERRUPTED, 1),
    ]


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
            guest.deny_first = True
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
            follow_answer = await source.next()
            while worker.active_turn_id or guest.other.active_turn_id:
                await asyncio.sleep(0)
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
                and follow_answer == "follow-up",
                "extra_starts": guest.started.qsize(),
                "extra_notices": guest.notices.qsize(),
            }


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "metrics":
        os.environ["OTEL_TRACES_SAMPLER"] = "always_off"
    settings = LogSettings(level=logging.DEBUG, otlp_level=logging.DEBUG)
    configure(settings)
    enabled = mode != "disabled"
    if enabled:
        configure_telemetry(service_name="vm-host", log_settings=settings)
    print(json.dumps(asyncio.run(exercise(enabled))))
