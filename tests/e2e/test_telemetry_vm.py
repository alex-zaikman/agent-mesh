"""Observe real VM handoff and settlement against a local hypervisor peer."""

import asyncio
import json

import pytest

from tachles.contract.relay import RelayExit
from tachles.sidecar.notices import NO_REPLY, NoticeKind
from tachles.telemetry import names
from tests.toolkit.otlp import host_process, metrics_named, receiver, trace_spans
from tests.toolkit.provider import http_response, provider_peer
from tests.toolkit.vm import export
from tests.toolkit.vm.peer import PROMPT, RESPONSE, SECRET, vm_team

pytest_plugins = ["tests.toolkit.telemetry"]


async def test_usage_is_scoped_and_redacted(tmp_path, monkeypatch, recording):
    async with vm_team(tmp_path, monkeypatch) as (source, _, guest, peer):
        peer.responses.extend([RESPONSE, RESPONSE])
        guest.paths *= 2
        receipt = await source.send("worker", PROMPT)
        assert await source.next() == PROMPT
        (span,) = await recording.ended(recording.PROCESS_WORKER, receipt.trace_id)
        assert span.attributes[names.MESSAGE] == str(receipt.message_id)
        assert span.attributes[names.INPUT] == 12
        assert span.attributes[names.OUTPUT] == 0
        (event,) = [e for e in span.events if e.name == names.RESPONSE]
        assert event.attributes[names.TOOLS] == 1
        assert sorted(p.value for p in recording.points(names.TOKENS)) == [0, 12]
        for marker in (
            SECRET,
            PROMPT,
            "response-secret",
            "tool-secret",
            "tool-canary",
            "input-canary",
            "output-canary",
        ):
            recording.assert_absent(marker)


@pytest.mark.parametrize(
    ("status", "outcome", "reason"),
    [(RelayExit.CHILD, NoticeKind.TURN_FAILED, "child"), (0, NO_REPLY, None)],
)
async def test_rejection_survives_success_and_guest_outcome(
    tmp_path, monkeypatch, recording, status, outcome, reason
):
    async with vm_team(tmp_path, monkeypatch) as (source, _, guest, peer):
        guest.paths.insert(0, "/responses")
        peer.responses.extend([http_response(b"{}", status=404), RESPONSE])
        guest.exit = status
        guest.reply = False
        receipt = await source.send("worker", "job")
        (span,) = await recording.ended(recording.PROCESS_WORKER, receipt.trace_id)
        assert span.attributes[names.GUEST_OUTCOME] == outcome
        assert span.attributes.get(names.GUEST_REASON) == reason
        (contact,) = [e for e in span.events if e.name == names.CONTACT]
        assert contact.attributes[names.HTTP_STATUS] == 404
        assert contact.attributes["success"]
        assert [
            e.attributes[names.NOTICE] for e in span.events if e.name == names.NOTICES
        ] == [NoticeKind.TURN_FAILED]


async def test_wrong_probe_has_no_provider_contact(tmp_path, monkeypatch, recording):
    async with vm_team(tmp_path, monkeypatch) as (source, _, guest, _peer):
        guest.bad_probe = True
        receipt = await source.send("worker", "job")
        (span,) = await recording.ended(recording.PROCESS_WORKER, receipt.trace_id)
        assert span.attributes[names.PHASE] == "bridge"
        assert span.attributes[names.GUEST_OUTCOME] == NoticeKind.TURN_FAILED
        assert names.CONTACT not in [e.name for e in span.events]


async def test_interruption_preserves_usage_and_separates_redelivery(
    tmp_path, monkeypatch, recording
):
    async with vm_team(tmp_path, monkeypatch, durable=True, retry_delays=(0.02,)) as (
        source,
        worker,
        guest,
        peer,
    ):
        guest.finish.clear()
        guest.paths *= 2
        peer.responses.extend(
            [
                RESPONSE,
                http_response(
                    b'data: {"type":"response.created","response":{"id":"partial"}}\n\n',
                    content_type="text/event-stream",
                ),
                RESPONSE,
                RESPONSE,
            ]
        )
        receipt = await source.send("worker", "job")
        await guest.started.get()
        first = worker.active_turn_id
        assert await worker.cancel_turn(first)
        await guest.started.get()
        second = worker.active_turn_id
        guest.finish.set()
        assert await source.next() == "job"
        a, b = await recording.ended(recording.PROCESS_WORKER, receipt.trace_id, 2)
        assert first != second
        assert [
            (
                s.attributes[names.MESSAGE],
                s.attributes[names.ATTEMPT],
                s.attributes[names.TURN],
            )
            for s in (a, b)
        ] == [
            (str(receipt.message_id), 1, str(first)),
            (str(receipt.message_id), 2, str(second)),
        ]
        assert a.attributes[names.GUEST_REASON] == "cancelled"
        assert a.attributes[names.PARTIAL]
        assert names.INPUT not in a.attributes
        assert b.attributes[names.INPUT] == 12
        assert sorted(p.value for p in recording.points(names.TOKENS)) == [0, 24]


@pytest.mark.parametrize(
    ("mode", "status"), [("disabled", 200), ("enabled", 400), ("enabled", 200)]
)
def test_export_is_independent_of_authority_and_retries(mode, status):
    with receiver(status=status) as collector:
        result = host_process(export.__name__, mode, collector.url)
    assert json.loads(result.stdout) == ["permission", "permission", True, 2, True, 2]
    assert bool(collector.requests) == (mode == "enabled")


def test_actual_otlp_has_correlated_redacted_events():
    with receiver() as collector:
        result = host_process(export.__name__, "enabled", collector.url)
    batches = collector.decode()
    spans = [
        s
        for s in trace_spans(batches)
        if any(a.key == names.TURN for a in s.attributes)
    ]
    attrs = [{a.key: a.value for a in s.attributes} for s in spans]
    assert sorted(a[names.ATTEMPT].int_value for a in attrs) == [1, 2]
    assert len({a[names.TURN].string_value for a in attrs}) == 2
    assert len({a[names.MESSAGE].string_value for a in attrs}) == 1
    assert len({a[names.TASK].string_value for a in attrs}) == 1
    assert [e.name for s in spans for e in s.events if e.name == names.RESPONSE] == [
        names.RESPONSE
    ] * 2
    assert metrics_named(batches, names.TOKENS)
    for marker in (
        SECRET,
        PROMPT,
        "response-secret",
        "tool-secret",
        "tool-canary",
        "input-canary",
        "output-canary",
    ):
        assert marker not in result.stderr
        assert all(
            marker.encode() not in batch.SerializeToString() for batch in batches
        )


@pytest.mark.parametrize(
    ("stage", "contacts", "exports"),
    [("before", 0, 0), ("effect", 1, 0), ("export", 1, 1)],
)
async def test_process_loss_does_not_create_or_replay_usage(stage, contacts, exports):
    with receiver() as collector:
        async with provider_peer() as peer:
            peer.responses.extend([RESPONSE, RESPONSE])
            await asyncio.to_thread(
                host_process, export.__name__, stage, collector.url, peer.url
            )
            assert len(peer.requests) == contacts
            assert len(trace_spans(collector.decode())) == exports
            await asyncio.to_thread(
                host_process, export.__name__, "export", collector.url, peer.url
            )
            assert len(peer.requests) == contacts + 1
    spans = trace_spans(collector.decode())
    assert (
        len(
            {
                a.value.string_value
                for s in spans
                for a in s.attributes
                if a.key == names.TURN
            }
        )
        == exports + 1
    )
    assert [
        a.value.int_value for s in spans for a in s.attributes if a.key == names.INPUT
    ] == [12] * (exports + 1)


def test_unsampled_turns_still_report_known_metrics():
    with receiver() as collector:
        host_process(export.__name__, "metrics", collector.url)
    batches = collector.decode()
    assert not trace_spans(batches)
    assert (
        max(
            point.as_int
            for metric in metrics_named(batches, names.TOKENS)
            for point in metric.sum.data_points
        )
        == 24
    )
