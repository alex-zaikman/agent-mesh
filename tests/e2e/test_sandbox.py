"""Exercise dedicated dispatch and cleanup over real NATS and gRPC."""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path

import grpc
import pytest

from tachles.contract.protocol import FailureCode, Reason, Refused, SendReceipt
from tachles.contract.relay import RelayExit
from tachles.settings.sidecar import SidecarSettings
from tachles.settings.wire import WireSettings
from tachles.sidecar.notices import NO_REPLY
from tachles.spawner import (
    AgentNameInUse,
    AgentNotice,
    Mesh,
    NoticeKind,
    ProfileRefused,
    SpawnContract,
    UnresolvedAllocation,
    open_mesh,
    presets,
)
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.clock import loop_clock
from tests.toolkit.databases import assert_turn_trace
from tests.toolkit.grants import PROFILE, PROVIDER
from tests.toolkit.meshes import (
    Participant,
    assert_delivery_notice,
    hold_task_commit,
    require_receipt,
)
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.sandboxes import WORKSPACE, compute
from tests.toolkit.servers import pinned

WORKER = SpawnContract("worker", can_talk_to=("source",))


class TestDedicatedTurns:
    async def test_relay_start_carries_the_admitted_grant(
        self, mesh: Mesh, tmp_path: Path
    ) -> None:
        grant = presets.notification()
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            compute(tmp_path) as (peer, factory),
        ):
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(WORKER, factory)
            await source.send("worker", "work", delegates={"worker": grant})
            start = await peer.started.get()

            assert start.delivery.grant == grant
            await worker.stop()

    async def test_profile_only_on_approved_opening(
        self, mesh: Mesh, tmp_path: Path
    ) -> None:
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            compute(tmp_path, profiles={PROFILE: PROVIDER}) as (peer, factory),
        ):
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(WORKER, factory)
            peer.ready.clear()
            peer.revoked.clear()
            receipt = await source.send(
                "worker", "approved", credential_profile=PROFILE
            )
            name = await peer.attached.get()
            assert (list(peer.resources[name].spec.providers), peer.executions) == (
                [PROVIDER],
                0,
            )
            peer.ready.set()
            assert await source.next() == "approved"
            assert await peer.detached.get() == name
            await source.send("worker", "ordinary")
            assert peer.stopped.empty()
            peer.revoked.set()
            assert await peer.deleted.get() == name
            assert await source.next() == "ordinary"
            assert await peer.deleted.get() != name
            assert peer.attached.empty()
            await worker.stop()
            replay = await source.send(
                "worker",
                "approved",
                credential_profile=PROFILE,
                operation_id=receipt.operation_id,
            )
            assert isinstance(replay, SendReceipt) and isinstance(receipt, SendReceipt)
            assert replay.message_id == receipt.message_id
            changed = await source.send(
                "worker", "approved", operation_id=receipt.operation_id
            )
            assert isinstance(changed, Refused) and changed.code == Reason.CONFLICT
            refused = await source.send("worker", "new", credential_profile=PROFILE)
            assert isinstance(refused, Refused) and refused.code == Reason.PERMISSION

    async def test_queued_profile_switch_waits_for_revocation(
        self, mesh: Mesh, tmp_path: Path
    ) -> None:
        profiles = {PROFILE: PROVIDER, "reports": "report-reader"}
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            compute(tmp_path, profiles=profiles) as (peer, factory),
        ):
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(WORKER, factory)
            peer.revoked.clear()
            await source.send("worker", "first", credential_profile=PROFILE)
            first = await peer.attached.get()
            assert await source.next() == "first"
            await peer.observing_detach.wait()

            queued = await source.send("worker", "second", credential_profile="reports")
            assert isinstance(queued, SendReceipt)
            replay = await source.send(
                "worker",
                "second",
                credential_profile="reports",
                operation_id=queued.operation_id,
            )
            assert (
                isinstance(replay, SendReceipt)
                and replay.message_id == queued.message_id
            )
            changed = await source.send(
                "worker",
                "second",
                credential_profile=PROFILE,
                operation_id=queued.operation_id,
            )
            assert isinstance(changed, Refused) and changed.code == Reason.CONFLICT
            assert peer.lookups == [(factory.workspace, PROVIDER)]
            assert peer.stopped.empty()
            peer.ready.clear()
            peer.revoked.set()
            second = await peer.attached.get()
            assert first != second and peer.deleted.get_nowait() == first
            assert list(peer.resources[second].spec.providers) == [profiles["reports"]]
            peer.ready.set()
            assert await source.next() == "second"
            assert await peer.deleted.get() == second
            await worker.stop()
            assert peer.lookups == [
                (factory.workspace, name) for name in profiles.values()
            ]
            assert (peer.detached.get_nowait(), peer.detached.get_nowait()) == (
                first,
                second,
            )
            assert peer.executions == 2

    async def test_profile_guidance_respects_route_and_replay(
        self, mesh: Mesh, tmp_path: Path
    ) -> None:
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            compute(tmp_path, profiles={PROFILE: PROVIDER}) as (peer, factory),
        ):
            source = Participant()
            await source.spawn(
                mesh,
                "source",
                durable=False,
                can_talk_to=["worker", "local", "offline"],
            )
            await Participant().spawn(mesh, "local", durable=False)
            worker = await mesh.spawn(WORKER, factory)
            blocked = await source.send(
                "blocked", "request", credential_profile=PROFILE
            )
            assert type(blocked) is Refused and blocked.code == Reason.PERMISSION
            offline = await source.send(
                "offline", "request", credential_profile=PROFILE
            )
            assert (
                isinstance(offline, ProfileRefused)
                and "running worker" in offline.detail
            )
            local = await source.send("local", "request", credential_profile=PROFILE)
            assert (
                isinstance(local, ProfileRefused) and "dedicated worker" in local.detail
            )
            typo = await source.send("worker", "request", credential_profile="typo")
            assert isinstance(typo, ProfileRefused) and "profile name" in typo.detail
            assert not peer.lookups and peer.created.empty()
            await source.send(
                "worker",
                "request",
                credential_profile=PROFILE,
                operation_id=typo.operation_id,
            )
            assert await source.next() == "request"
            await peer.deleted.get()
            await worker.stop()

    async def test_removed_approval_terminates_queued_delivery(
        self, tmp_path: Path, broker_relay: BrokerRelay
    ) -> None:
        contract = SpawnContract("worker", durable=True, can_talk_to=["source"])
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            compute(tmp_path, profiles={PROFILE: PROVIDER}) as (peer, factory),
            open_mesh(pinned(jetstream=True)) as mesh,
        ):
            peer.finish.clear()
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(contract, factory)
            await source.send("worker", "busy")
            await peer.started.get()
            await source.send("worker", "approved", credential_profile=PROFILE)
            await worker.stop()
            async with compute(tmp_path) as (replacement, plain):
                worker = await mesh.spawn(contract, plain)
                await broker_relay.terminated.wait()
                assert replacement.attached.empty()
                await source.send("worker", "next")
                assert await source.next() == "next"
                await worker.stop()

    @pytest.mark.parametrize(
        ("outcome", "reason"),
        [
            (grpc.StatusCode.NOT_FOUND, "ProviderNotFound"),
            (grpc.StatusCode.PERMISSION_DENIED, "ProviderLookupDenied"),
            (grpc.StatusCode.UNAUTHENTICATED, "ProviderLookupDenied"),
            (grpc.StatusCode.UNAVAILABLE, "ProviderLookupFailed"),
            (("another-workspace", PROVIDER), "ProviderLookupFailed"),
            ((WORKSPACE, "another-provider"), "ProviderLookupFailed"),
        ],
    )
    async def test_provider_lookup_failure_before_allocation(
        self,
        mesh: Mesh,
        tmp_path: Path,
        outcome: grpc.StatusCode | tuple[str, str],
        reason: str,
    ) -> None:
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            compute(tmp_path, profiles={PROFILE: PROVIDER}) as (peer, factory),
        ):
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            notices = asyncio.Queue()
            worker = await mesh.spawn(WORKER, factory, on_notice=notices.put_nowait)
            peer.next_lookup = outcome
            receipt = await source.send("worker", "first", credential_profile=PROFILE)
            assert isinstance(receipt, SendReceipt)
            event = await notices.get()
            assert_delivery_notice(event, NoticeKind.TURN_FAILED, receipt)
            assert event.notice.reason == reason
            assert peer.created.empty()
            await source.send("worker", "ordinary")
            assert await source.next() == "ordinary"
            await peer.deleted.get()
            await source.send("worker", "corrected", credential_profile=PROFILE)
            assert await source.next() == "corrected"
            await peer.deleted.get()
            assert peer.lookups == [(factory.workspace, PROVIDER)] * 2
            await worker.stop()

    async def test_durable_lookup_failure_then_cancel_before_ready(
        self, tmp_path: Path, broker_relay: BrokerRelay
    ) -> None:
        store = tmp_path / "broker"
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            compute(tmp_path, profiles={PROFILE: PROVIDER}) as (peer, factory),
            open_mesh(
                pinned(jetstream=True, store_dir=store),
                settings=SidecarSettings(retry_delays=(0.02,)),
            ) as mesh,
        ):
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            notices = asyncio.Queue()
            worker = await mesh.spawn(
                SpawnContract("worker", durable=True, can_talk_to=["source"]),
                factory,
                on_notice=notices.put_nowait,
            )
            peer.next_lookup = grpc.StatusCode.NOT_FOUND
            await source.send("worker", "missing", credential_profile=PROFILE)
            await broker_relay.terminated.wait()
            assert (await notices.get()).notice.reason == "ProviderNotFound"
            assert peer.created.empty() and broker_relay.retries == 0

            peer.ready.clear()
            peer.next_lookup = grpc.StatusCode.UNAVAILABLE
            receipt = await source.send("worker", "retry", credential_profile=PROFILE)
            assert isinstance(receipt, SendReceipt)
            failed = await notices.get()
            assert_delivery_notice(failed, NoticeKind.TURN_FAILED, receipt)
            assert failed.notice.reason == "ProviderLookupFailed"
            cancelled = await peer.attached.get()
            attempt = worker.active_turn_id
            assert await worker.cancel_turn(attempt)
            interrupted = await notices.get()
            assert_delivery_notice(interrupted, NoticeKind.TURN_INTERRUPTED, receipt)
            assert peer.detached.get_nowait() == peer.deleted.get_nowait() == cancelled
            assert peer.executions == 0
            replacement = await peer.attached.get()
            assert replacement != cancelled
            assert not await worker.cancel_turn(attempt)
            peer.ready.set()
            assert await source.next() == "retry"
            delivery = (await peer.started.get()).delivery
            assert (
                delivery.message_id,
                delivery.delivery_attempt,
                broker_relay.retries,
            ) == (receipt.message_id, 3, 2)
            assert await peer.deleted.get() == replacement
            await worker.stop()
            assert peer.detached.get_nowait() == replacement
            assert peer.lookups == [(factory.workspace, PROVIDER)] * 4
            assert peer.executions == 1
        assert_turn_trace(store, tmp_path, receipt, {cancelled, replacement})

    async def test_cancel_pending_grant_before_relay(
        self, tmp_path: Path, mesh: Mesh
    ) -> None:
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            compute(tmp_path, profiles={PROFILE: PROVIDER}, auth_profile=PROFILE) as (
                peer,
                factory,
            ),
        ):
            await factory.prepare_auth_volume("worker")
            peer.ready.clear()
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            notices = asyncio.Queue()
            worker = await mesh.spawn(WORKER, factory, on_notice=notices.put_nowait)
            receipt = await source.send("worker", "cancel", credential_profile=PROFILE)
            assert isinstance(receipt, SendReceipt)
            name = await peer.attached.get()
            assert await worker.cancel_turn(worker.active_turn_id)
            event = await notices.get()
            assert_delivery_notice(event, NoticeKind.TURN_INTERRUPTED, receipt)
            assert (
                await peer.detached.get(),
                await peer.deleted.get(),
                peer.executions,
            ) == (name, name, 0)
            await worker.stop()

    async def test_changed_receipt_during_probe_prevents_guest_start(
        self, mesh: Mesh, tmp_path: Path
    ) -> None:
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            compute(tmp_path, profiles={PROFILE: PROVIDER}) as (peer, factory),
        ):
            peer.probe.clear()
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            notices = asyncio.Queue()
            worker = await mesh.spawn(WORKER, factory, on_notice=notices.put_nowait)
            receipt = await source.send("worker", "work", credential_profile=PROFILE)
            assert isinstance(receipt, SendReceipt)
            await peer.preparing.wait()
            (attachment,) = peer.receipts.values()
            attachment.provider = "unexpected-provider"
            peer.probe.set()

            name = await peer.deleted.get()
            assert peer.started.empty() and peer.detached.get_nowait() == name
            assert_delivery_notice(await notices.get(), NoticeKind.TURN_FAILED, receipt)
            await worker.stop()

    async def test_expiry_during_profiled_commit_withdraws_charge(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO, logger="tachles.sidecar.tasks")
        settings = SidecarSettings(turn_timeout=5)
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            compute(tmp_path, profiles={PROFILE: PROVIDER}, auth_profile=PROFILE) as (
                peer,
                factory,
            ),
            open_mesh(pinned(), settings=settings) as mesh,
        ):
            await factory.prepare_auth_volume("worker")
            peer.probe.clear()
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(WORKER, factory)
            with loop_clock() as clock:
                await source.send("worker", "expire", credential_profile=PROFILE)
                await peer.preparing.wait()
                async with hold_task_commit(mesh) as writing:
                    peer.probe.set()
                    await writing.wait()
                    clock.advance(settings.turn_timeout)
                    assert await peer.detached.get() == await peer.created.get()
                await peer.deleted.get()
            assert peer.started.empty()
            await worker.stop()
        assert [
            (r.turns, r.wakes) for r in caplog.records if r.msg == "task summary"
        ] == [(0, 0)]

    async def test_one_launch_replies_twice_in_distinct_sandboxes(
        self, mesh: Mesh, tmp_path: Path
    ) -> None:
        async with compute(tmp_path) as (peer, factory):
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(WORKER, factory)
            first = await source.send("worker", "first")
            second = await source.send("worker", "second")
            assert [await source.next(), await source.next()] == ["first", "second"]
            assert [
                (await source.messages.get()).in_reply_to,
                (await source.messages.get()).in_reply_to,
            ] == [first.message_id, second.message_id]
            names = [await peer.created.get(), await peer.created.get()]
            assert len(set(names)) == 2
            assert [await peer.deleted.get(), await peer.deleted.get()] == names
            await worker.stop()

    async def test_cancel_before_admission_and_ignore_delayed_cancel(
        self, mesh: Mesh, tmp_path: Path
    ) -> None:
        async with compute(tmp_path) as (peer, factory):
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            peer.probe.clear()
            worker = await mesh.spawn(WORKER, factory)
            await source.send("worker", "cancel")
            name = await peer.created.get()
            await peer.preparing.wait()
            attempt = worker.active_turn_id
            assert await worker.cancel_turn(attempt)
            assert await peer.deleted.get() == name
            peer.probe.set()
            await source.send("worker", "keep")
            assert (await peer.started.get()).payload == '"keep"'
            assert not await worker.cancel_turn(attempt)
            assert await source.next() == "keep"
            await peer.deleted.get()
            await worker.stop()

    async def test_expiry_stops_compute_before_a_held_send_drains(
        self, tmp_path: Path
    ) -> None:
        settings = SidecarSettings(turn_timeout=5, reply_required=True)
        async with (
            compute(tmp_path) as (peer, factory),
            open_mesh(pinned(), settings=settings) as mesh,
        ):
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            notices = asyncio.Queue()
            worker = await mesh.spawn(WORKER, factory, on_notice=notices.put_nowait)
            peer.finish.clear()
            with loop_clock() as clock:
                sent = require_receipt(await source.send("worker", "hung"))
                await peer.started.get()
                attempt = worker.active_turn_id
                async with hold_task_commit(mesh) as writing:
                    peer.finish.set()
                    await writing.wait()
                    clock.advance(settings.turn_timeout)
                    assert await peer.stopped.get() == await peer.created.get()
                    assert not await worker.cancel_turn(attempt)
                    assert notices.empty()
                event = await notices.get()
                assert_delivery_notice(event, NoticeKind.TURN_INTERRUPTED, sent)
                assert event.notice.reply_owed is True
                await peer.deleted.get()
            await source.send("worker", "next")
            await peer.started.get()
            assert not await worker.cancel_turn(attempt)
            assert await source.next() == "next"
            await worker.stop()

    async def test_duplicate_cancel_joins_cleanup_before_next_turn(
        self, mesh: Mesh, tmp_path: Path
    ) -> None:
        async with compute(tmp_path) as (peer, factory):
            peer.finish.clear()
            peer.delete.clear()
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(WORKER, factory)
            await source.send("worker", "cancel")
            await peer.started.get()
            attempt = worker.active_turn_id
            await source.send("worker", "next")
            cancel = asyncio.create_task(worker.cancel_turn(attempt))
            name = await peer.stopped.get()
            again = asyncio.create_task(worker.cancel_turn(attempt))
            assert (list(peer.resources), cancel.done()) == ([name], False)
            peer.finish.set()
            peer.delete.set()
            assert await asyncio.gather(cancel, again) == [True, True]
            assert await source.next() == "next"
            await peer.deleted.get()
            await peer.deleted.get()
            await worker.stop()

    @pytest.mark.parametrize(
        ("fault", "reason", "status", "starts"),
        [
            ("broken", "SandboxError", None, 0),
            ("truncated", "ProtocolError", None, 1),
            ("nonzero", "RelayFailure", RelayExit.CHILD, 1),
            ("missing", "SandboxError", None, 1),
            ("lost", "AioRpcError", None, 1),
            ("premature", "SandboxError", None, 1),
        ],
    )
    @pytest.mark.parametrize("profile", [None, PROFILE])
    async def test_bridge_failure_is_not_success(
        self,
        profile: str | None,
        mesh: Mesh,
        tmp_path: Path,
        fault: str,
        reason: str,
        status: int | None,
        starts: int,
    ) -> None:
        async with compute(
            tmp_path, profiles={PROFILE: PROVIDER}, auth_profile=PROFILE
        ) as (peer, factory):
            await factory.prepare_auth_volume("worker")
            peer.relay = fault
            notices = asyncio.Queue()
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(WORKER, factory, on_notice=notices.put_nowait)
            await source.send("worker", credential_profile=profile, text="test")
            await peer.deleted.get()
            notice = (await notices.get()).notice
            assert (
                notice.kind,
                notice.reason,
                notice.status,
                peer.started.qsize(),
            ) == (NoticeKind.TURN_FAILED, reason, status, starts)
            await worker.stop()

    @pytest.mark.parametrize("profile", [None, PROFILE])
    async def test_cancel_stops_compute_while_a_guest_send_is_draining(
        self, profile: str | None, mesh: Mesh, tmp_path: Path
    ) -> None:
        async with (
            compute(tmp_path, profiles={PROFILE: PROVIDER}) as (peer, factory),
            asyncio.timeout(HUNG_TEST_GUARD),
        ):
            peer.finish.clear()
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(WORKER, factory)
            await source.send("worker", credential_profile=profile, text="cancel")
            await peer.started.get()
            attempt = worker.active_turn_id
            async with asyncio.TaskGroup() as group, hold_task_commit(mesh) as writing:
                peer.finish.set()
                await writing.wait()
                cancelled = group.create_task(worker.cancel_turn(attempt))
                assert await peer.stopped.get() == await peer.created.get()
                assert worker.active_turn_id == attempt and not cancelled.done()
            assert cancelled.result() and source.messages.empty()
            assert (peer.deleted.qsize(), peer.stopped.qsize()) == (1, 0)
            await worker.stop()

    async def test_cleanup_failure_after_reply_reports_exit_to_observer(
        self, mesh: Mesh, tmp_path: Path
    ) -> None:
        async with (
            compute(tmp_path) as (peer, factory),
            asyncio.timeout(HUNG_TEST_GUARD),
        ):
            peer.stop_failed = True
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            notices = asyncio.Queue()
            worker = await mesh.spawn(WORKER, factory, on_notice=notices.put_nowait)
            await source.send("worker", "done")
            assert await source.next() == "done"
            notice = (await notices.get()).notice
            assert (notice.kind, notice.reason) == (
                NoticeKind.SIDECAR_EXITED,
                UnresolvedAllocation.__name__,
            )
            with pytest.raises(UnresolvedAllocation):
                await worker.stop()
            peer.stop_failed = False
            await factory.reconcile(WORKER.name)

    async def test_unconfirmed_stop_retains_launch_until_recovery(
        self, tmp_path: Path
    ) -> None:
        async with compute(tmp_path) as (peer, factory):
            peer.stop_failed = True
            peer.finish.clear()
            async with open_mesh(pinned()) as mesh:
                source = Participant()
                await source.spawn(
                    mesh, "source", durable=False, can_talk_to=["worker"]
                )
                worker = await mesh.spawn(WORKER, factory)
                await source.send("worker", "cancel")
                await peer.started.get()
                with pytest.raises(UnresolvedAllocation):
                    await worker.cancel_turn(worker.active_turn_id)
                with pytest.raises(UnresolvedAllocation):
                    await worker.stop()
                assert not worker.retry_runtime()
                with pytest.raises(AgentNameInUse):
                    await mesh.spawn(WORKER, Participant().start)
                await Participant().spawn(mesh, "other", durable=False)
            peer.stop_failed = False
            await factory.reconcile(WORKER.name)
            assert peer.resources == {}

    @pytest.mark.parametrize(("profile", "grants"), [(None, 0), (PROFILE, 2)])
    async def test_durable_retry_allocates_after_cancel_and_reuses_delivery(
        self,
        profile: str | None,
        grants: int,
        tmp_path: Path,
        broker_relay: BrokerRelay,
    ) -> None:
        async with (
            compute(tmp_path, profiles={PROFILE: PROVIDER}, auth_profile=PROFILE) as (
                peer,
                factory,
            ),
            open_mesh(
                pinned(jetstream=True), settings=SidecarSettings(retry_delays=(0.02,))
            ) as mesh,
        ):
            await factory.prepare_auth_volume("worker")
            peer.finish.clear()
            source = Participant()
            await source.spawn(mesh, "source", can_talk_to=["worker"])
            worker = await mesh.spawn(
                SpawnContract("worker", durable=True, can_talk_to=["source"]), factory
            )
            receipt = await source.send(
                "worker", credential_profile=profile, text="repeat"
            )
            first = await peer.started.get()
            original = worker.active_turn_id
            assert await worker.cancel_turn(original)
            second = await peer.started.get()
            assert broker_relay.retries == 1
            assert worker.active_turn_id != original
            assert not await worker.cancel_turn(original)
            peer.finish.set()
            assert (
                first.delivery.message_id,
                second.delivery.message_id,
                second.delivery.delivery_attempt,
                await source.next(),
            ) == (receipt.message_id, receipt.message_id, 2, "repeat")
            await peer.deleted.get()
            await peer.deleted.get()
            assert peer.attached.qsize() == peer.detached.qsize() == grants
            await worker.stop()

    async def test_wait_management_stale_parent_and_denied_route_preserve_reply(
        self, mesh: Mesh, tmp_path: Path
    ) -> None:
        async with compute(tmp_path) as (peer, factory):
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            peer.relay = "restricted"
            worker = await mesh.spawn(WORKER, factory)
            await source.send(
                "worker", "allowed", delegates={"worker": presets.request_reply()}
            )
            assert await source.next() == "allowed"
            await peer.deleted.get()
            wait, manage, stale, denied = peer.restrictions
            assert [(r.id, r.code) for r in (wait, manage, stale)] == [
                (2, FailureCode.INVALID_REQUEST),
                (3, FailureCode.INVALID_REQUEST),
                (4, FailureCode.INVALID_REQUEST),
            ]
            assert denied.receipt.code == Reason.PERMISSION
            await worker.stop()

    @pytest.mark.parametrize("profile", [None, PROFILE])
    async def test_setup_timeout_withdraws_unclaimed_head(
        self, profile: str | None, tmp_path: Path
    ) -> None:
        settings = SidecarSettings(turn_timeout=5)
        async with (
            compute(tmp_path, profiles={PROFILE: PROVIDER}) as (peer, factory),
            open_mesh(pinned(), settings=settings) as mesh,
        ):
            peer.probe.clear()
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(WORKER, factory)
            with loop_clock() as clock:
                await source.send("worker", credential_profile=profile, text="expired")
                await peer.preparing.wait()
                clock.advance(settings.turn_timeout)
                await peer.deleted.get()
            peer.probe.set()
            await source.send("worker", "next")
            assert (await source.next(), peer.started.qsize()) == ("next", 1)
            await worker.stop()

    async def test_lost_ack_during_blocked_deletion_keeps_next_turn_exclusive(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        broker_relay: BrokerRelay,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        monkeypatch.setenv(WireSettings.env_var("io_timeout"), "0.5")
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            compute(tmp_path) as (peer, factory),
            open_mesh(pinned(jetstream=True)) as mesh,
        ):
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(SpawnContract("worker", durable=True), factory)
            peer.relay = "silent"
            peer.finish.clear()
            peer.delete.clear()
            try:
                first = await source.send("worker", "one")
                assert (
                    await peer.started.get()
                ).delivery.message_id == first.message_id
                lost = broker_relay.lose_next_response()
                peer.finish.set()
                await lost.wait()
                await peer.stopped.get()
                second = await source.send("worker", "two")
                assert peer.executions == 1
            finally:
                peer.delete.set()
            await peer.deleted.get()
            assert (await peer.started.get()).delivery.message_id == second.message_id
            await peer.deleted.get()
            assert "Settlement uncertain" in caplog.text
            await worker.stop()

    async def test_closed_relay_withdraws_admission_before_charging(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO, logger="tachles.sidecar.tasks")
        async with compute(tmp_path) as (peer, factory), open_mesh(pinned()) as mesh:
            peer.relay = "disconnected"
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(WORKER, factory)
            receipt = await source.send("worker", "test")
            await peer.deleted.get()
            await worker.stop()
        assert [
            (record.task_id, record.turns, record.wakes)
            for record in caplog.records
            if record.msg == "task summary"
        ] == [(str(receipt.task_id), 0, 0)]

    async def test_unanswered_send_prevents_success_on_zero_exit(
        self, tmp_path: Path
    ) -> None:
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            compute(tmp_path) as (peer, factory),
            open_mesh(
                pinned(jetstream=True), settings=SidecarSettings(retry_delays=(0.01,))
            ) as mesh,
        ):
            notices: list[AgentNotice] = []
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(
                SpawnContract("worker", durable=True, can_talk_to=["source"]),
                factory,
                on_notice=notices.append,
            )
            peer.relay = "unfinished"
            peer.delete.clear()
            try:
                receipt = await source.send("worker", "test")
                await peer.stopped.get()
                assert [
                    event.notice.kind
                    for event in notices
                    if event.notice.envelope_id == receipt.message_id
                ] == [NoticeKind.TURN_FAILED]
                peer.relay = "silent"
            finally:
                peer.delete.set()
            first, retry = await peer.started.get(), await peer.started.get()
            assert (
                first.delivery.message_id,
                retry.delivery.message_id,
                retry.delivery.delivery_attempt,
            ) == (receipt.message_id, receipt.message_id, 2)
            await peer.deleted.get()
            await peer.deleted.get()
            await worker.stop()

    async def test_silent_guest_reports_no_reply_where_replies_are_required(
        self, tmp_path: Path
    ) -> None:
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            compute(tmp_path) as (peer, factory),
            open_mesh(pinned(), settings=SidecarSettings(reply_required=True)) as mesh,
        ):
            notices: asyncio.Queue[AgentNotice] = asyncio.Queue()
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(WORKER, factory, on_notice=notices.put_nowait)
            peer.relay = "silent"
            receipt = require_receipt(await source.send("worker", "work"))
            event = await notices.get()
            assert_delivery_notice(event, NoticeKind.TURN_FAILED, receipt)
            assert event.notice.reason == NO_REPLY
            await worker.stop()

    async def test_cleanup_after_delivery_deadline_leaves_work_pending(
        self, tmp_path: Path, broker_relay: BrokerRelay
    ) -> None:
        settings = SidecarSettings(turn_timeout=5, retry_delays=(60,))
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            compute(tmp_path) as (peer, factory),
            open_mesh(pinned(jetstream=True), settings=settings) as mesh,
        ):
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(SpawnContract("worker", durable=True), factory)
            peer.relay = "silent"
            peer.finish.clear()
            peer.delete.clear()
            with loop_clock() as clock:
                await source.send("worker", "cancel")
                await peer.started.get()
                async with asyncio.TaskGroup() as group:
                    group.create_task(worker.cancel_turn(worker.active_turn_id))
                    await peer.stopped.get()
                    clock.advance(settings.turn_timeout)
                    peer.delete.set()
                peer.finish.set()
                following = await source.send("worker", "next")
                assert (
                    await peer.started.get()
                ).delivery.message_id == following.message_id
                assert broker_relay.retries == 0
                await peer.deleted.get()
                await peer.deleted.get()
            await worker.stop()

    @pytest.mark.parametrize(
        ("next_profile", "mounted"),
        [(PROFILE, True), ("alias", False), ("other", False), (None, False)],
    )
    async def test_auth_volume_waits_for_cleanup_and_exact_profile(
        self, mesh: Mesh, tmp_path: Path, next_profile: str | None, mounted: bool
    ) -> None:
        profiles = {PROFILE: PROVIDER, "alias": PROVIDER, "other": "another"}
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            compute(tmp_path, profiles=profiles, auth_profile=PROFILE) as (
                peer,
                factory,
            ),
        ):
            details = await factory.prepare_auth_volume("worker")
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(WORKER, factory)
            peer.stop.clear()
            peer.delete.clear()
            try:
                await source.send("worker", "first", credential_profile=PROFILE)
                assert await source.next() == "first"
                await peer.stopping.wait()
                first = await peer.created.get()
                config = peer.resources[first].spec.template.driver_config
                assert config == {
                    "docker": {
                        "mounts": [
                            {
                                "type": "volume",
                                "source": details.name,
                                "target": details.target,
                                "read_only": False,
                            }
                        ]
                    }
                }
                peer.probe.clear()
                peer.provider_version += 1
                await source.send("worker", "second", credential_profile=next_profile)
                assert peer.created.empty()
                peer.stop.set()
                assert await peer.stopped.get() == first
                assert peer.created.empty()
                peer.delete.set()
                second = await peer.created.get()
                assert peer.deleted.get_nowait() == first
                actual = peer.resources[second].spec.template.driver_config
                assert actual in (config, {})
                assert bool(actual) == mounted
            finally:
                peer.stop.set()
                peer.delete.set()
                peer.probe.set()
            assert await source.next() == "second"
            assert await peer.deleted.get() == second
            await worker.stop()

    @pytest.mark.parametrize("field", ["provider_id", "provider_resource_version"])
    async def test_final_provider_change_revokes_before_start(
        self, mesh: Mesh, tmp_path: Path, field: str
    ) -> None:
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            compute(tmp_path, profiles={PROFILE: PROVIDER}, auth_profile=PROFILE) as (
                peer,
                factory,
            ),
        ):
            await factory.prepare_auth_volume("worker")
            peer.probe.clear()
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            notices = asyncio.Queue()
            worker = await mesh.spawn(WORKER, factory, on_notice=notices.put_nowait)
            receipt = await source.send("worker", "work", credential_profile=PROFILE)
            await peer.preparing.wait()
            (attachment,) = peer.receipts.values()
            attachment.desired.ClearField(field)
            peer.probe.set()
            name = await peer.deleted.get()
            assert peer.started.empty() and peer.detached.get_nowait() == name
            assert_delivery_notice(await notices.get(), NoticeKind.TURN_FAILED, receipt)
            await worker.stop()
