"""A wake-only harness asks a peer and waits for the matching reply."""

from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from pathlib import Path
from time import time

from tachles.bridge.client import BridgeClient
from tachles.bridge.errors import RemoteFailure
from tachles.contract.conversation import DEFAULT_CEILING, Budget
from tachles.contract.protocol import Received
from tachles.contract.trace import DeliveryContext
from tachles.settings.sidecar import SidecarSettings
from tachles.sidecar.notices import NO_REPLY
from tachles.spawner import (
    AgentNotice,
    HarnessConfig,
    Kind,
    NoticeKind,
    SpawnContract,
    on_text,
    open_mesh,
    presets,
)
from tests.toolkit.clock import EpochClock, loop_clock
from tests.toolkit.handlers import Hold
from tests.toolkit.harnesses import Harnesses
from tests.toolkit.meshes import Participant, require_receipt
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned
from tests.toolkit.vendor import ASK_ERROR_FILE

TURN = SidecarSettings(turn_timeout=DEFAULT_CEILING.timeout)


def _lead(tmp_path: Path) -> HarnessConfig:
    return replace(Harnesses(tmp_path).config("lead"), role="ask:developer")


class TestHarnessAsk:
    async def test_scripted_harness_ask_returns_the_matching_reply(
        self, tmp_path: Path
    ) -> None:
        replies: asyncio.Queue[str] = asyncio.Queue()
        config = _lead(tmp_path)

        async def owner(text: str) -> None:
            await replies.put(text)

        async def developer(text: str, bridge: BridgeClient) -> None:
            await bridge.reply(Kind.RESULT, text[::-1])

        async with open_mesh(
            pinned(),
            settings=TURN,
            default_conversation=presets.request_reply(),
        ) as mesh:
            host = await mesh.spawn(SpawnContract("owner", ["lead"]), on_text(owner))
            await mesh.spawn(SpawnContract("developer", ["lead"]), on_text(developer))
            await mesh.spawn_harness(
                SpawnContract("lead", ["owner", "developer"]),
                harness="codex",
                config=config,
            )
            require_receipt(
                await mesh.start_task(
                    host,
                    "lead",
                    "abc",
                    conversation=presets.request_reply(),
                    delegates={"lead": presets.request_reply()},
                )
            )
            async with asyncio.timeout(20):
                assert await replies.get() == "cba"

    async def test_unconnected_ask_names_permission(self, tmp_path: Path) -> None:
        notices: asyncio.Queue[AgentNotice] = asyncio.Queue()
        config = _lead(tmp_path)

        async def owner(text: str) -> None:
            raise AssertionError(text)

        async def developer(text: str, bridge: BridgeClient) -> None:
            await bridge.reply(Kind.RESULT, text)

        async with open_mesh(
            pinned(),
            settings=TURN,
            default_conversation=presets.request_reply(),
        ) as mesh:
            host = await mesh.spawn(SpawnContract("owner", ["lead"]), on_text(owner))
            await mesh.spawn(SpawnContract("developer", ["lead"]), on_text(developer))
            await mesh.spawn_harness(
                SpawnContract("lead", ["owner"]),
                harness="codex",
                config=config,
                on_notice=notices.put_nowait,
            )
            await mesh.start_task(
                host,
                "lead",
                "abc",
                conversation=presets.request_reply(),
                delegates={"lead": presets.request_reply()},
            )
            async with asyncio.timeout(20):
                notice = (await notices.get()).notice
            assert notice.kind == NoticeKind.TURN_FAILED
            assert "permission" in (config.workspace / ASK_ERROR_FILE).read_text()

    async def test_ask_without_a_grant_names_grant(self, tmp_path: Path) -> None:
        notices: asyncio.Queue[AgentNotice] = asyncio.Queue()
        config = _lead(tmp_path)

        async def owner(text: str) -> None:
            raise AssertionError(text)

        async def developer(text: str, bridge: BridgeClient) -> None:
            await bridge.reply(Kind.RESULT, text)

        async with open_mesh(
            pinned(),
            settings=TURN,
            default_conversation=presets.request_reply(),
        ) as mesh:
            host = await mesh.spawn(SpawnContract("owner", ["lead"]), on_text(owner))
            await mesh.spawn(SpawnContract("developer", ["lead"]), on_text(developer))
            await mesh.spawn_harness(
                SpawnContract("lead", ["owner", "developer"]),
                harness="codex",
                config=config,
                on_notice=notices.put_nowait,
            )
            await mesh.start_task(
                host, "lead", "abc", conversation=presets.request_reply()
            )
            async with asyncio.timeout(20):
                notice = (await notices.get()).notice
            assert notice.kind == NoticeKind.TURN_FAILED
            assert "grant" in (config.workspace / ASK_ERROR_FILE).read_text()

    async def test_silent_peer_ask_times_out_within_the_remaining_budget(
        self, tmp_path: Path
    ) -> None:
        hold = Hold[str]()
        notices: asyncio.Queue[AgentNotice] = asyncio.Queue()
        clock = EpochClock(time())
        config = _lead(tmp_path)

        async def owner(text: str) -> None:
            raise AssertionError(text)

        async with open_mesh(
            pinned(),
            settings=TURN,
            default_conversation=presets.request_reply(),
            clock=clock,
        ) as mesh:
            host = await mesh.spawn(SpawnContract("owner", ["lead"]), on_text(owner))
            await mesh.spawn(SpawnContract("developer", ["lead"]), on_text(hold))
            await mesh.spawn_harness(
                SpawnContract("lead", ["owner", "developer"]),
                harness="codex",
                config=config,
                on_notice=notices.put_nowait,
            )
            try:
                with loop_clock() as loop:
                    await mesh.start_task(
                        host,
                        "lead",
                        "abc",
                        conversation=presets.request_reply(),
                        delegates={"lead": presets.request_reply()},
                        budget=Budget(timeout=1),
                    )
                    async with asyncio.timeout(20):
                        await hold.entered.wait()
                        loop.advance(1)
                        notice = (await notices.get()).notice
                assert notice.kind == NoticeKind.TURN_FAILED
                assert "timeout" in (config.workspace / ASK_ERROR_FILE).read_text()
            finally:
                hold.release.set()

    async def test_ask_fails_at_once_when_the_peer_turn_ends_without_a_reply(
        self, tmp_path: Path
    ) -> None:
        notices: asyncio.Queue[AgentNotice] = asyncio.Queue()
        config = _lead(tmp_path)

        async def owner(text: str) -> None:
            raise AssertionError(text)

        async def developer(_text: str) -> None:
            return None

        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            open_mesh(
                pinned(),
                settings=TURN.model_copy(update={"reply_required": True}),
                default_conversation=presets.request_reply(),
            ) as mesh,
        ):
            host = await mesh.spawn(SpawnContract("owner", ["lead"]), on_text(owner))
            await mesh.spawn(SpawnContract("developer", ["lead"]), on_text(developer))
            await mesh.spawn_harness(
                SpawnContract("lead", ["owner", "developer"]),
                harness="codex",
                config=config,
                on_notice=notices.put_nowait,
            )
            await mesh.start_task(
                host,
                "lead",
                "abc",
                conversation=presets.request_reply(),
                delegates={"lead": presets.request_reply()},
            )
            notice = (await notices.get()).notice
            assert notice.kind == NoticeKind.TURN_FAILED
            assert (
                config.workspace / ASK_ERROR_FILE
            ).read_text() == NoticeKind.TURN_FAILED

    async def test_wait_for_a_reply_fails_when_the_peer_turn_already_ended(
        self,
    ) -> None:
        silent: asyncio.Queue[AgentNotice] = asyncio.Queue()
        failures: asyncio.Queue[str] = asyncio.Queue()

        async def owner(text: str) -> None:
            raise AssertionError(text)

        async def lead(text: str, bridge: BridgeClient) -> None:
            sent = require_receipt(await bridge.delegate("developer", text))
            await silent.get()
            try:
                await bridge.wait_reply(HUNG_TEST_GUARD, sent.message_id)
            except RemoteFailure as error:
                failures.put_nowait(error.detail)

        async def developer(_text: str) -> None:
            return None

        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            open_mesh(
                pinned(),
                settings=SidecarSettings(reply_required=True),
                default_conversation=presets.request_reply(),
            ) as mesh,
        ):
            host = await mesh.spawn(SpawnContract("owner", ["lead"]), on_text(owner))
            await mesh.spawn(
                SpawnContract("developer", ["lead"]),
                on_text(developer),
                on_notice=silent.put_nowait,
            )
            await mesh.spawn(
                SpawnContract("lead", ["owner", "developer"]), on_text(lead)
            )
            await mesh.start_task(
                host,
                "lead",
                "abc",
                conversation=presets.request_reply(),
                delegates={"lead": presets.request_reply()},
            )
            assert await failures.get() == NO_REPLY

    async def test_unmatched_inbox_message_wakes_the_harness_after_the_ask(
        self, tmp_path: Path
    ) -> None:
        hold = Hold[str]()
        replies: asyncio.Queue[str] = asyncio.Queue()
        claimed: asyncio.Queue[str] = asyncio.Queue()
        config = _lead(tmp_path)

        async def owner(text: str) -> None:
            await replies.put(text)

        async def developer(text: str, bridge: BridgeClient) -> None:
            await hold(text)
            await bridge.reply(Kind.RESULT, text[::-1])

        def observe(recipient: str, message: Received) -> None:
            if recipient == "lead":
                claimed.put_nowait(message.payload)

        async with open_mesh(
            pinned(),
            settings=TURN,
            default_conversation=presets.request_reply(),
            on_message=observe,
        ) as mesh:
            host = await mesh.spawn(SpawnContract("owner", ["lead"]), on_text(owner))
            other = await mesh.spawn(SpawnContract("other", ["lead"]), on_text(owner))
            await mesh.spawn(SpawnContract("developer", ["lead"]), on_text(developer))
            await mesh.spawn_harness(
                SpawnContract("lead", ["owner", "developer", "other"]),
                harness="codex",
                config=config,
            )
            await mesh.start_task(
                host,
                "lead",
                "abc",
                conversation=presets.request_reply(),
                delegates={"lead": presets.request_reply()},
            )
            async with asyncio.timeout(20):
                await hold.entered.wait()
            await mesh.start_task(
                other, "lead", "aside", conversation=presets.notification()
            )
            hold.release.set()
            seen: list[str] = []
            async with asyncio.timeout(20):
                assert await replies.get() == "cba"
                payload = await claimed.get()
                seen.append(payload)
                while payload != "aside":
                    payload = await claimed.get()
                    seen.append(payload)
            assert seen[0] == "abc"
            assert seen[-1] == "aside"

    async def test_wake_delivery_includes_the_holder_grant(
        self, tmp_path: Path
    ) -> None:
        finished = asyncio.Event()
        grant = presets.notification()
        config = Harnesses(tmp_path).config("lead")
        owner = Participant()

        def observe(delivery: DeliveryContext, payload: str) -> None:
            finished.set()

        async with open_mesh(pinned(), settings=TURN) as mesh:
            await owner.spawn(mesh, "owner", durable=False, can_talk_to=["lead"])
            await mesh.spawn_harness(
                SpawnContract("lead", ["owner"]),
                harness="codex",
                config=config,
                on_turn=observe,
            )
            await owner.send("lead", "work", delegates={"lead": grant})
            async with asyncio.timeout(20):
                await finished.wait()

        wake = json.loads((config.workspace / "wake.json").read_text())
        assert wake["delivery"]["grant"] == grant.model_dump(mode="json")
