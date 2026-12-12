"""Generated ingress and wait sequences follow the single-turn dispatch model."""

from __future__ import annotations

from hypothesis import given, settings
from hypothesis import strategies as st

from agentmesh.broker.server import local_server
from agentmesh.contract.spawn import SpawnContract
from agentmesh.sidecar.tasks import open_tasks
from tests.toolkit.messages import a_delivery, a_wait
from tests.toolkit.processes import guard_process_test
from tests.toolkit.servers import pinned
from tests.toolkit.sidecars import Sidecars, socket_path, wire_peer
from tests.toolkit.supervision import HeldTurns, launch, work

AGENT = SpawnContract("worker")


class TestSupervisionModel:
    @given(st.lists(st.lists(st.booleans(), max_size=4), min_size=1, max_size=5))
    @settings(max_examples=16, deadline=None)
    @guard_process_test
    async def test_waits_consume_during_active_turns_and_queued_work_resumes(
        self, turns: list[list[bool]]
    ) -> None:
        runner = HeldTurns()
        async with local_server(pinned()) as server, open_tasks() as owner:
            sidecars = Sidecars(server, owner)
            observer = await sidecars.observer(publish=(AGENT.subject,))
            with socket_path() as path:
                async with (
                    sidecars.supervise(AGENT, path, launch(runner.runtime)),
                    wire_peer(path) as bridge,
                    observer,
                ):
                    await sidecars.publish(work(AGENT.subject, "first"))
                    assert await runner.started.get() == "first"

                    for index, waits in enumerate(turns):
                        for request, should_receive in enumerate(waits):
                            if should_receive:
                                await bridge.start_wait()
                                envelope = work(
                                    AGENT.subject, f"reply {index}/{request}"
                                )
                                await sidecars.publish(envelope)
                                assert await bridge.reply() == a_delivery(
                                    message=envelope.expected()
                                )
                            else:
                                await bridge.send(a_wait(timeout=0))
                                assert await bridge.reply() == a_delivery(message=None)

                        followup = f"turn {index}"
                        await sidecars.publish(work(AGENT.subject, followup))
                        runner.release.release()
                        assert await runner.started.get() == followup
                    assert runner.max_active == 1
