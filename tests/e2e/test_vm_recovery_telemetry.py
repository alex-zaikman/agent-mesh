"""Process loss cannot authorize a replay or complete an unanswered delivery."""

import pytest

from tachles.broker.server import local_server
from tachles.sidecar.notices import NO_REPLY
from tests.toolkit.otlp import receiver
from tests.toolkit.servers import pinned
from tests.toolkit.vm.host_loss import lost_host, run_host, usage


@pytest.mark.parametrize(
    ("stage", "contacts", "old_exports"),
    [("before", 0, 0), ("effect", 1, 0), ("export", 1, 1)],
)
@pytest.mark.parametrize(("mode", "sampled"), [("enabled", 1), ("disabled", 0)])
async def test_recovery_keeps_uncertain_delivery_unanswered(
    tmp_path, stage, contacts, old_exports, mode, sampled
):
    # Core NATS keeps broker redelivery out of the host recovery decision.
    with receiver() as collector:
        async with (
            local_server(pinned()) as broker,
            lost_host(tmp_path, broker, collector, mode, stage) as old,
        ):
            assert old["contacts"] == contacts
            retained = [(old["turn"], old["message"], 12, NO_REPLY)] * (
                old_exports * sampled
            )
            assert usage(collector) == retained

            fresh = await run_host(tmp_path, broker, collector, mode, "restart")
            assert fresh["contacts"] == 1
            assert fresh["message"] != old["message"]
            assert fresh["turn"] != old["turn"]
            expected = [(fresh["turn"], fresh["message"], 12, "completed")] * sampled
            assert usage(collector) == retained + expected
