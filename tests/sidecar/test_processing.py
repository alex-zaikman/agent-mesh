"""Unverified deliveries cannot establish a consumer span."""

import pytest

from agentmesh.contract.errors import ProtocolError
from agentmesh.contract.spawn import SpawnContract
from agentmesh.sidecar.processing import DeliveryScope
from agentmesh.sidecar.state import LinkGeneration
from agentmesh.sidecar.tasks import open_tasks
from tests.toolkit.sidecars import opening_delivery


async def test_unverified_delivery_cannot_start_processing() -> None:
    worker = SpawnContract("worker")
    async with open_tasks(None) as owner:
        item = await opening_delivery(owner, worker)
        with (
            DeliveryScope(LinkGeneration()) as scope,
            pytest.raises(ProtocolError, match="no verified trace parent"),
        ):
            scope.begin(item)
