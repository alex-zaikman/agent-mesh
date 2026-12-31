"""Unverified deliveries cannot establish a consumer span."""

import pytest

from tachles.contract.errors import ProtocolError
from tachles.contract.spawn import SpawnContract
from tachles.sidecar.processing import DeliveryScope
from tachles.sidecar.state import LinkGeneration
from tachles.sidecar.tasks import open_tasks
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
