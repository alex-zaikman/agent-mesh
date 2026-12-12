"""Runtime metadata keeps the constraints of the received delivery."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from agentmesh.contract.trace import DeliveryContext
from tests.toolkit.messages import redelivery


class TestDeliveryContext:
    @pytest.mark.parametrize(
        "field, invalid",
        [
            ("sender", "agent.*"),
            ("kind", "not.a.kind"),
            ("hops", True),
            ("delivery_attempt", "2"),
        ],
    )
    def test_invalid_wake_metadata_is_rejected(
        self, field: str, invalid: object
    ) -> None:
        delivery = DeliveryContext.model_validate(redelivery(), from_attributes=True)
        record = delivery.model_dump(mode="json")
        assert DeliveryContext.model_validate(record) == delivery
        with pytest.raises(ValidationError) as caught:
            DeliveryContext.model_validate({**record, field: invalid})
        assert caught.value.errors()[0]["loc"] == (field,)
