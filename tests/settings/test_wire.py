"""The unknown-field policy is read from the environment, strict by default."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from agentmesh.contract.wire import UnknownFields
from agentmesh.settings.wire import WireSettings
from tests.toolkit.checks import failure_types


class TestWireSettings:
    @pytest.mark.parametrize(
        ("wire_unknown_fields", "policy"),
        [
            pytest.param(None, UnknownFields.REJECT, id="unset"),
            pytest.param("", UnknownFields.REJECT, id="empty"),
            *[
                pytest.param(policy.value, policy, id=policy)
                for policy in UnknownFields
            ],
        ],
        indirect=["wire_unknown_fields"],
    )
    @pytest.mark.usefixtures("wire_unknown_fields")
    def test_policy_is_read_from_the_environment(self, policy: UnknownFields) -> None:
        assert WireSettings().unknown_fields is policy

    @pytest.mark.parametrize(
        "wire_unknown_fields", ["IGNORE", "allow", "whatever"], indirect=True
    )
    @pytest.mark.usefixtures("wire_unknown_fields")
    def test_other_value_fails_loading(self) -> None:
        with pytest.raises(ValidationError):
            WireSettings()

    @pytest.mark.usefixtures("wire_unknown_fields")
    def test_loaded_settings_cannot_be_assigned(self) -> None:
        settings = WireSettings()

        with pytest.raises(ValidationError) as caught:
            settings.unknown_fields = UnknownFields.IGNORE

        assert failure_types(caught.value) == ["frozen_instance"]
