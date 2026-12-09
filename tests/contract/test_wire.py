"""The unknown-field policy is read from the environment, strict by default."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from agentmesh.contract.wire import UnknownFields, WireSettings

VARIABLE = "AGENTMESH_WIRE_UNKNOWN_FIELDS"


class TestWireSettings:
    def test_policy_is_reject_without_the_variable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv(VARIABLE, raising=False)

        assert WireSettings().agentmesh_wire_unknown_fields is UnknownFields.REJECT

    def test_empty_variable_means_reject(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv(VARIABLE, "")

        assert WireSettings().agentmesh_wire_unknown_fields is UnknownFields.REJECT

    @pytest.mark.parametrize("policy", list(UnknownFields))
    def test_policy_is_read_from_the_variable(
        self, monkeypatch: pytest.MonkeyPatch, policy: UnknownFields
    ) -> None:
        monkeypatch.setenv(VARIABLE, policy.value)

        assert WireSettings().agentmesh_wire_unknown_fields is policy

    @pytest.mark.parametrize("value", ["IGNORE", "allow", "whatever"])
    def test_other_value_fails_loading(
        self, monkeypatch: pytest.MonkeyPatch, value: str
    ) -> None:
        monkeypatch.setenv(VARIABLE, value)

        with pytest.raises(ValidationError):
            WireSettings()

    def test_loaded_settings_cannot_be_assigned(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv(VARIABLE, raising=False)
        settings = WireSettings()

        with pytest.raises(ValidationError):
            settings.agentmesh_wire_unknown_fields = UnknownFields.IGNORE

        assert settings.agentmesh_wire_unknown_fields is UnknownFields.REJECT
