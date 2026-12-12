"""Customer credential settings read and validate their environment."""

from __future__ import annotations

from uuid import uuid4

import pytest
from pydantic import ValidationError

from agentmesh.settings.credentials import CredentialDatabaseSettings, OpenShellSettings


class TestCredentialSettings:
    def test_database_url_keeps_password_out_of_settings_repr(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        password = uuid4().hex
        database_url = f"postgresql+psycopg://gateway:{password}@localhost/journal"
        monkeypatch.setenv(
            CredentialDatabaseSettings.env_var("database_url"), database_url
        )

        settings = CredentialDatabaseSettings()

        assert settings.database_url.get_secret_value() == database_url
        assert password not in repr(settings)

    def test_openshell_timeout_uses_the_operator_setting(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(OpenShellSettings.env_var("rpc_timeout"), "12.5")

        assert OpenShellSettings().rpc_timeout == 12.5

    @pytest.mark.parametrize("value", ["0", "-1", "inf", "nan"])
    def test_rejects_unusable_gateway_timeouts(
        self, monkeypatch: pytest.MonkeyPatch, value: str
    ) -> None:
        monkeypatch.setenv(OpenShellSettings.env_var("rpc_timeout"), value)

        with pytest.raises(ValidationError, match="rpc_timeout"):
            OpenShellSettings()
