"""Read the database URL and conceal its credentials."""

from __future__ import annotations

from uuid import uuid4

import pytest

from agentmesh.settings.database import DatabaseSettings

LEGACY_DATABASE_URL_ENV = "agentmesh_credentials_database_url"


class TestDatabaseSettings:
    def test_redacts_database_password(self, monkeypatch: pytest.MonkeyPatch) -> None:
        password = uuid4().hex
        database_url = f"postgresql+psycopg://gateway:{password}@localhost/journal"
        monkeypatch.setenv(DatabaseSettings.env_var("database_url"), database_url)

        settings = DatabaseSettings()

        assert settings.database_url.get_secret_value() == database_url
        assert password not in repr(settings)

    def test_legacy_url_is_still_read(self, monkeypatch: pytest.MonkeyPatch) -> None:
        database_url = "sqlite:///legacy.db"
        monkeypatch.delenv(DatabaseSettings.env_var("database_url"), raising=False)
        monkeypatch.setenv(LEGACY_DATABASE_URL_ENV, database_url)

        assert DatabaseSettings().database_url.get_secret_value() == database_url

    def test_current_url_takes_precedence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        database_url = "sqlite:///current.db"
        monkeypatch.setenv(LEGACY_DATABASE_URL_ENV, "sqlite:///legacy.db")
        monkeypatch.setenv(DatabaseSettings.env_var("database_url"), database_url)

        assert DatabaseSettings().database_url.get_secret_value() == database_url
