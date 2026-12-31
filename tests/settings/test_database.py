"""Read the database URL and conceal its credentials."""

from __future__ import annotations

from uuid import uuid4

import pytest

from tachles.settings.database import DatabaseSettings


class TestDatabaseSettings:
    def test_redacts_database_password(self, monkeypatch: pytest.MonkeyPatch) -> None:
        password = uuid4().hex
        database_url = f"postgresql+psycopg://gateway:{password}@localhost/journal"
        monkeypatch.setenv(DatabaseSettings.env_var("database_url"), database_url)

        settings = DatabaseSettings()

        assert settings.database_url.get_secret_value() == database_url
        assert password not in repr(settings)
