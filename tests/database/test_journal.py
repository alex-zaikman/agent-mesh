"""Generated grant operations preserve exclusive ownership across restarts."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from sqlalchemy import URL
from sqlalchemy.exc import IntegrityError

from agentmesh.credentials.grants import GrantDenied
from agentmesh.credentials.journal import Action
from agentmesh.database.journal import open_journal
from agentmesh.settings.database import DatabaseSettings
from tests.database.journalcases import race_claims
from tests.toolkit.databases import local_database, single_connection_engine
from tests.toolkit.grants import competing_grants, intent

type State = Literal["unclaimed", "active", "revoking"]


class TestMutationJournal:
    # Each example opens SQLite files, so wall-clock time is not the property.
    @settings(deadline=None)
    @given(
        st.lists(st.tuples(st.sampled_from(list(Action)), st.booleans()), max_size=16)
    )
    def test_ownership_and_revocation_survive_reopen(
        self, operations: list[tuple[Action, bool]]
    ) -> None:
        grants = competing_grants()
        owner = None
        state: State = "unclaimed"
        records = []
        with TemporaryDirectory() as directory:
            database_url = local_database(Path(directory) / "grants.db")
            for action, other in operations:
                grant = grants[other]
                record = intent(action, grant)
                with open_journal(database_url) as journal:
                    match action, state, grant.id == owner:
                        case Action.ATTACH, "unclaimed", _:
                            state, owner = "active", grant.id
                        case Action.ATTACH, "active", True:
                            pass
                        case Action.DETACH, ("active" | "revoking"), True:
                            state = "revoking"
                        case _:
                            with pytest.raises(GrantDenied):
                                journal.record(record)
                            assert journal.requests() == {
                                row.request_id for row in records
                            }
                            continue
                    journal.record(record)
                    records.append(record)
                with open_journal(database_url) as reopened:
                    assert reopened.load(record.request_id) == (record, None)
                    assert reopened.requests() == {row.request_id for row in records}

    def test_recovery_selects_only_the_requested_sandbox(
        self, journal_url: URL
    ) -> None:
        previous, _ = competing_grants(sandbox_id="worker-10")
        current, _ = competing_grants(sandbox_id="worker-1")
        attach = intent(Action.ATTACH, current)
        detach = intent(Action.DETACH, current)
        with open_journal(journal_url) as journal:
            journal.record(intent(Action.ATTACH, previous))
            journal.record(attach)
            journal.acknowledge(attach.request_id, "receipt")
            journal.record(detach)

        with open_journal(journal_url) as reopened:
            assert reopened.requests(sandbox_id=current.binding.sandbox.id) == {
                attach.request_id,
                detach.request_id,
            }
            assert not reopened.requests(sandbox_id="unused")

    def test_replay_preserves_instants_and_unsigned_gateway_version(
        self, journal_url: URL
    ) -> None:
        recorded = datetime(
            2026, 1, 2, 3, 4, 5, 123456, tzinfo=timezone(timedelta(hours=5))
        )
        grant, _ = competing_grants()
        grant = grant.model_copy(update={"deadline": recorded + timedelta(minutes=1)})
        attach = intent(Action.ATTACH, grant).model_copy(
            update={"resource_version": 2**64 - 1, "recorded_at": recorded}
        )
        with open_journal(journal_url) as journal:
            journal.record(attach)
        with open_journal(journal_url) as reopened:
            assert reopened.load(attach.request_id) == (attach, None)

    def test_concurrent_claims_commit_only_the_winning_grant(
        self, journal_url: URL
    ) -> None:
        first, second = competing_grants()
        accepted, persisted = race_claims(
            journal_url, intent(Action.ATTACH, first), intent(Action.ATTACH, second)
        )
        assert len(accepted) == 1
        assert persisted == accepted

    def test_concurrent_claims_from_one_grant_record_both_requests(
        self, journal_url: URL
    ) -> None:
        grant, _ = competing_grants()
        first, second = intent(Action.ATTACH, grant), intent(Action.ATTACH, grant)
        accepted, persisted = race_claims(journal_url, first, second)
        assert accepted == persisted == {first.request_id, second.request_id}

    def test_changed_provider_cannot_reuse_a_grant_id(self, journal_url: URL) -> None:
        grant, _ = competing_grants()
        changed = grant.model_copy(update={"provider": "other"})
        attach = intent(Action.ATTACH, grant)
        with open_journal(journal_url) as journal:
            journal.record(attach)
            with pytest.raises(GrantDenied):
                journal.record(intent(Action.DETACH, changed))
            journal.require_attachable(grant)
            assert journal.load(attach.request_id) == (attach, None)

    def test_duplicate_request_rolls_back_its_revocation(
        self, journal_url: URL
    ) -> None:
        grant, _ = competing_grants()
        attach = intent(Action.ATTACH, grant)
        detach = attach.model_copy(update={"action": Action.DETACH})
        with open_journal(journal_url) as journal:
            journal.record(attach)
            with pytest.raises(IntegrityError):
                journal.record(detach)
            journal.require_attachable(grant)
            assert journal.load(attach.request_id) == (attach, None)

    def test_replayed_acknowledgement_cannot_replace_an_existing_receipt(
        self, journal_url: URL
    ) -> None:
        grant, _ = competing_grants()
        attach = intent(Action.ATTACH, grant)
        receipt_id = "receipt"
        with open_journal(journal_url) as journal:
            journal.record(attach)
            journal.acknowledge(attach.request_id, receipt_id)
            journal.acknowledge(attach.request_id, receipt_id)
            with pytest.raises(ValueError, match="receipt does not match"):
                journal.acknowledge(attach.request_id, "different-receipt")
        with open_journal(journal_url) as reopened:
            assert reopened.load(attach.request_id) == (attach, receipt_id)

    def test_returns_connections_after_commits_and_rollbacks(
        self, journal_url: URL
    ) -> None:
        grant, _ = competing_grants()
        attach = intent(Action.ATTACH, grant)
        duplicate_detach = attach.model_copy(update={"action": Action.DETACH})
        with (
            single_connection_engine(journal_url) as (engine, pool),
            open_journal(engine) as journal,
        ):
            journal.record(attach)
            assert pool.checkedout() == 0

            with pytest.raises(IntegrityError):
                journal.record(duplicate_detach)
            assert pool.checkedout() == 0

            journal.require_attachable(grant)
            assert pool.checkedout() == 0

    def test_close_preserves_the_callers_engine_pool(self, journal_url: URL) -> None:
        with single_connection_engine(journal_url) as (engine, pool):
            with open_journal(engine) as journal:
                assert journal.requests() == set()

            assert engine.pool is pool
            with open_journal(engine) as reopened:
                assert reopened.requests() == set()

    def test_closed_journal_cannot_open_a_new_connection(
        self, journal_url: URL
    ) -> None:
        with open_journal(journal_url) as journal:
            assert journal.requests() == set()

        with pytest.raises(RuntimeError, match="journal is closed"):
            journal.requests()

    def test_uses_the_configured_database_when_no_engine_or_url_is_supplied(
        self, journal_url: URL, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        grant, _ = competing_grants()
        attach = intent(Action.ATTACH, grant)
        with open_journal(journal_url) as journal:
            journal.record(attach)
        monkeypatch.setenv(
            DatabaseSettings.env_var("database_url"),
            journal_url.render_as_string(hide_password=False),
        )

        with open_journal() as configured:
            assert configured.load(attach.request_id) == (attach, None)

    @pytest.mark.parametrize(
        "database",
        [
            "sqlite://",
            "sqlite:///:memory:",
            "sqlite:///file:?uri=true",
            "sqlite:///file:journal?mode=memory&cache=shared&uri=true",
        ],
    )
    def test_requires_persistent_storage(self, database: str) -> None:
        with (
            pytest.raises(ValueError, match="requires persistent storage"),
            open_journal(database),
        ):
            pytest.fail("opened an ephemeral credential journal")
