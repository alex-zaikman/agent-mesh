"""A spawn contract is validated at creation and decides every send."""

from __future__ import annotations

from dataclasses import FrozenInstanceError

import pytest

from agentmesh.contract.errors import ContractError, SendRefused
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.subjects import agent_subject

BOTH_LISTS = pytest.mark.parametrize("field", ["can_talk_to", "listen_to"])


class TestSpawnContract:
    def test_contract_reports_its_own_subject(self) -> None:
        assert SpawnContract(name="coordinator").subject == "agent.coordinator"

    @pytest.mark.parametrize("name", ["", "a.b", "worker\n", "$JS", "wоrker", None])
    def test_invalid_name_fails_creation(self, name: object) -> None:
        with pytest.raises(ContractError, match=r"^name: "):
            SpawnContract(name=name)

    @BOTH_LISTS
    @pytest.mark.parametrize(
        "value",
        [
            pytest.param(["worker_*"], id="name-glob"),
            pytest.param(["a..b"], id="empty-token"),
            pytest.param(["a.>.b"], id="rest-wildcard-not-last"),
            pytest.param(["a.b c"], id="space"),
            pytest.param([".a"], id="empty-first-token"),
            pytest.param([7], id="entry-not-a-string"),
            pytest.param([">"], id="rest-wildcard-first"),
            pytest.param(["*.updates"], id="one-token-wildcard-first"),
            pytest.param(["*.>"], id="any-subject"),
            pytest.param(["$JS.API.>"], id="reserved-jetstream"),
            pytest.param(["_INBOX.>"], id="reserved-inbox"),
            pytest.param("worker", id="bare-name-string"),
            pytest.param("room.lobby", id="bare-subject-string"),
            pytest.param(None, id="none"),
        ],
    )
    def test_malformed_list_fails_creation_naming_the_field(
        self, field: str, value: object
    ) -> None:
        with pytest.raises(ContractError, match=rf"^{field}: "):
            SpawnContract(name="a", **{field: value})

    @pytest.mark.parametrize("entry", ["monitor", "*"])
    def test_listen_to_entry_without_a_dot_fails_creation(self, entry: str) -> None:
        with pytest.raises(ContractError, match=r"^listen_to: "):
            SpawnContract(name="a", listen_to=[entry])

    def test_allowed_name_returns_its_subject(self) -> None:
        contract = SpawnContract(name="a", can_talk_to=["worker-1"])

        assert contract.send_subject("worker-1") == agent_subject("worker-1")

    def test_name_outside_can_talk_to_is_refused(self) -> None:
        contract = SpawnContract(name="a", can_talk_to=["worker-1"])

        with pytest.raises(SendRefused):
            contract.send_subject("worker-2")

    @pytest.mark.parametrize(
        ("entry", "target"),
        [
            pytest.param(
                "worker-1", agent_subject("worker-1"), id="name-allows-subject"
            ),
            pytest.param(
                agent_subject("worker-1"), "worker-1", id="subject-allows-name"
            ),
        ],
    )
    def test_name_and_its_subject_are_one_target(self, entry: str, target: str) -> None:
        contract = SpawnContract(name="a", can_talk_to=[entry])

        assert contract.send_subject(target) == agent_subject("worker-1")

    @pytest.mark.parametrize("target", ["worker-1", "coordinator", "Monitor_2"])
    def test_any_agent_allows_every_agent(self, target: str) -> None:
        contract = SpawnContract(name="a", can_talk_to=["*"])

        assert contract.send_subject(target) == agent_subject(target)

    def test_any_agent_refuses_a_channel(self) -> None:
        contract = SpawnContract(name="a", can_talk_to=["*"])

        with pytest.raises(SendRefused):
            contract.send_subject("channel.updates")

    @pytest.mark.parametrize("target", ["worker-1", agent_subject("a"), "events.build"])
    def test_no_can_talk_to_refuses_every_send(self, target: str) -> None:
        contract = SpawnContract(name="a")

        with pytest.raises(SendRefused):
            contract.send_subject(target)

    @pytest.mark.parametrize("target", ["", "agent.*", "a b", None, 7])
    def test_malformed_target_is_rejected_and_the_next_send_still_works(
        self, target: object
    ) -> None:
        contract = SpawnContract(name="a", can_talk_to=["worker-1"])

        with pytest.raises(ContractError):
            contract.send_subject(target)

        assert contract.send_subject("worker-1") == agent_subject("worker-1")

    def test_subscribe_subjects_are_its_own_then_listen_to_without_duplicates(
        self,
    ) -> None:
        contract = SpawnContract(
            name="a",
            listen_to=["room.lobby", "events.>", agent_subject("a"), "room.lobby"],
        )

        assert contract.subscribe_subjects == (
            agent_subject("a"),
            "room.lobby",
            "events.>",
        )

    def test_publish_subjects_list_a_name_and_its_subject_once(self) -> None:
        contract = SpawnContract(
            name="a", can_talk_to=["worker-1", agent_subject("worker-1")]
        )

        assert contract.publish_subjects == (agent_subject("worker-1"),)

    @BOTH_LISTS
    def test_contract_ignores_later_changes_to_its_source_list(
        self, field: str
    ) -> None:
        source = ["events.build"]
        contract = SpawnContract(name="a", **{field: source})

        source.append("events.deploy")

        assert contract == SpawnContract(name="a", **{field: ["events.build"]})

    @pytest.mark.parametrize("field", ["name", "can_talk_to", "listen_to"])
    def test_field_cannot_be_assigned(self, field: str) -> None:
        contract = SpawnContract(name="a")

        with pytest.raises(FrozenInstanceError):
            setattr(contract, field, ["worker-1"])
