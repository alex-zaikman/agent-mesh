"""A spawn contract is validated at creation and decides every send."""

from __future__ import annotations

from dataclasses import FrozenInstanceError

import pytest

from agentmesh.contract.errors import ContractError, SendRefused
from agentmesh.contract.spawn import SpawnContract, Subscription
from agentmesh.contract.subjects import agent_subject
from tests.contract.cases import (
    INVALID_NAMES,
    MALFORMED_ENTRIES,
    RESERVED_ENTRIES,
    WILDCARD_FIRST_ENTRIES,
)

BOTH_FIELDS = pytest.mark.parametrize("field", ["can_talk_to", "listen_to"])
# None means the contract sets no queue group, so it is not an invalid token.
INVALID_QUEUE_GROUPS = [
    *[
        pytest.param(["jobs.ship"], case.values[0], False, id=f"token-{case.id}")
        for case in INVALID_NAMES
        if case.values != (None,)
    ],
    pytest.param(["jobs.ship"], "*", False, id="bare-wildcard"),
    pytest.param([], "shipper", False, id="no-listen-subject"),
    pytest.param([], "shipper", True, id="no-listen-subject-kept"),
    pytest.param([agent_subject("a")], "shipper", False, id="own-inbox"),
    pytest.param([agent_subject("a")], "shipper", True, id="own-inbox-kept"),
    pytest.param(
        [agent_subject("a"), agent_subject("a")],
        "shipper",
        False,
        id="own-inbox-repeated",
    ),
]


class TestSpawnContract:
    def test_contract_reports_its_own_subject(self) -> None:
        assert SpawnContract(name="coordinator").subject == "agent.coordinator"

    @pytest.mark.parametrize("name", INVALID_NAMES)
    def test_invalid_name_fails_creation_naming_the_field(self, name: object) -> None:
        with pytest.raises(ContractError, match=r"^name: "):
            SpawnContract(name=name)

    @BOTH_FIELDS
    @pytest.mark.parametrize(
        "entry", [*MALFORMED_ENTRIES, *WILDCARD_FIRST_ENTRIES, *RESERVED_ENTRIES]
    )
    def test_malformed_entry_fails_creation_naming_the_field(
        self, field: str, entry: object
    ) -> None:
        with pytest.raises(ContractError, match=rf"^{field}: "):
            SpawnContract(name="a", **{field: [entry]})

    @BOTH_FIELDS
    @pytest.mark.parametrize(
        "value",
        [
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
            queue_group="shipper",
        )

        assert contract.subscribe_subjects == (
            agent_subject("a"),
            "room.lobby",
            "events.>",
        )
        assert contract.subscriptions == (
            Subscription(subject=agent_subject("a"), queue_group=None, durable=False),
            Subscription(subject="room.lobby", queue_group="shipper", durable=False),
            Subscription(subject="events.>", queue_group="shipper", durable=False),
        )

    def test_publish_subjects_list_a_name_and_its_subject_once(self) -> None:
        contract = SpawnContract(
            name="a", can_talk_to=["worker-1", agent_subject("worker-1")]
        )

        assert contract.publish_subjects == (agent_subject("worker-1"),)

    @BOTH_FIELDS
    def test_contract_ignores_later_changes_to_its_source_list(
        self, field: str
    ) -> None:
        source = ["events.build"]
        contract = SpawnContract(name="a", **{field: source})

        source.append("events.deploy")

        assert contract == SpawnContract(name="a", **{field: ["events.build"]})

    @pytest.mark.parametrize(
        "field", ["name", "can_talk_to", "listen_to", "durable", "queue_group"]
    )
    def test_field_cannot_be_assigned(self, field: str) -> None:
        contract = SpawnContract(name="a")

        with pytest.raises(FrozenInstanceError):
            setattr(contract, field, ["worker-1"])

    def test_default_contract_subscribes_to_its_inbox(self) -> None:
        contract = SpawnContract(name="a")

        assert contract.durable is False
        assert contract.queue_group is None
        assert contract.subscribe_subjects == (agent_subject("a"),)
        assert contract.subscriptions == (
            Subscription(subject=agent_subject("a"), queue_group=None, durable=False),
        )

    def test_durable_covers_the_inbox_and_every_listen_subject(self) -> None:
        contract = SpawnContract(
            name="a", listen_to=["room.lobby", "events.>"], durable=True
        )

        assert contract.durable is True
        assert contract.queue_group is None
        assert contract.subscriptions == (
            Subscription(subject=agent_subject("a"), queue_group=None, durable=True),
            Subscription(subject="room.lobby", queue_group=None, durable=True),
            Subscription(subject="events.>", queue_group=None, durable=True),
        )

    def test_queue_group_applies_to_listen_subjects_only(self) -> None:
        contract = SpawnContract(
            name="a",
            listen_to=["jobs.ship", "jobs.pack"],
            queue_group="shipper",
        )

        assert contract.durable is False
        assert contract.queue_group == "shipper"
        assert contract.subscriptions == (
            Subscription(subject=agent_subject("a"), queue_group=None, durable=False),
            Subscription(subject="jobs.ship", queue_group="shipper", durable=False),
            Subscription(subject="jobs.pack", queue_group="shipper", durable=False),
        )

    @pytest.mark.parametrize(
        "listen_to",
        [
            pytest.param(["jobs.ship"], id="one-subject"),
            pytest.param(["jobs.ship", "jobs.ship"], id="repeated"),
            pytest.param(["jobs.ship", agent_subject("a")], id="plus-own-inbox"),
        ],
    )
    def test_durable_queue_group_keeps_one_listen_subject(
        self, listen_to: list[str]
    ) -> None:
        contract = SpawnContract(
            name="a",
            listen_to=listen_to,
            durable=True,
            queue_group="shipper",
        )

        assert contract.durable is True
        assert contract.queue_group == "shipper"
        assert contract.subscribe_subjects == (agent_subject("a"), "jobs.ship")
        assert contract.subscriptions == (
            Subscription(subject=agent_subject("a"), queue_group=None, durable=True),
            Subscription(subject="jobs.ship", queue_group="shipper", durable=True),
        )

    @pytest.mark.parametrize(
        "listen_to",
        [
            pytest.param(["jobs.ship", "jobs.pack"], id="two-subjects"),
            pytest.param(
                ["jobs.ship", "jobs.ship", "jobs.pack"], id="repeated-subject-still-two"
            ),
            pytest.param(
                ["jobs.ship", agent_subject("a"), "jobs.pack"],
                id="own-inbox-does-not-count",
            ),
            pytest.param(["jobs.ship", "jobs.pack", "jobs.route"], id="three-subjects"),
        ],
    )
    def test_durable_queue_group_requires_one_listen_subject(
        self, listen_to: list[str]
    ) -> None:
        with pytest.raises(ContractError, match=r"^queue_group: "):
            SpawnContract(
                name="a",
                listen_to=listen_to,
                durable=True,
                queue_group="shipper",
            )

    @pytest.mark.parametrize(
        ("listen_to", "queue_group", "durable"), INVALID_QUEUE_GROUPS
    )
    def test_invalid_queue_group_fails_creation_naming_the_field(
        self, listen_to: list[str], queue_group: object, durable: bool
    ) -> None:
        with pytest.raises(ContractError, match=r"^queue_group: "):
            SpawnContract(
                name="a",
                listen_to=listen_to,
                durable=durable,
                queue_group=queue_group,
            )

    @pytest.mark.parametrize(
        ("name", "durable"),
        [
            pytest.param("a", None, id="none"),
            pytest.param("a", 1, id="one"),
            pytest.param("a", 0, id="zero"),
            pytest.param("a", "yes", id="string"),
            pytest.param(None, 1, id="checked-before-the-name"),
        ],
    )
    def test_durable_must_be_a_bool(self, name: object, durable: object) -> None:
        with pytest.raises(ContractError, match=r"^durable: "):
            SpawnContract(name=name, durable=durable)

    def test_durable_does_not_change_what_a_send_allows(self) -> None:
        contract = SpawnContract(
            name="a",
            can_talk_to=["worker-1"],
            listen_to=["jobs.ship"],
            durable=True,
        )

        assert contract.send_subject("worker-1") == agent_subject("worker-1")

        with pytest.raises(SendRefused):
            contract.send_subject("jobs.ship")

    def test_original_arguments_stay_positional(self) -> None:
        contract = SpawnContract("a", [], [])

        assert contract.durable is False
        assert contract.queue_group is None
        assert contract.subscriptions == (
            Subscription(subject=agent_subject("a"), queue_group=None, durable=False),
        )

        with pytest.raises(TypeError, match="positional"):
            SpawnContract("a", [], [], True)
        with pytest.raises(TypeError, match="positional"):
            SpawnContract("a", [], [], False, "shipper")
