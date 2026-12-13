"""Validate the rule language and exhaust every preset."""

from __future__ import annotations

import math

import pytest
from pydantic import ValidationError

from agentmesh.spawner import (
    Budget,
    Conversation,
    CustomKind,
    Kind,
    Role,
    Status,
    presets,
)
from tests.toolkit.conversations import paths


class TestConversations:
    @pytest.mark.parametrize(
        ("definition", "length"),
        [
            (presets.notification(), 1),
            (presets.request_reply(), 2),
            (presets.review(), 7),
            (presets.collaboration(), 9),
        ],
    )
    def test_every_path_closes(self, definition: Conversation, length: int) -> None:
        assert max(map(len, paths(definition))) == length

    def test_preset_kinds_and_roles_survive_json_round_trip(self) -> None:
        rules = presets.collaboration(max_questions=1)
        restored = Conversation.model_validate_json(rules.model_dump_json())
        assert restored.start is Kind.REQUEST
        assert next(iter(restored.rules[Kind.REQUEST])) is Role.RESPONDER
        choices = restored.evaluate(Kind.ANSWER, {Kind.QUESTION: 1}, Role.RESPONDER)
        assert choices.kinds == (Kind.UPDATE, Kind.RESULT)
        assert all(isinstance(kind, Kind) for kind in choices.kinds)

    def test_revision_reserves_room_for_another_result(self) -> None:
        assert paths(presets.review()) == {
            ("request", "result", *(("revision", "result") * n), "accept")
            for n in range(3)
        }

    def test_misspelled_choice_names_the_rule_and_role(self) -> None:
        with pytest.raises(
            ValidationError, match=r"unknown choice reslut in rules\.request\.responder"
        ):
            Conversation.model_validate(
                {
                    "name": "example",
                    "start": "request",
                    "rules": {"request": {"responder": ["reslut"]}},
                    "end": ["result"],
                }
            )

    def test_custom_limit_can_exhaust_both_roles(self) -> None:
        review = presets.review()
        limited = Conversation(**{**review.model_dump(), "limits": {Kind.RESULT: 1}})
        for role in Role:
            assert (
                limited.evaluate(Kind.REVISION, {Kind.RESULT: 1}, role).status
                == Status.EXHAUSTED
            )

    def test_approval_retains_order_and_freezes_customer_input(self) -> None:
        submit = CustomKind("submit")
        approve = CustomKind("approve")
        reject = CustomKind("reject")
        choices = [approve, reject]
        rules = Conversation(
            name="approval",
            start=submit,
            rules={submit: {Role.RESPONDER: choices}},
            end=choices,
        )
        choices.clear()
        assert rules.evaluate(submit, {}, Role.RESPONDER).kinds == (approve, reject)
        assert rules.evaluate(submit, {}, Role.REQUESTER).status == Status.WAITING
        with pytest.raises(TypeError):
            rules.rules[submit][Role.RESPONDER] = ()
        with pytest.raises(TypeError):
            rules.limits[approve] = 1
        assert Conversation.model_validate_json(rules.model_dump_json()) == rules

    @pytest.mark.parametrize(
        "choices",
        [
            pytest.param(["result", "alternate", "result"], id="duplicate"),
            pytest.param({"result", "alternate"}, id="unordered"),
            pytest.param([b"result", "alternate"], id="bytes"),
        ],
    )
    def test_bad_choices_identify_the_rule_and_role(self, choices: object) -> None:
        with pytest.raises(ValidationError) as caught:
            Conversation(
                name="approval",
                start="submit",
                rules={"submit": {"responder": choices}},
                end=("result", "alternate"),
            )
        assert caught.value.errors()[0]["loc"][:3] == ("rules", "submit", "responder")

    @pytest.mark.parametrize(
        "changes",
        [
            {"name": "bad.name"},
            {"start": "missing"},
            {"end": []},
            {"end": ["result", "result"]},
            {"rules": {"request": {}}},
            {"limits": {"invalid": 1}},
            {"limits": {"request": True}},
            {"rules": {"request": {"requester": ["result"]}}},
            {"rules": {"request": {"responder": []}}},
            {
                "rules": {
                    "request": {"responder": ["result"]},
                    "result": {"requester": ["result"]},
                }
            },
            {
                "rules": {
                    "request": {"responder": ["result"]},
                    "unused": {"requester": ["result"]},
                }
            },
            {
                "rules": {
                    "request": {"responder": ["result", "trap"]},
                    "trap": {"responder": ["trap"]},
                }
            },
        ],
    )
    def test_invalid_graph_fails_before_launch(self, changes: dict) -> None:
        with pytest.raises(ValueError):
            Conversation(**{**presets.request_reply().model_dump(), **changes})

    @pytest.mark.parametrize(
        "changes",
        [
            {"hops": -1},
            {"turns": False},
            {"turns": 0},
            {"timeout": math.inf},
            {"timeout": math.nan},
        ],
    )
    def test_invalid_budgets_are_rejected(self, changes: dict) -> None:
        with pytest.raises(ValueError):
            Budget(**changes)
