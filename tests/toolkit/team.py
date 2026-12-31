"""Inputs shared by the team catalog and dispatch checks."""

from itertools import combinations

from tachles.contract.spawn import SpawnContract
from tachles.contract.team import Action, Participant, Topic

ACTION_SETS = tuple(
    frozenset(group)
    for n in range(len(Action) + 1)
    for group in combinations(Action, n)
)


def roster(*contracts: SpawnContract) -> dict[SpawnContract, Participant]:
    return {
        c: Participant(name=c.name, display_name=c.name, purpose="Review")
        for c in contracts
    }


def topic(subject: str) -> Topic:
    return Topic(subject=subject, display_name=subject, purpose="Review")
