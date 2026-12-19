"""Public roster data and sidecar management requests."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from enum import StrEnum
from typing import Annotated, Literal
from uuid import UUID

from pydantic import Field, JsonValue

from agentmesh.contract.errors import SendRefused
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.subjects import (
    AgentName,
    agent_subject,
    matches,
    target_subject,
)
from agentmesh.contract.wire import DeliveryAttempt, WireModel

SEND_TOOL = "send_message"
WAIT_TOOL = "wait_for_message"
ASK_TOOL = "ask"
PARTICIPANTS = "list_participants"
DESTINATIONS = "list_destinations"
MANAGEMENT_TIMEOUT = 75
SOCKET_OPTION = "--socket"
VIEW_OPTION = "--team-view"
WAKE_OPTION = "--wake-only"
MANAGE_OPTION = "--manage"
ASK_TIMEOUT_OPTION = "--ask-timeout"

type AssignedRole = Annotated[str, Field(min_length=1, max_length=8192)]
type Label = Annotated[str, Field(min_length=1, max_length=256)]
type Identifier = Annotated[UUID, Field(strict=False)]
type Lifetime = Literal["task", "persistent"]
Options = Annotated[dict[str, JsonValue], Field(max_length=32)]


class Action(StrEnum):
    SPAWN = "spawn_agent"
    LIST = "list_agents"
    STOP = "stop_agent"
    REPLACE = "replace_agent"


class Metadata(WireModel):
    display_name: Label
    purpose: Label


class Participant(Metadata):
    name: AgentName


class Topic(Metadata):
    subject: Label


class Destination(Topic):
    kind: Literal["direct", "pool", "broadcast"]


class Participants(WireModel):
    caller: Participant
    participants: tuple[Participant, ...] = Field(strict=False)


class Destinations(WireModel):
    destinations: tuple[Destination, ...] = Field(strict=False)


class TeamView(Participants, Destinations):
    def validate_for(self, contract: SpawnContract) -> None:
        if self.caller.name != contract.name:
            raise ValueError("wrong caller")
        seen = {contract.name}
        for peer in self.participants:
            if peer.name in seen:
                raise ValueError("duplicate participant")
            seen.add(peer.name)
            contract.send_subject(peer.name)
        routes = set()
        for route in self.destinations:
            if (
                route.subject in routes
                or contract.send_subject(route.subject) != route.subject
            ):
                raise ValueError("invalid route")
            routes.add(route.subject)


def project(
    caller: SpawnContract,
    members: Mapping[SpawnContract, Participant],
    topics: Sequence[Topic],
) -> TeamView:
    def visible(subject: str) -> bool:
        try:
            caller.send_subject(subject)
            return True
        except SendRefused:
            return False

    peers = []
    routes = []
    seen = set()
    for contract, peer in members.items():
        if contract.subject in seen or agent_subject(peer.name) != contract.subject:
            raise ValueError("invalid member")
        seen.add(contract.subject)
        if contract != caller and visible(contract.subject):
            peers.append(peer)
            routes.append(
                Destination(
                    subject=contract.subject,
                    display_name=peer.display_name,
                    purpose=peer.purpose,
                    kind="direct",
                )
            )
    for topic in topics:
        if target_subject(topic.subject) != topic.subject or topic.subject in seen:
            raise ValueError("invalid topic")
        seen.add(topic.subject)
        groups = {
            s.queue_group
            for c in members
            for s in c.subscriptions[1:]
            if matches(s.subject, topic.subject)
        }
        if len(groups) > 1:
            raise ValueError("ambiguous topic")
        if groups and visible(topic.subject):
            routes.append(
                Destination(
                    **topic.model_dump(), kind="broadcast" if None in groups else "pool"
                )
            )
    view = TeamView(
        caller=members[caller],
        participants=tuple(sorted(peers, key=lambda p: p.name)),
        destinations=tuple(sorted(routes, key=lambda d: d.subject)),
    )
    view.validate_for(caller)
    return view


class ListAgents(WireModel):
    conversation_id: Identifier
    in_reply_to: Identifier
    delivery_attempt: DeliveryAttempt


class Mutation(ListAgents):
    operation_id: Identifier


class SpawnAgent(Mutation):
    name: AgentName
    purpose: Label
    role: AssignedRole
    harness: Label
    options: Options = Field(default_factory=dict)
    peers: list[AgentName] = Field(default_factory=list, max_length=32)
    lifetime: Lifetime = "task"


class StopAgent(Mutation):
    launch_id: Identifier


class ReplaceAgent(StopAgent):
    harness: Label | None = None
    purpose: Label | None = None
    role: AssignedRole | None = None
    options: Options | None = None


ARGUMENTS = {
    Action.SPAWN: SpawnAgent,
    Action.LIST: ListAgents,
    Action.STOP: StopAgent,
    Action.REPLACE: ReplaceAgent,
}


class ChildInfo(WireModel):
    name: AgentName
    launch_id: UUID
    harness: str
    role: str
    purpose: str
    lifetime: Lifetime
    status: Literal["registered", "stopping", "unknown"]


class ManagementStatus(StrEnum):
    OK = "ok"
    DENIED = "denied"
    CONFLICT = "conflict"
    UNCONFIRMED = "unconfirmed"
    FAILED = "failed"


class ManagementResult(WireModel):
    result: ManagementStatus
    operation_id: UUID | None = None
    name: str | None = None
    subject: str | None = None
    launch_id: UUID | None = None
    previous_launch_id: UUID | None = None
    lifetime: Lifetime | None = None
    children: tuple[ChildInfo, ...] = Field(default=(), strict=False)
